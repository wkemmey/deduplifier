use std::collections::HashMap;
use std::path::Path;

use anyhow::Result;
use rusqlite::{params, Connection};

use crate::utils;

/// SHA-256 of an empty byte sequence — the hash assigned to empty directories.
pub const EMPTY_DIR_HASH: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

// ---------------------------------------------------------------------------
// Structs
// ---------------------------------------------------------------------------

/// A row from the `files` table.
#[derive(Debug, Clone, PartialEq)]
pub struct FileRecord {
    pub path: String,
    pub hash: String,
    pub size: i64,
    pub modified: i64,
}

/// A summary row from a duplicate-group query.
/// `size` is `SUM(size)` for file groups and `MAX(size)` for directory groups.
#[derive(Debug, Clone, PartialEq)]
pub struct DuplicateGroupHash {
    pub hash: String,
    pub count: i64,
    pub size: i64,
}

/// A row from the `directories` table.
#[derive(Debug, Clone, PartialEq)]
pub struct DirRecord {
    pub path: String,
    pub hash: String,
    pub size: i64,
}

// ---------------------------------------------------------------------------
// Schema / connection
// ---------------------------------------------------------------------------

pub fn setup_schema(conn: &Connection) -> Result<()> {
    conn.execute(
        "CREATE TABLE IF NOT EXISTS files (
            path TEXT PRIMARY KEY,
            hash TEXT NOT NULL,
            size INTEGER NOT NULL,
            modified INTEGER NOT NULL
        )",
        [],
    )?;

    conn.execute(
        "CREATE TABLE IF NOT EXISTS directories (
            path TEXT PRIMARY KEY,
            hash TEXT NOT NULL,
            size INTEGER NOT NULL
        )",
        [],
    )?;

    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_file_hash ON files(hash)",
        [],
    )?;

    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_dir_hash ON directories(hash)",
        [],
    )?;

    Ok(())
}

pub fn init_database(path: &Path) -> Result<Connection> {
    let conn = Connection::open(path)?;
    setup_schema(&conn)?;
    Ok(conn)
}

// ---------------------------------------------------------------------------
// File records
// ---------------------------------------------------------------------------

/// The range of paths strictly below `root`: `start <= path < end`. Because `/` sorts just
/// before `0`, this is exact (a root `/a/b` never matches `/a/bc/x`) and, unlike `LIKE`, can
/// use the primary-key index and does not treat `_` or `%` in names as wildcards.
fn subtree_bounds(root: &str) -> (String, String) {
    let sep = std::path::MAIN_SEPARATOR;
    let bare = root.trim_end_matches(sep);
    let end = char::from_u32(sep as u32 + 1).unwrap_or('\u{10FFFF}');
    (format!("{bare}{sep}"), format!("{bare}{end}"))
}

/// Every file record at or below `root`, keyed by path. One indexed range query.
pub fn files_under(conn: &Connection, root: &str) -> Result<HashMap<String, FileRecord>> {
    let (start, end) = subtree_bounds(root);
    let mut stmt = conn.prepare(
        "SELECT path, hash, size, modified FROM files WHERE path >= ?1 AND path < ?2",
    )?;
    let rows = stmt.query_map(params![start, end], |row| {
        Ok(FileRecord {
            path: row.get(0)?,
            hash: row.get(1)?,
            size: row.get(2)?,
            modified: row.get(3)?,
        })
    })?;
    let mut map = HashMap::new();
    for row in rows {
        let record = row?;
        map.insert(record.path.clone(), record);
    }
    Ok(map)
}

/// Insert or replace many file records in one transaction (one commit, one fsync).
pub fn upsert_files_batch(conn: &Connection, rows: &[(String, String, i64, i64)]) -> Result<()> {
    let tx = conn.unchecked_transaction()?;
    {
        let mut stmt = tx.prepare_cached(
            "INSERT OR REPLACE INTO files (path, hash, size, modified) VALUES (?1, ?2, ?3, ?4)",
        )?;
        for (path, hash, size, modified) in rows {
            stmt.execute(params![path, hash, size, modified])?;
        }
    }
    tx.commit()?;
    Ok(())
}

/// Delete the file records with exactly these paths, in one transaction.
pub fn delete_files(conn: &Connection, paths: &[String]) -> Result<()> {
    let tx = conn.unchecked_transaction()?;
    {
        let mut stmt = tx.prepare_cached("DELETE FROM files WHERE path = ?1")?;
        for path in paths {
            stmt.execute(params![path])?;
        }
    }
    tx.commit()?;
    Ok(())
}

/// Fetch a single file record by path; returns `None` if not found.
pub fn get_file(conn: &Connection, path: &Path) -> Result<Option<FileRecord>> {
    let path_str = utils::path_to_str(path)?;
    let result = conn
        .prepare("SELECT path, hash, size, modified FROM files WHERE path = ?1")?
        .query_row(params![path_str], |row| {
            Ok(FileRecord {
                path: row.get(0)?,
                hash: row.get(1)?,
                size: row.get(2)?,
                modified: row.get(3)?,
            })
        });

    match result {
        Ok(file) => Ok(Some(file)),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Return all file records, ordered by path.
pub fn all_files(conn: &Connection) -> Result<Vec<FileRecord>> {
    let mut stmt = conn.prepare("SELECT path, hash, size, modified FROM files ORDER BY path")?;
    let rows = stmt
        .query_map([], |row| {
            Ok(FileRecord {
                path: row.get(0)?,
                hash: row.get(1)?,
                size: row.get(2)?,
                modified: row.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    Ok(rows)
}

/// Return all file records with the given hash, ordered by path.
pub fn files_with_hash(conn: &Connection, hash: &str) -> Result<Vec<FileRecord>> {
    let mut stmt =
        conn.prepare("SELECT path, hash, size, modified FROM files WHERE hash = ?1 ORDER BY path")?;
    let rows = stmt
        .query_map(params![hash], |row| {
            Ok(FileRecord {
                path: row.get(0)?,
                hash: row.get(1)?,
                size: row.get(2)?,
                modified: row.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

/// Return groups of files that share the same hash (i.e. duplicates).
/// Each item is `(hash, count, total_size_bytes)`, sorted by total_size descending.
pub fn duplicate_file_groups(conn: &Connection) -> Result<Vec<DuplicateGroupHash>> {
    let mut stmt = conn.prepare(
        "SELECT hash, COUNT(*) AS cnt, SUM(size) AS total_size
            FROM files
            GROUP BY hash
            HAVING cnt > 1
            ORDER BY total_size DESC",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok(DuplicateGroupHash {
                hash: row.get(0)?,
                count: row.get(1)?,
                size: row.get(2)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

/// Insert or replace a file record.
pub fn upsert_file(
    conn: &Connection,
    path: &Path,
    hash: &str,
    size: i64,
    modified: i64,
) -> Result<()> {
    let path_str = utils::path_to_str(path)?;
    conn.execute(
        "INSERT OR REPLACE INTO files (path, hash, size, modified) VALUES (?1, ?2, ?3, ?4)",
        params![path_str, hash, size, modified],
    )?;
    Ok(())
}

/// Rename a file record from `old_path` to `new_path`.
pub fn move_file(conn: &Connection, old_path: &Path, new_path: &Path) -> Result<()> {
    let old = utils::path_to_str(old_path)?;
    let new = utils::path_to_str(new_path)?;

    // By the time this is called, the filesystem move has already succeeded, so
    // resolve_dest already confirmed `new_path` was free on disk. Any existing DB
    // entry at this path is therefore a ghost (e.g. a sync client renamed the file
    // mid-run). Remove it so the UPDATE below doesn't hit a PK conflict.
    let removed = conn.execute("DELETE FROM files WHERE path = ?1", params![new])?;
    if removed > 0 {
        eprintln!(
            "Warning: removed ghost DB entry for {} (file was renamed by another process mid-run)",
            new_path.display()
        );
    }

    conn.execute(
        "UPDATE files SET path = ?1 WHERE path = ?2",
        params![new, old],
    )?;
    Ok(())
}

/// Rename the file and directory records at or below `old` so they sit below `new`, as when
/// a whole folder has been renamed on disk. Records already at the new paths (ghosts of
/// something moved by another program) are replaced. Records keep their hashes and sizes.
pub fn move_subtree(conn: &Connection, old: &Path, new: &Path) -> Result<()> {
    let sep = std::path::MAIN_SEPARATOR;
    let old = utils::path_to_str(old)?.trim_end_matches(sep).to_string();
    let new = utils::path_to_str(new)?.trim_end_matches(sep).to_string();
    let (old_start, old_end) = subtree_bounds(&old);
    let (new_start, new_end) = subtree_bounds(&new);
    let prefix_len = old.chars().count() as i64;
    let tx = conn.unchecked_transaction()?;
    for table in ["files", "directories"] {
        tx.execute(
            &format!("DELETE FROM {table} WHERE path = ?1 OR (path >= ?2 AND path < ?3)"),
            params![new, new_start, new_end],
        )?;
        tx.execute(
            &format!(
                "UPDATE {table} SET path = ?1 || substr(path, ?2) \
                 WHERE path = ?3 OR (path >= ?4 AND path < ?5)"
            ),
            params![new, prefix_len + 1, old, old_start, old_end],
        )?;
    }
    tx.commit()?;
    Ok(())
}

/// Delete a single file record.
pub fn remove_file(conn: &Connection, path: &Path) -> Result<()> {
    let path_str = utils::path_to_str(path)?;
    conn.execute("DELETE FROM files WHERE path = ?1", params![path_str])?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Directory records
// ---------------------------------------------------------------------------

/// Return all directory paths, ordered by path.
/// Used by similar.rs to load the full directory set in one query.
pub fn all_directory_paths(conn: &Connection) -> Result<Vec<String>> {
    let mut stmt = conn.prepare("SELECT path FROM directories ORDER BY path")?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(rows)
}

/// Every directory record at or below `root` (including `root` itself), as path ->
/// (hash, size). One indexed range query.
pub fn directories_under(conn: &Connection, root: &str) -> Result<HashMap<String, (String, i64)>> {
    let (start, end) = subtree_bounds(root);
    let bare = root.trim_end_matches(std::path::MAIN_SEPARATOR);
    let mut stmt = conn.prepare(
        "SELECT path, hash, size FROM directories WHERE path = ?1 OR (path >= ?2 AND path < ?3)",
    )?;
    let rows = stmt.query_map(params![bare, start, end], |row| {
        Ok((row.get::<_, String>(0)?, (row.get(1)?, row.get(2)?)))
    })?;
    let mut map = HashMap::new();
    for row in rows {
        let (path, value) = row?;
        map.insert(path, value);
    }
    Ok(map)
}

/// Insert or replace many directory records in one transaction.
pub fn upsert_directories_batch(conn: &Connection, rows: &[(String, String, i64)]) -> Result<()> {
    let tx = conn.unchecked_transaction()?;
    {
        let mut stmt = tx.prepare_cached(
            "INSERT OR REPLACE INTO directories (path, hash, size) VALUES (?1, ?2, ?3)",
        )?;
        for (path, hash, size) in rows {
            stmt.execute(params![path, hash, size])?;
        }
    }
    tx.commit()?;
    Ok(())
}

/// Delete the directory records with exactly these paths, in one transaction.
pub fn delete_directories(conn: &Connection, paths: &[String]) -> Result<()> {
    let tx = conn.unchecked_transaction()?;
    {
        let mut stmt = tx.prepare_cached("DELETE FROM directories WHERE path = ?1")?;
        for path in paths {
            stmt.execute(params![path])?;
        }
    }
    tx.commit()?;
    Ok(())
}

/// Return all directory records with the given hash, ordered by path.
pub fn directories_with_hash(conn: &Connection, hash: &str) -> Result<Vec<DirRecord>> {
    let mut stmt =
        conn.prepare("SELECT path, hash, size FROM directories WHERE hash = ?1 ORDER BY path")?;
    let rows = stmt
        .query_map(params![hash], |row| {
            Ok(DirRecord {
                path: row.get(0)?,
                hash: row.get(1)?,
                size: row.get(2)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

/// Return groups of directories that share the same non-empty hash (i.e. duplicates).
/// Each item is `(hash, count, max_size_bytes)`, sorted by max_size descending.
pub fn duplicate_directory_groups(conn: &Connection) -> Result<Vec<DuplicateGroupHash>> {
    let mut stmt = conn.prepare(
        "SELECT hash, COUNT(*) AS cnt, MAX(size) AS max_size
            FROM directories
            WHERE hash != ?1
            GROUP BY hash
            HAVING cnt > 1
            ORDER BY max_size DESC",
    )?;
    let rows = stmt
        .query_map(params![EMPTY_DIR_HASH], |row| {
            Ok(DuplicateGroupHash {
                hash: row.get(0)?,
                count: row.get(1)?,
                size: row.get(2)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

/// Insert or replace a directory record.
#[cfg(test)]
pub fn upsert_directory(conn: &Connection, path: &Path, hash: &str, size: i64) -> Result<()> {
    let path_str = utils::path_to_str(path)?;
    conn.execute(
        "INSERT OR REPLACE INTO directories (path, hash, size) VALUES (?1, ?2, ?3)",
        params![path_str, hash, size],
    )?;
    Ok(())
}

/// Remove the file and directory records at or below `path`, matching by path prefix.
/// Unlike [`remove_tree`], `_` and `%` in folder names are not treated as wildcards, so a
/// folder named `my_photos` can never take `myXphotos` with it.
pub fn remove_subtree(conn: &Connection, path: &Path) -> Result<()> {
    let sep = std::path::MAIN_SEPARATOR;
    let bare = utils::path_to_str(path)?.trim_end_matches(sep).to_string();
    let start = format!("{bare}{sep}");
    // the character just after the separator ends the range of paths below `bare`
    let end = format!("{bare}{}", char::from_u32(sep as u32 + 1).unwrap_or('\u{10FFFF}'));
    for table in ["files", "directories"] {
        conn.execute(
            &format!("DELETE FROM {table} WHERE path = ?1 OR (path >= ?2 AND path < ?3)"),
            params![bare, start, end],
        )?;
    }
    Ok(())
}

/// Delete all file records and all directory records whose path starts with
/// `path` (inclusive). Use this for bulk removal of an entire directory tree.
pub fn remove_tree(conn: &Connection, path: &Path) -> Result<()> {
    let path_str = utils::path_to_str(path)?;
    let sep = std::path::MAIN_SEPARATOR;
    let bare_path = path_str.trim_end_matches(sep);
    // Match the root itself OR anything directly under it, but not siblings
    // (e.g. /photos/12 must not match /photos/123).
    let subtree_pattern = format!("{}{sep}%", bare_path);
    conn.execute(
        "DELETE FROM files WHERE path = ?1 OR path LIKE ?2",
        params![bare_path, subtree_pattern],
    )?;
    conn.execute(
        "DELETE FROM directories WHERE path = ?1 OR path LIKE ?2",
        params![bare_path, subtree_pattern],
    )?;
    Ok(())
}

// ------------------------------------------------------------------
//
//
// TESTS
//
//
// ------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;
    use std::path::Path;

    fn open_test_db() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        setup_schema(&conn).unwrap();
        conn
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    /// Convert a Unix-style test path to the OS path separator.
    /// Needed so LIKE patterns (which use MAIN_SEPARATOR) match stored paths.
    fn p(s: &str) -> String {
        s.replace('/', std::path::MAIN_SEPARATOR_STR)
    }

    fn insert_file_raw(conn: &Connection, path: &str, hash: &str, size: i64, modified: i64) {
        conn.execute(
            "INSERT INTO files (path, hash, size, modified) VALUES (?1, ?2, ?3, ?4)",
            params![path, hash, size, modified],
        )
        .unwrap();
    }

    fn insert_dir_raw(conn: &Connection, path: &str, hash: &str, size: i64) {
        conn.execute(
            "INSERT INTO directories (path, hash, size) VALUES (?1, ?2, ?3)",
            params![path, hash, size],
        )
        .unwrap();
    }

    // -----------------------------------------------------------------------
    // get_file
    // -----------------------------------------------------------------------

    #[test]
    fn test_get_file_not_found() {
        let conn = open_test_db();
        assert_eq!(get_file(&conn, Path::new("/missing.txt")).unwrap(), None);
    }

    #[test]
    fn test_get_file_found() {
        let conn = open_test_db();
        insert_file_raw(&conn, "/a.txt", "hash1", 42, 999);
        let rec = get_file(&conn, Path::new("/a.txt")).unwrap().unwrap();
        assert_eq!(rec.path, "/a.txt");
        assert_eq!(rec.hash, "hash1");
        assert_eq!(rec.size, 42);
        assert_eq!(rec.modified, 999);
    }

    // -----------------------------------------------------------------------
    // files_with_hash
    // -----------------------------------------------------------------------

    #[test]
    fn test_files_with_hash_none() {
        let conn = open_test_db();
        assert!(files_with_hash(&conn, "nohash").unwrap().is_empty());
    }

    #[test]
    fn test_files_with_hash_returns_matches() {
        let conn = open_test_db();
        insert_file_raw(&conn, "/a.txt", "shared", 10, 1);
        insert_file_raw(&conn, "/b.txt", "shared", 10, 2);
        insert_file_raw(&conn, "/c.txt", "unique", 10, 3);
        let results = files_with_hash(&conn, "shared").unwrap();
        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|r| r.hash == "shared"));
    }

    // -----------------------------------------------------------------------
    // duplicate_file_groups
    // -----------------------------------------------------------------------

    #[test]
    fn test_duplicate_file_groups_empty() {
        let conn = open_test_db();
        assert!(duplicate_file_groups(&conn).unwrap().is_empty());
    }

    #[test]
    fn test_duplicate_file_groups_no_dups() {
        let conn = open_test_db();
        insert_file_raw(&conn, "/a.txt", "h1", 10, 1);
        insert_file_raw(&conn, "/b.txt", "h2", 10, 2);
        assert!(duplicate_file_groups(&conn).unwrap().is_empty());
    }

    #[test]
    fn test_duplicate_file_groups_detects_dup() {
        let conn = open_test_db();
        insert_file_raw(&conn, "/a.txt", "same", 100, 1);
        insert_file_raw(&conn, "/b.txt", "same", 100, 2);
        insert_file_raw(&conn, "/c.txt", "unique", 50, 3);
        let groups = duplicate_file_groups(&conn).unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].hash, "same");
        assert_eq!(groups[0].count, 2);
        assert_eq!(groups[0].size, 200);
    }

    #[test]
    fn test_duplicate_file_groups_sorted_by_total_size_desc() {
        let conn = open_test_db();
        insert_file_raw(&conn, "/a.txt", "small", 1, 1);
        insert_file_raw(&conn, "/b.txt", "small", 1, 2);
        insert_file_raw(&conn, "/c.txt", "big", 1000, 3);
        insert_file_raw(&conn, "/d.txt", "big", 1000, 4);
        let groups = duplicate_file_groups(&conn).unwrap();
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].hash, "big");
        assert_eq!(groups[1].hash, "small");
    }

    // -----------------------------------------------------------------------
    // upsert_file
    // -----------------------------------------------------------------------

    #[test]
    fn test_upsert_file_insert_and_replace() {
        let conn = open_test_db();
        let path = Path::new("/f.txt");
        upsert_file(&conn, path, "h1", 10, 100).unwrap();
        let rec = get_file(&conn, path).unwrap().unwrap();
        assert_eq!(rec.hash, "h1");

        // Replace with new hash
        upsert_file(&conn, path, "h2", 20, 200).unwrap();
        let rec = get_file(&conn, path).unwrap().unwrap();
        assert_eq!(rec.hash, "h2");
        assert_eq!(rec.size, 20);
        assert_eq!(rec.modified, 200);
    }

    // -----------------------------------------------------------------------
    // move_file
    // -----------------------------------------------------------------------

    #[test]
    fn test_move_file() {
        let conn = open_test_db();
        insert_file_raw(&conn, "/old.txt", "h1", 10, 1);
        move_file(&conn, Path::new("/old.txt"), Path::new("/new.txt")).unwrap();
        assert_eq!(get_file(&conn, Path::new("/old.txt")).unwrap(), None);
        assert!(get_file(&conn, Path::new("/new.txt")).unwrap().is_some());
    }

    // -----------------------------------------------------------------------
    // remove_file
    // -----------------------------------------------------------------------

    #[test]
    fn test_remove_file() {
        let conn = open_test_db();
        insert_file_raw(&conn, "/f.txt", "h1", 10, 1);
        remove_file(&conn, Path::new("/f.txt")).unwrap();
        assert_eq!(get_file(&conn, Path::new("/f.txt")).unwrap(), None);
    }

    #[test]
    fn test_remove_file_nonexistent_is_ok() {
        let conn = open_test_db();
        // Should not error even if the file doesn't exist
        remove_file(&conn, Path::new("/no/such/file.txt")).unwrap();
    }

    // -----------------------------------------------------------------------
    // Subtree queries and batch writes
    // -----------------------------------------------------------------------

    #[test]
    fn test_files_under_is_an_exact_prefix_not_a_wildcard() {
        let conn = open_test_db();
        insert_file_raw(&conn, &p("/root/a.txt"), "h1", 10, 1);
        insert_file_raw(&conn, &p("/root/sub/b.txt"), "h2", 10, 2);
        // siblings that a LIKE pattern or a plain prefix match would wrongly include
        insert_file_raw(&conn, &p("/root2/c.txt"), "h3", 10, 3);
        insert_file_raw(&conn, &p("/rootX/d.txt"), "h4", 10, 4);
        insert_file_raw(&conn, &p("/my_dir/e.txt"), "h5", 10, 5);
        insert_file_raw(&conn, &p("/myXdir/f.txt"), "h6", 10, 6);

        let root: Vec<String> = {
            let mut v: Vec<String> = files_under(&conn, &p("/root")).unwrap().into_keys().collect();
            v.sort();
            v
        };
        assert_eq!(root, vec![p("/root/a.txt"), p("/root/sub/b.txt")]);

        let underscore = files_under(&conn, &p("/my_dir")).unwrap();
        assert_eq!(underscore.len(), 1);
        assert!(underscore.contains_key(&p("/my_dir/e.txt")));
        let record = &files_under(&conn, &p("/root")).unwrap()[&p("/root/a.txt")];
        assert_eq!((record.hash.as_str(), record.size, record.modified), ("h1", 10, 1));
    }

    #[test]
    fn test_directories_under_includes_the_root_itself() {
        let conn = open_test_db();
        insert_dir_raw(&conn, &p("/root"), "hr", 3);
        insert_dir_raw(&conn, &p("/root/child"), "hc", 2);
        insert_dir_raw(&conn, &p("/root2"), "h2", 1);

        let dirs = directories_under(&conn, &p("/root")).unwrap();

        assert_eq!(dirs.len(), 2);
        assert_eq!(dirs[&p("/root")], ("hr".to_string(), 3));
        assert_eq!(dirs[&p("/root/child")], ("hc".to_string(), 2));
    }

    #[test]
    fn test_batch_upserts_replace_existing_rows_and_deletes_remove_exact_paths() {
        let conn = open_test_db();
        insert_file_raw(&conn, "/f1", "old", 1, 1);
        upsert_files_batch(
            &conn,
            &[
                ("/f1".to_string(), "new".to_string(), 5, 9),
                ("/f2".to_string(), "h2".to_string(), 6, 8),
            ],
        )
        .unwrap();
        assert_eq!(get_file(&conn, Path::new("/f1")).unwrap().unwrap().hash, "new");
        assert!(get_file(&conn, Path::new("/f2")).unwrap().is_some());

        upsert_directories_batch(&conn, &[("/d".to_string(), "hd".to_string(), 7)]).unwrap();
        assert_eq!(directories_under(&conn, "/d").unwrap()["/d"], ("hd".to_string(), 7));

        delete_files(&conn, &["/f1".to_string()]).unwrap();
        delete_directories(&conn, &["/d".to_string()]).unwrap();
        assert_eq!(get_file(&conn, Path::new("/f1")).unwrap(), None);
        assert!(get_file(&conn, Path::new("/f2")).unwrap().is_some());
        assert!(directories_under(&conn, "/d").unwrap().is_empty());
    }

    // -----------------------------------------------------------------------
    // directories_with_hash
    // -----------------------------------------------------------------------

    #[test]
    fn test_directories_with_hash_none() {
        let conn = open_test_db();
        assert!(directories_with_hash(&conn, "nohash").unwrap().is_empty());
    }

    #[test]
    fn test_directories_with_hash_returns_matches() {
        let conn = open_test_db();
        insert_dir_raw(&conn, "/a", "shared", 10);
        insert_dir_raw(&conn, "/b", "shared", 10);
        insert_dir_raw(&conn, "/c", "unique", 10);
        let results = directories_with_hash(&conn, "shared").unwrap();
        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|r| r.hash == "shared"));
    }

    // -----------------------------------------------------------------------
    // duplicate_directory_groups
    // -----------------------------------------------------------------------

    #[test]
    fn test_duplicate_directory_groups_empty() {
        let conn = open_test_db();
        assert!(duplicate_directory_groups(&conn).unwrap().is_empty());
    }

    #[test]
    fn test_duplicate_directory_groups_excludes_empty_hash() {
        let conn = open_test_db();
        insert_dir_raw(&conn, "/a", EMPTY_DIR_HASH, 0);
        insert_dir_raw(&conn, "/b", EMPTY_DIR_HASH, 0);
        // Empty dirs should not appear as duplicates
        assert!(duplicate_directory_groups(&conn).unwrap().is_empty());
    }

    #[test]
    fn test_duplicate_directory_groups_detects_dup() {
        let conn = open_test_db();
        insert_dir_raw(&conn, "/a/photos", "samehash", 1000);
        insert_dir_raw(&conn, "/b/photos", "samehash", 1000);
        insert_dir_raw(&conn, "/c/unique", "uniquehash", 500);
        let groups = duplicate_directory_groups(&conn).unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].hash, "samehash");
        assert_eq!(groups[0].count, 2);
        assert_eq!(groups[0].size, 1000);
    }

    #[test]
    fn test_duplicate_directory_groups_sorted_by_max_size_desc() {
        let conn = open_test_db();
        insert_dir_raw(&conn, "/a/small", "small_hash", 10);
        insert_dir_raw(&conn, "/b/small", "small_hash", 10);
        insert_dir_raw(&conn, "/a/big", "big_hash", 9999);
        insert_dir_raw(&conn, "/b/big", "big_hash", 9999);
        let groups = duplicate_directory_groups(&conn).unwrap();
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].hash, "big_hash");
        assert_eq!(groups[1].hash, "small_hash");
    }

    // -----------------------------------------------------------------------
    // upsert_directory
    // -----------------------------------------------------------------------

    #[test]
    fn test_upsert_directory_insert_and_replace() {
        let conn = open_test_db();
        let path = Path::new("/mydir");
        upsert_directory(&conn, path, "h1", 100).unwrap();
        let dirs = directories_with_hash(&conn, "h1").unwrap();
        assert_eq!(dirs.len(), 1);
        assert_eq!(dirs[0].size, 100);

        // Replace
        upsert_directory(&conn, path, "h2", 200).unwrap();
        assert!(directories_with_hash(&conn, "h1").unwrap().is_empty());
        let dirs = directories_with_hash(&conn, "h2").unwrap();
        assert_eq!(dirs[0].size, 200);
    }

    // -----------------------------------------------------------------------
    // remove_tree
    // -----------------------------------------------------------------------

    #[test]
    fn test_remove_tree_removes_all_files_and_dirs() {
        let conn = open_test_db();
        insert_dir_raw(&conn, &p("/tree"), "dh1", 100);
        insert_dir_raw(&conn, &p("/tree/sub"), "dh2", 50);
        insert_file_raw(&conn, &p("/tree/a.txt"), "fh1", 10, 1);
        insert_file_raw(&conn, &p("/tree/sub/b.txt"), "fh2", 10, 2);
        insert_dir_raw(&conn, &p("/other"), "dh3", 10);
        insert_file_raw(&conn, &p("/other/c.txt"), "fh3", 10, 3);

        remove_tree(&conn, Path::new(&p("/tree"))).unwrap();

        // Everything under /tree is gone
        let tree_pat = p("/tree%");
        let file_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM files WHERE path LIKE ?1",
                params![tree_pat],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(file_count, 0);
        let dir_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM directories WHERE path LIKE ?1",
                params![tree_pat],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(dir_count, 0);

        // /other is untouched
        let other_pat = p("/other%");
        let other_exact = p("/other");
        let other_files: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM files WHERE path LIKE ?1",
                params![other_pat],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(other_files, 1);
        let other_dirs: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM directories WHERE path = ?1",
                params![other_exact],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(other_dirs, 1);
    }

    #[test]
    fn test_remove_tree_does_not_affect_siblings() {
        let conn = open_test_db();
        insert_dir_raw(&conn, &p("/photos/12"), "dh1", 10);
        insert_file_raw(&conn, &p("/photos/12/a.jpg"), "fh1", 10, 1);
        insert_dir_raw(&conn, &p("/photos/123"), "dh2", 10);
        insert_file_raw(&conn, &p("/photos/123/b.jpg"), "fh2", 10, 2);

        remove_tree(&conn, Path::new(&p("/photos/12"))).unwrap();

        assert_eq!(
            get_file(&conn, Path::new(&p("/photos/12/a.jpg"))).unwrap(),
            None
        );
        assert!(get_file(&conn, Path::new(&p("/photos/123/b.jpg")))
            .unwrap()
            .is_some());
        assert!(directories_with_hash(&conn, "dh2").unwrap().len() == 1);
    }
}
