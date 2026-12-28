//! Scanning: walk a tree once, hash what is new or changed, and keep the database current.
//!
//! The cost of a rescan of an unchanged tree is one `stat` per file plus one bulk database
//! read; nothing else touches the disk or the database. Everything is compared in memory:
//! the existing records under the root are loaded once, files are matched against them as
//! the walk meets them (whatever is left over afterwards is stale), directory hashes are
//! computed bottom-up from what was just seen, and only rows that actually changed are
//! written, in batched transactions rather than one commit (one fsync) per row.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, UNIX_EPOCH};

use anyhow::Result;
use rusqlite::Connection;
use walkdir::WalkDir;

use crate::{db, file_system, hashing, utils};

/// New or changed files are written to the database after this many…
const BATCH_FILES: usize = 500;
/// …or this long, whichever comes first, so an interrupted multi-day scan loses little.
const BATCH_INTERVAL: Duration = Duration::from_secs(15);
/// Progress is reported for every hashed file and for every this-many unchanged ones.
const PROGRESS_EVERY: usize = 100;

#[derive(Debug, Clone)]
pub struct FileEntry {
    pub path: String,
    pub hash: String,
    pub size: u64,
}

/// Result returned by `scan_directory`.
/// Stale-entry handling (prompting + deletion) is left to the caller.
#[derive(Debug)]
pub struct ScanResult {
    /// Files skipped because their path is not valid UTF-8.
    pub invalid_paths: usize,
    /// Database records under the root whose files no longer exist.
    pub stale_files: Vec<String>,
    /// Directory records under the root whose directories no longer exist.
    pub stale_dirs: Vec<String>,
    /// Files that were new or changed and so had to be hashed.
    pub hashed: usize,
    /// Files whose recorded size and mtime still matched, so the stored hash was reused.
    pub unchanged: usize,
    pub elapsed: Duration,
}

fn mtime_secs(metadata: &fs::Metadata) -> Result<i64> {
    Ok(metadata.modified()?.duration_since(UNIX_EPOCH)?.as_secs() as i64)
}

/// Scan `root`: hash new/changed files, update the DB, compute directory hashes.
/// Progress is reported via `on_progress(processed, estimated_total, filename)`; the estimate
/// is the number of files the database already knew under `root` (0 on a first scan).
/// Stale DB entries are reported but NOT deleted; the caller decides what to do with them.
pub fn scan_directory(
    conn: &Connection,
    root: &Path,
    on_progress: impl Fn(usize, usize, &str),
) -> Result<ScanResult> {
    let started = Instant::now();
    let root_str = utils::path_to_str(root)?.to_string();

    let mut known = db::files_under(conn, &root_str)?;
    let old_dirs = db::directories_under(conn, &root_str)?;
    let estimate = known.len();

    let mut files_by_dir: HashMap<PathBuf, Vec<FileEntry>> = HashMap::new();
    let mut dirs: Vec<PathBuf> = Vec::new();
    let mut pending: Vec<(String, String, i64, i64)> = Vec::new();
    let mut last_flush = Instant::now();
    let (mut processed, mut hashed, mut unchanged, mut invalid_paths) = (0usize, 0usize, 0usize, 0usize);

    // On spinning disks, reading each directory's entries in inode order (on NTFS, MFT
    // order) turns scattered metadata reads into nearly sequential ones.
    let walker = WalkDir::new(root).follow_links(false);
    #[cfg(unix)]
    let walker = walker.sort_by(|a, b| {
        use walkdir::DirEntryExt;
        a.ino().cmp(&b.ino())
    });
    let walker = walker.into_iter().filter_entry(|e| {
        !(e.depth() > 0 && e.file_type().is_dir() && e.file_name() == file_system::QUARANTINE_DIR)
    });
    for entry in walker {
        let entry = entry?;
        let file_type = entry.file_type();
        if file_type.is_dir() {
            dirs.push(entry.path().to_path_buf());
            continue;
        }
        // Regular files, and symlinks that point at files (as before); sockets etc. are ignored.
        if !(file_type.is_file() || file_type.is_symlink()) {
            continue;
        }
        let path = entry.path();
        // Symlinks are followed to see whether they point at a file; for everything else the
        // metadata the directory listing already carries is used (free on Windows, one lstat —
        // the same cost as a stat — on Unix).
        let metadata = if file_type.is_symlink() {
            fs::metadata(path)
        } else {
            entry.metadata().map_err(std::io::Error::from)
        };
        let metadata = match metadata {
            Ok(m) => m,
            // vanished since the directory was read (e.g. a sync client), or a dangling link
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        if !metadata.is_file() {
            continue;
        }

        let path_str = match utils::path_to_str(path) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("\nWarning: skipping file with invalid UTF-8 path: {}", e);
                invalid_paths += 1;
                continue;
            }
        };
        processed += 1;
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("<unknown>");
        let size = metadata.len();
        let modified = mtime_secs(&metadata)?;

        // Taking the record out of `known` marks the file as seen; what remains is stale.
        let cached = match known.remove(path_str) {
            Some(record) if record.modified == modified && record.size as u64 == size => {
                Some(record.hash)
            }
            _ => None,
        };

        let hash = match cached {
            Some(hash) => {
                unchanged += 1;
                if processed % PROGRESS_EVERY == 0 {
                    on_progress(processed, estimate, name);
                }
                hash
            }
            None => {
                on_progress(processed, estimate, name);
                match hashing::compute_file_hash(path) {
                    Ok(hash) => {
                        hashed += 1;
                        pending.push((path_str.to_string(), hash.clone(), size as i64, modified));
                        if pending.len() >= BATCH_FILES || last_flush.elapsed() >= BATCH_INTERVAL {
                            db::upsert_files_batch(conn, &pending)?;
                            pending.clear();
                            last_flush = Instant::now();
                        }
                        hash
                    }
                    Err(e) => {
                        eprintln!("Error hashing file {:?}: {}", path, e);
                        continue;
                    }
                }
            }
        };

        if let Some(parent) = path.parent() {
            files_by_dir
                .entry(parent.to_path_buf())
                .or_default()
                .push(FileEntry {
                    path: path_str.to_string(),
                    hash,
                    size,
                });
        }
    }
    db::upsert_files_batch(conn, &pending)?;

    let mut stale_files: Vec<String> = known.into_keys().collect();
    stale_files.sort();

    let (changed_dirs, seen_dirs) = hash_directories(root, &dirs, &files_by_dir, &old_dirs);
    db::upsert_directories_batch(conn, &changed_dirs)?;
    let mut stale_dirs: Vec<String> = old_dirs
        .into_keys()
        .filter(|path| !seen_dirs.contains(path))
        .collect();
    stale_dirs.sort();

    Ok(ScanResult {
        invalid_paths,
        stale_files,
        stale_dirs,
        hashed,
        unchanged,
        elapsed: started.elapsed(),
    })
}

/// Compute every directory's hash bottom-up, in memory, from the files and subdirectories
/// the walk just saw. Returns the rows that are new or differ from `old_dirs` (the only ones
/// worth writing) and the set of directory paths seen.
fn hash_directories(
    root: &Path,
    dirs: &[PathBuf],
    files_by_dir: &HashMap<PathBuf, Vec<FileEntry>>,
    old_dirs: &HashMap<String, (String, i64)>,
) -> (Vec<(String, String, i64)>, HashSet<String>) {
    let mut subdirs: HashMap<&Path, Vec<&Path>> = HashMap::new();
    for dir in dirs {
        if dir != root {
            if let Some(parent) = dir.parent() {
                subdirs.entry(parent).or_default().push(dir);
            }
        }
    }

    // Deepest first, so a directory's children are done before it is.
    let mut order: Vec<&PathBuf> = dirs.iter().collect();
    order.sort_by_key(|d| std::cmp::Reverse(d.components().count()));

    let mut results: HashMap<&Path, (String, u64)> = HashMap::new();
    let mut changed = Vec::new();
    let mut seen = HashSet::new();
    for dir in order {
        let mut children: Vec<(String, String, u64)> = Vec::new();
        if let Some(files) = files_by_dir.get(dir.as_path()) {
            for file in files {
                if let Some(name) = Path::new(&file.path).file_name() {
                    children.push((name.to_string_lossy().to_string(), file.hash.clone(), file.size));
                }
            }
        }
        for child in subdirs.get(dir.as_path()).into_iter().flatten() {
            if let (Some(name), Some((hash, size))) = (child.file_name(), results.get(child)) {
                children.push((name.to_string_lossy().to_string(), hash.clone(), *size));
            }
        }
        let (hash, size) = hashing::directory_hash(&mut children);

        if let Ok(path) = utils::path_to_str(dir) {
            seen.insert(path.to_string());
            if old_dirs.get(path) != Some(&(hash.clone(), size as i64)) {
                changed.push((path.to_string(), hash.clone(), size as i64));
            }
        }
        results.insert(dir.as_path(), (hash, size));
    }
    (changed, seen)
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
    use crate::db::{self, setup_schema, EMPTY_DIR_HASH};
    use rusqlite::Connection;
    use sha2::{Digest, Sha256};
    use std::cell::Cell;
    use std::fs;
    use tempfile::tempdir;

    fn open_test_db() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        setup_schema(&conn).unwrap();
        conn
    }

    fn scan(conn: &Connection, root: &std::path::Path) -> ScanResult {
        scan_directory(conn, root, |_, _, _| ()).unwrap()
    }

    fn get_file_hash(conn: &Connection, path: &std::path::Path) -> String {
        conn.query_row(
            "SELECT hash FROM files WHERE path = ?1",
            rusqlite::params![path.to_str().unwrap()],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn get_dir_hash(conn: &Connection, path: &std::path::Path) -> String {
        conn.query_row(
            "SELECT hash FROM directories WHERE path = ?1",
            rusqlite::params![path.to_str().unwrap()],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn insert_ghost_file(conn: &Connection, path: &std::path::Path) {
        conn.execute(
            "INSERT INTO files (path, hash, size, modified) VALUES (?1, 'ghost', 0, 0)",
            rusqlite::params![path.to_str().unwrap()],
        )
        .unwrap();
    }

    fn sha(text: &str) -> String {
        format!("{:x}", Sha256::digest(text.as_bytes()))
    }

    // -----------------------------------------------------------------------
    // files
    // -----------------------------------------------------------------------

    #[test]
    fn test_scan_stores_correct_file_hash_and_size() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("a.txt"), "hello").unwrap();

        let conn = open_test_db();
        let result = scan(&conn, dir.path());

        let record = db::get_file(&conn, &dir.path().join("a.txt"))
            .unwrap()
            .expect("file should be in DB");
        assert_eq!(record.size, 5);
        assert_eq!(
            record.hash,
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
        assert_eq!((result.hashed, result.unchanged), (1, 0));
    }

    #[test]
    fn test_scan_cache_hit_uses_stored_hash() {
        // After a first scan, corrupt the hash in the DB but leave size and mtime untouched.
        // A second scan must reuse it — proving it did NOT re-read the file.
        let dir = tempdir().unwrap();
        let file = dir.path().join("a.txt");
        fs::write(&file, "hello").unwrap();
        let conn = open_test_db();
        scan(&conn, dir.path());
        conn.execute(
            "UPDATE files SET hash = 'cached_sentinel' WHERE path = ?1",
            rusqlite::params![file.to_str().unwrap()],
        )
        .unwrap();

        let result = scan(&conn, dir.path());

        assert_eq!(get_file_hash(&conn, &file), "cached_sentinel", "cache should prevent re-hashing");
        assert_eq!((result.hashed, result.unchanged), (0, 1));
    }

    #[test]
    fn test_scan_rehashes_when_modified_time_changes() {
        let dir = tempdir().unwrap();
        let file = dir.path().join("a.txt");
        fs::write(&file, "hello").unwrap();
        let conn = open_test_db();
        scan(&conn, dir.path());
        conn.execute(
            "UPDATE files SET hash = 'stale_hash', modified = 0 WHERE path = ?1",
            rusqlite::params![file.to_str().unwrap()],
        )
        .unwrap();

        let result = scan(&conn, dir.path());

        assert_ne!(get_file_hash(&conn, &file), "stale_hash", "stale record should have been rehashed");
        assert_eq!(result.hashed, 1);
    }

    #[test]
    fn test_scan_rehashes_when_only_the_size_differs() {
        let dir = tempdir().unwrap();
        let file = dir.path().join("a.txt");
        fs::write(&file, "hello").unwrap();
        let conn = open_test_db();
        scan(&conn, dir.path());
        // same mtime as far as the database knows, but the recorded size is wrong
        conn.execute(
            "UPDATE files SET hash = 'stale_hash', size = 999 WHERE path = ?1",
            rusqlite::params![file.to_str().unwrap()],
        )
        .unwrap();

        scan(&conn, dir.path());

        assert_ne!(get_file_hash(&conn, &file), "stale_hash");
    }

    #[test]
    fn test_scan_commits_in_batches_without_losing_files() {
        let dir = tempdir().unwrap();
        for i in 0..(BATCH_FILES + 100) {
            fs::write(dir.path().join(format!("f{i}.txt")), format!("content {i}")).unwrap();
        }
        let conn = open_test_db();

        let result = scan(&conn, dir.path());

        assert_eq!(result.hashed, BATCH_FILES + 100);
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM files", [], |r| r.get(0)).unwrap();
        assert_eq!(count as usize, BATCH_FILES + 100);
    }

    #[test]
    fn test_scan_progress_estimate_is_the_number_of_files_already_known() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("a.txt"), "a").unwrap();
        fs::write(dir.path().join("b.txt"), "b").unwrap();
        let conn = open_test_db();
        let first = Cell::new(usize::MAX);
        scan_directory(&conn, dir.path(), |_, total, _| first.set(total)).unwrap();
        assert_eq!(first.get(), 0, "nothing known on a first scan");

        fs::write(dir.path().join("c.txt"), "c").unwrap();
        let second = Cell::new(usize::MAX);
        scan_directory(&conn, dir.path(), |_, total, _| second.set(total)).unwrap();
        assert_eq!(second.get(), 2);
    }

    // -----------------------------------------------------------------------
    // stale entries
    // -----------------------------------------------------------------------

    #[test]
    fn test_scan_reports_stale_files_but_does_not_delete_them() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("a.txt"), "hello").unwrap();
        let conn = open_test_db();
        scan(&conn, dir.path());
        let ghost = dir.path().join("ghost.txt");
        insert_ghost_file(&conn, &ghost);

        let result = scan(&conn, dir.path());

        assert_eq!(result.stale_files, vec![ghost.to_str().unwrap().to_string()]);
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM files WHERE path = ?1",
                rusqlite::params![ghost.to_str().unwrap()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 1, "the caller decides whether to delete stale entries");
    }

    #[test]
    fn test_scan_reports_a_removed_directory_as_stale() {
        let dir = tempdir().unwrap();
        let sub = dir.path().join("sub");
        fs::create_dir(&sub).unwrap();
        fs::write(sub.join("a.txt"), "hello").unwrap();
        let conn = open_test_db();
        scan(&conn, dir.path());
        fs::remove_dir_all(&sub).unwrap();

        let result = scan(&conn, dir.path());

        assert_eq!(result.stale_dirs, vec![sub.to_str().unwrap().to_string()]);
        assert_eq!(result.stale_files, vec![sub.join("a.txt").to_str().unwrap().to_string()]);
    }

    #[test]
    fn test_scanning_a_root_never_touches_a_sibling_whose_name_matches_as_a_pattern() {
        // `my_dir` and `myXdir` differ only where SQL LIKE would treat `_` as a wildcard
        let base = tempdir().unwrap();
        let (mine, other) = (base.path().join("my_dir"), base.path().join("myXdir"));
        fs::create_dir(&mine).unwrap();
        fs::create_dir(&other).unwrap();
        fs::write(mine.join("a.txt"), "a").unwrap();
        fs::write(other.join("b.txt"), "b").unwrap();
        let conn = open_test_db();
        scan(&conn, &other);

        let result = scan(&conn, &mine);

        assert!(result.stale_files.is_empty(), "{:?}", result.stale_files);
        assert!(result.stale_dirs.is_empty(), "{:?}", result.stale_dirs);
    }

    // -----------------------------------------------------------------------
    // directory hashes
    // -----------------------------------------------------------------------

    #[test]
    fn test_scan_stores_all_directories_with_the_documented_hash() {
        let dir = tempdir().unwrap();
        let sub = dir.path().join("sub");
        fs::create_dir(&sub).unwrap();
        fs::create_dir(dir.path().join("empty")).unwrap();
        fs::write(sub.join("a.txt"), "hello").unwrap();
        let conn = open_test_db();

        scan(&conn, dir.path());

        // `name:hash\n` per child in name order, subdirectories carrying their own hash
        let sub_hash = sha(&format!("a.txt:{}\n", sha("hello")));
        assert_eq!(get_dir_hash(&conn, &sub), sub_hash);
        assert_eq!(get_dir_hash(&conn, &dir.path().join("empty")), EMPTY_DIR_HASH);
        assert_eq!(
            get_dir_hash(&conn, dir.path()),
            sha(&format!("empty:{EMPTY_DIR_HASH}\nsub:{sub_hash}\n"))
        );
    }

    #[test]
    fn test_scan_parent_hash_follows_a_changed_file_in_a_subdirectory() {
        // Changing a file deep in the tree and rescanning must change every ancestor's hash.
        let root = tempdir().unwrap();
        let sub = root.path().join("sub");
        fs::create_dir(&sub).unwrap();
        fs::write(sub.join("file.txt"), "content A").unwrap();
        let conn = open_test_db();
        scan(&conn, root.path());
        let (root_before, sub_before) = (get_dir_hash(&conn, root.path()), get_dir_hash(&conn, &sub));

        fs::write(sub.join("file.txt"), "content B, and longer").unwrap();
        scan(&conn, root.path());

        assert_ne!(get_dir_hash(&conn, root.path()), root_before);
        assert_ne!(get_dir_hash(&conn, &sub), sub_before);
    }

    #[test]
    fn test_rescan_of_an_unchanged_tree_changes_nothing() {
        let root = tempdir().unwrap();
        fs::create_dir(root.path().join("sub")).unwrap();
        fs::write(root.path().join("sub/a.txt"), "a").unwrap();
        fs::write(root.path().join("b.txt"), "b").unwrap();
        let conn = open_test_db();
        scan(&conn, root.path());
        let snapshot = |c: &Connection| -> Vec<String> {
            let mut stmt = c
                .prepare("SELECT path || hash || size FROM directories UNION ALL SELECT path || hash || size || modified FROM files ORDER BY 1")
                .unwrap();
            stmt.query_map([], |r| r.get(0)).unwrap().map(|r| r.unwrap()).collect()
        };
        let before = snapshot(&conn);

        let result = scan(&conn, root.path());

        assert_eq!((result.hashed, result.unchanged), (0, 2));
        assert!(result.stale_files.is_empty() && result.stale_dirs.is_empty());
        assert_eq!(snapshot(&conn), before);
    }

    #[test]
    fn test_scan_identical_dirs_get_same_hash() {
        let root = tempdir().unwrap();
        let dir_a = root.path().join("a");
        let dir_b = root.path().join("b");
        fs::create_dir(&dir_a).unwrap();
        fs::create_dir(&dir_b).unwrap();
        fs::write(dir_a.join("file.txt"), "same content").unwrap();
        fs::write(dir_b.join("file.txt"), "same content").unwrap();

        let conn = open_test_db();
        scan(&conn, root.path());

        assert_eq!(get_dir_hash(&conn, &dir_a), get_dir_hash(&conn, &dir_b));
    }

    #[test]
    fn test_scan_different_dirs_get_different_hash() {
        let root = tempdir().unwrap();
        let dir_a = root.path().join("a");
        let dir_b = root.path().join("b");
        fs::create_dir(&dir_a).unwrap();
        fs::create_dir(&dir_b).unwrap();
        fs::write(dir_a.join("file.txt"), "content A").unwrap();
        fs::write(dir_b.join("file.txt"), "content B").unwrap();

        let conn = open_test_db();
        scan(&conn, root.path());

        assert_ne!(get_dir_hash(&conn, &dir_a), get_dir_hash(&conn, &dir_b));
    }

    #[test]
    fn test_scan_ignores_the_quarantine_folder() {
        let dir = tempdir().unwrap();
        let conn = open_test_db();
        fs::create_dir_all(dir.path().join("a")).unwrap();
        fs::write(dir.path().join("a/f.txt"), "f").unwrap();
        let before = scan(&conn, dir.path());
        let hash_before: String = conn
            .query_row(
                "SELECT hash FROM directories WHERE path = ?1",
                rusqlite::params![dir.path().to_str().unwrap()],
                |r| r.get(0),
            )
            .unwrap();

        fs::create_dir_all(dir.path().join(file_system::QUARANTINE_DIR).join("00000_x")).unwrap();
        fs::write(dir.path().join(file_system::QUARANTINE_DIR).join("00000_x/f.txt"), "f").unwrap();
        let after = scan(&conn, dir.path());

        let files: i64 = conn.query_row("SELECT COUNT(*) FROM files", [], |r| r.get(0)).unwrap();
        assert_eq!(files, 1);
        assert_eq!(before.hashed + before.unchanged, after.hashed + after.unchanged);
        let hash_after: String = conn
            .query_row(
                "SELECT hash FROM directories WHERE path = ?1",
                rusqlite::params![dir.path().to_str().unwrap()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(hash_before, hash_after);
    }

    #[test]
    fn test_scan_returns_zero_invalid_paths_for_clean_dir() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("a.txt"), "hello").unwrap();

        let conn = open_test_db();
        let result = scan(&conn, dir.path());
        assert_eq!(result.invalid_paths, 0);
    }
}
