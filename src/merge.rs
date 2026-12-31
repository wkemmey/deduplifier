use std::collections::HashSet;
use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use rusqlite::Connection;
use walkdir::WalkDir;

use crate::{db, file_system, hashing, similar, utils};

const SIMILARITY_WARN_THRESHOLD: f64 = 0.85;

/// Stats returned after merging one source into canon.
#[derive(Debug, Default)]
pub struct MergeStats {
    /// Files placed in canon (new files, whole folders renamed into place, and source
    /// files that won a conflict).
    pub moved: usize,
    /// Source files whose content was already in canon at the same path.
    pub deleted_dups: usize,
    /// Conflicts won by the source: canon's older file was set aside.
    pub replaced: usize,
    /// Conflicts won by canon: the source's older file was set aside.
    pub kept_canon: usize,
    pub skipped: usize,
}

/// How a merge treats what it sets aside.
#[derive(Debug, Clone, Default)]
pub struct MergeOptions {
    /// Work out and report what would happen, changing nothing. Conflicts are decided by
    /// modification time, without asking.
    pub dry_run: bool,
    /// Delete what loses (identical copies, the older file of a conflict) instead of moving
    /// it into `dedup_quarantine` inside canon or the source, whichever it was in.
    pub purge: bool,
}

/// Low-similarity sentinel: callers should check `stats.score` and decide
/// whether to proceed before calling `execute_merge`.
pub const SIMILARITY_THRESHOLD: f64 = SIMILARITY_WARN_THRESHOLD;

/// Compute similarity score between `canon` and `source` without moving any files.
pub fn similarity_score(
    conn: &Connection,
    canon: &Path,
    source: &Path,
) -> Result<(f64, usize, usize)> {
    let both: &[&Path] = &[canon, source];
    let dir_index = similar::build_dir_index(conn, both)?;
    let canon_str = canon.to_string_lossy().to_string();
    let source_str = source.to_string_lossy().to_string();
    let canon_files = similar::files_for_dir(&dir_index, &canon_str);
    let source_files = similar::files_for_dir(&dir_index, &source_str);
    let canon_hashes: HashSet<&str> = canon_files.values().map(|(_, h, _)| h.as_str()).collect();
    let source_hashes: HashSet<&str> = source_files.values().map(|(_, h, _)| h.as_str()).collect();
    let intersection = canon_hashes.intersection(&source_hashes).count();
    let union = canon_hashes.union(&source_hashes).count();
    let score = if union == 0 {
        0.0
    } else {
        intersection as f64 / union as f64
    };
    Ok((score, intersection, union))
}

/// Merge `source` into `canon`, resolving conflicts via `on_conflict`.
/// `on_conflict(rel, dest_abs, dest_mtime, src_abs, src_mtime) -> Result<ConflictChoice>`
pub fn execute_merge(
    conn: &Connection,
    canon: &Path,
    source: &Path,
    no_confirmation: bool,
    options: &MergeOptions,
    on_conflict: impl Fn(&Path, &Path, i64, &Path, i64) -> Result<ConflictChoice>,
) -> Result<MergeStats> {
    merge_one(conn, canon, source, no_confirmation, options, on_conflict)
}

// ---------------------------------------------------------------------------
// Per-source merge
// ---------------------------------------------------------------------------

fn merge_one(
    conn: &Connection,
    canon: &Path,
    source: &Path,
    no_confirmation: bool,
    options: &MergeOptions,
    on_conflict: impl Fn(&Path, &Path, i64, &Path, i64) -> Result<ConflictChoice>,
) -> Result<MergeStats> {
    let mut merger = Merger {
        conn,
        canon,
        source,
        options,
        // a dry run never asks: it decides by modification time and reports
        auto: no_confirmation || options.dry_run,
        stats: MergeStats::default(),
    };
    merger.merge_dir(source, canon, &on_conflict)?;
    if !options.dry_run {
        file_system::delete_empty_subdirs(source)?;
    }
    Ok(merger.stats)
}

struct Merger<'a> {
    conn: &'a Connection,
    canon: &'a Path,
    source: &'a Path,
    options: &'a MergeOptions,
    auto: bool,
    stats: MergeStats,
}

impl Merger<'_> {
    /// Merge what is in `src_dir` into `dest_dir` (which exists), one level at a time. A folder
    /// canon does not have yet is renamed into place whole, which is instant and keeps the
    /// folder and everything in it exactly as it was.
    fn merge_dir(
        &mut self,
        src_dir: &Path,
        dest_dir: &Path,
        on_conflict: &impl Fn(&Path, &Path, i64, &Path, i64) -> Result<ConflictChoice>,
    ) -> Result<()> {
        let mut entries: Vec<_> = fs::read_dir(src_dir)
            .with_context(|| format!("reading {}", src_dir.display()))?
            .filter_map(|e| e.ok())
            .collect();
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let name = entry.file_name();
            let path = entry.path();
            let Ok(kind) = entry.file_type() else { continue };
            let dest = dest_dir.join(&name);
            if kind.is_dir() {
                if name == file_system::QUARANTINE_DIR {
                    continue;
                }
                match fs::symlink_metadata(&dest) {
                    Err(_) => self.move_whole_folder(&path, &dest, on_conflict)?,
                    Ok(meta) if meta.is_dir() => self.merge_dir(&path, &dest, on_conflict)?,
                    Ok(_) => {
                        // a file where a folder should go: leave this folder alone
                        eprintln!("  Warning: {} is not a folder; skipping {}", dest.display(), path.display());
                        self.stats.skipped += count_files(&path);
                    }
                }
            } else if kind.is_file() {
                self.merge_file(&path, &dest, on_conflict)?;
            }
        }
        Ok(())
    }

    fn move_whole_folder(
        &mut self,
        src: &Path,
        dest: &Path,
        on_conflict: &impl Fn(&Path, &Path, i64, &Path, i64) -> Result<ConflictChoice>,
    ) -> Result<()> {
        let files = count_files(src);
        if self.options.dry_run {
            self.stats.moved += files;
            return Ok(());
        }
        if file_system::rename_unlocking(src, dest).is_ok() {
            db::move_subtree(self.conn, src, dest)?;
            self.stats.moved += files;
            return Ok(());
        }
        // most likely a different disk: move it file by file instead
        file_system::create_dir_all_unlocking(dest)?;
        self.merge_dir(src, dest, on_conflict)
    }

    fn merge_file(
        &mut self,
        src: &Path,
        dest: &Path,
        on_conflict: &impl Fn(&Path, &Path, i64, &Path, i64) -> Result<ConflictChoice>,
    ) -> Result<()> {
        if fs::symlink_metadata(dest).is_err() {
            if !self.options.dry_run {
                file_system::move_file(src, dest)?;
                db::move_file(self.conn, src, dest)?;
            }
            self.stats.moved += 1;
            return Ok(());
        }

        // cached hashes are trusted only while size and modification time still match
        if hash_file(self.conn, src)? == hash_file(self.conn, dest)? {
            self.set_aside(src, self.source)?;
            self.stats.deleted_dups += 1;
            return Ok(());
        }

        let src_mtime = utils::mtime(src)?;
        let dest_mtime = utils::mtime(dest)?;
        let keep_source = if self.auto {
            src_mtime > dest_mtime
        } else {
            let rel = src.strip_prefix(self.source).unwrap_or(src);
            match on_conflict(rel, dest, dest_mtime, src, src_mtime)? {
                ConflictChoice::KeepCanon => false,
                ConflictChoice::KeepSource => true,
                ConflictChoice::Skip => {
                    self.stats.skipped += 1;
                    return Ok(());
                }
            }
        };

        if keep_source {
            // canon's file steps aside and the source's file is moved into its place, so the
            // winner keeps its dates
            self.set_aside(dest, self.canon)?;
            if !self.options.dry_run {
                file_system::move_file(src, dest)?;
                db::move_file(self.conn, src, dest)?;
            }
            self.stats.moved += 1;
            self.stats.replaced += 1;
        } else {
            self.set_aside(src, self.source)?;
            self.stats.kept_canon += 1;
        }
        Ok(())
    }

    /// Get `file` out of the way: into `dedup_quarantine` inside `root` (canon or the source,
    /// whichever the file is in, so it stays on its own disk), or deleted with `purge`.
    fn set_aside(&self, file: &Path, root: &Path) -> Result<()> {
        if self.options.dry_run {
            return Ok(());
        }
        if self.options.purge {
            file_system::delete_file(file)?;
        } else {
            file_system::quarantine(file, &root.join(file_system::QUARANTINE_DIR))?;
        }
        db::remove_file(self.conn, file)
    }
}

fn count_files(dir: &Path) -> usize {
    WalkDir::new(dir)
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_file())
        .count()
}

// ---------------------------------------------------------------------------
// Conflict choice type (used by ui::prompt_merge_conflict)
// ---------------------------------------------------------------------------

pub enum ConflictChoice {
    KeepCanon,
    KeepSource,
    Skip,
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn hash_file(conn: &Connection, path: &Path) -> Result<String> {
    hashing::verified_hash(conn, path).with_context(|| format!("hashing {}", path.display()))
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
    use crate::db;
    use rusqlite::Connection;
    use std::fs;
    use tempfile::tempdir;

    fn open_test_db() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        db::setup_schema(&conn).unwrap();
        conn
    }

    fn write_file(path: &Path, content: &[u8]) {
        if let Some(p) = path.parent() {
            fs::create_dir_all(p).unwrap();
        }
        fs::write(path, content).unwrap();
    }

    #[test]
    fn test_merge_moves_unique_source_file() {
        let dir = tempdir().unwrap();
        let canon = dir.path().join("canon");
        let source = dir.path().join("source");
        fs::create_dir_all(&canon).unwrap();
        fs::create_dir_all(&source).unwrap();
        let conn = open_test_db();

        let src_file = source.join("photo.jpg");
        write_file(&src_file, b"unique photo");
        db::upsert_file(&conn, &src_file, "hash_unique", 12, 0).unwrap();

        merge_one(&conn, &canon, &source, true, &MergeOptions::default(), |_, _, _, _, _| unreachable!()).unwrap();

        assert!(canon.join("photo.jpg").exists(), "file should be in canon");
        assert!(!src_file.exists(), "file should be gone from source");
        // DB record should now point to canon
        assert!(db::get_file(&conn, &canon.join("photo.jpg"))
            .unwrap()
            .is_some());
        assert!(db::get_file(&conn, &src_file).unwrap().is_none());
    }

    #[test]
    fn test_merge_removes_true_duplicate() {
        let dir = tempdir().unwrap();
        let canon = dir.path().join("canon");
        let source = dir.path().join("source");
        let conn = open_test_db();

        let content = b"identical content";
        write_file(&canon.join("photo.jpg"), content);
        write_file(&source.join("photo.jpg"), content);
        db::upsert_file(&conn, &source.join("photo.jpg"), "hash_same", 17, 0).unwrap();

        merge_one(&conn, &canon, &source, true, &MergeOptions::default(), |_, _, _, _, _| unreachable!()).unwrap();

        assert!(canon.join("photo.jpg").exists());
        assert!(!source.join("photo.jpg").exists());
        // DB record for source should be gone
        assert!(db::get_file(&conn, &source.join("photo.jpg"))
            .unwrap()
            .is_none());
    }

    #[test]
    fn test_merge_conflict_no_confirmation_keeps_newest() {
        let dir = tempdir().unwrap();
        let canon = dir.path().join("canon");
        let source = dir.path().join("source");
        let conn = open_test_db();

        write_file(&canon.join("photo.jpg"), b"canon version");
        let src = source.join("photo.jpg");
        write_file(&src, b"source version");
        db::upsert_file(&conn, &src, "hash_source", 14, 0).unwrap();

        merge_one(&conn, &canon, &source, true, &MergeOptions::default(), |_, _, _, _, _| unreachable!()).unwrap();

        assert!(canon.join("photo.jpg").exists());
        assert!(!src.exists());
    }

    #[test]
    fn test_merge_preserves_subdir_structure() {
        let dir = tempdir().unwrap();
        let canon = dir.path().join("canon");
        let source = dir.path().join("source");
        fs::create_dir_all(&canon).unwrap();
        let conn = open_test_db();

        let src_file = source.join("2009").join("jan").join("img.jpg");
        write_file(&src_file, b"nested photo");
        db::upsert_file(&conn, &src_file, "hash_nested", 12, 0).unwrap();

        merge_one(&conn, &canon, &source, true, &MergeOptions::default(), |_, _, _, _, _| unreachable!()).unwrap();

        assert!(canon.join("2009").join("jan").join("img.jpg").exists());
        assert!(!src_file.exists());
    }

    #[test]
    fn test_merge_deletes_empty_source_subdir() {
        let dir = tempdir().unwrap();
        let canon = dir.path().join("canon");
        let source = dir.path().join("source");
        fs::create_dir_all(&canon).unwrap();
        let conn = open_test_db();

        let album = source.join("album");
        let src_file = album.join("img.jpg");
        write_file(&src_file, b"photo");
        db::upsert_file(&conn, &src_file, "hash_x", 5, 0).unwrap();

        merge_one(&conn, &canon, &source, true, &MergeOptions::default(), |_, _, _, _, _| unreachable!()).unwrap();

        assert!(!album.exists(), "empty album subdir should be deleted");
    }

    #[test]
    fn test_merge_source_wins_keeps_its_dates_and_sets_the_older_canon_file_aside() {
        let dir = tempdir().unwrap();
        let canon = dir.path().join("canon");
        let source = dir.path().join("source");
        let conn = open_test_db();
        let old = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_300_000_000);
        let newer = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_400_000_000);
        write_file(&canon.join("doc.txt"), b"older canon version");
        fs::File::options().write(true).open(canon.join("doc.txt")).unwrap().set_modified(old).unwrap();
        write_file(&source.join("doc.txt"), b"newer source version");
        fs::File::options().write(true).open(source.join("doc.txt")).unwrap().set_modified(newer).unwrap();
        #[cfg(unix)]
        let inode = std::os::unix::fs::MetadataExt::ino(&fs::metadata(source.join("doc.txt")).unwrap());

        let stats = merge_one(&conn, &canon, &source, true, &MergeOptions::default(), |_, _, _, _, _| unreachable!()).unwrap();

        assert_eq!((stats.replaced, stats.kept_canon, stats.moved), (1, 0, 1));
        assert_eq!(fs::read(canon.join("doc.txt")).unwrap(), b"newer source version");
        assert_eq!(fs::metadata(canon.join("doc.txt")).unwrap().modified().unwrap(), newer);
        #[cfg(unix)]
        assert_eq!(std::os::unix::fs::MetadataExt::ino(&fs::metadata(canon.join("doc.txt")).unwrap()), inode);
        // the older canon file is recoverable, with its date
        let aside = canon.join(file_system::QUARANTINE_DIR).join("00000_doc.txt");
        assert_eq!(fs::read(&aside).unwrap(), b"older canon version");
        assert_eq!(fs::metadata(&aside).unwrap().modified().unwrap(), old);
    }

    #[test]
    fn test_merge_canon_wins_sets_the_older_source_file_aside_in_the_source() {
        let dir = tempdir().unwrap();
        let canon = dir.path().join("canon");
        let source = dir.path().join("source");
        let conn = open_test_db();
        let old = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_300_000_000);
        write_file(&canon.join("doc.txt"), b"newer canon version");
        write_file(&source.join("doc.txt"), b"older source version");
        fs::File::options().write(true).open(source.join("doc.txt")).unwrap().set_modified(old).unwrap();

        let stats = merge_one(&conn, &canon, &source, true, &MergeOptions::default(), |_, _, _, _, _| unreachable!()).unwrap();

        assert_eq!((stats.kept_canon, stats.replaced), (1, 0));
        assert_eq!(fs::read(canon.join("doc.txt")).unwrap(), b"newer canon version");
        let aside = source.join(file_system::QUARANTINE_DIR).join("00000_doc.txt");
        assert_eq!(fs::read(aside).unwrap(), b"older source version");
    }

    #[test]
    fn test_merge_identical_duplicates_are_quarantined_or_purged() {
        let dir = tempdir().unwrap();
        let canon = dir.path().join("canon");
        let (a, b) = (dir.path().join("a"), dir.path().join("b"));
        let conn = open_test_db();
        write_file(&canon.join("x.jpg"), b"same");
        write_file(&a.join("x.jpg"), b"same");
        write_file(&b.join("x.jpg"), b"same");

        let stats = merge_one(&conn, &canon, &a, true, &MergeOptions::default(), |_, _, _, _, _| unreachable!()).unwrap();
        assert_eq!(stats.deleted_dups, 1);
        assert!(a.join(file_system::QUARANTINE_DIR).join("00000_x.jpg").exists());

        let stats = merge_one(&conn, &canon, &b, true, &MergeOptions { purge: true, ..Default::default() }, |_, _, _, _, _| unreachable!()).unwrap();
        assert_eq!(stats.deleted_dups, 1);
        assert!(!b.join("x.jpg").exists());
        assert!(!b.join(file_system::QUARANTINE_DIR).exists());
    }

    #[test]
    fn test_merge_dry_run_changes_nothing_and_counts_what_would_happen() {
        let dir = tempdir().unwrap();
        let canon = dir.path().join("canon");
        let source = dir.path().join("source");
        let conn = open_test_db();
        write_file(&canon.join("same.jpg"), b"same");
        write_file(&source.join("same.jpg"), b"same");
        write_file(&source.join("new.jpg"), b"new");
        write_file(&source.join("album/a.jpg"), b"a");
        write_file(&source.join("album/b.jpg"), b"b");
        write_file(&canon.join("c.txt"), b"canon");
        write_file(&source.join("c.txt"), b"source");

        let options = MergeOptions { dry_run: true, ..Default::default() };
        let stats = merge_one(&conn, &canon, &source, false, &options, |_, _, _, _, _| unreachable!("a dry run never asks")).unwrap();

        assert_eq!(stats.moved, 3 + stats.replaced, "new.jpg and the two files of album/, plus a conflict the source won");
        assert_eq!(stats.deleted_dups, 1);
        assert_eq!(stats.replaced + stats.kept_canon, 1);
        assert!(source.join("new.jpg").exists() && source.join("album/a.jpg").exists());
        assert!(!canon.join("new.jpg").exists());
        assert!(!source.join(file_system::QUARANTINE_DIR).exists());
    }

    #[test]
    fn test_merge_renames_a_folder_canon_lacks_whole_and_moves_its_database_records() {
        let dir = tempdir().unwrap();
        let canon = dir.path().join("canon");
        let source = dir.path().join("source");
        fs::create_dir_all(&canon).unwrap();
        let conn = open_test_db();
        let a = source.join("2009/jan/a.jpg");
        write_file(&a, b"aaaa");
        write_file(&source.join("2009/jan/b.jpg"), b"bbbb");
        db::upsert_file(&conn, &a, "hash_a", 4, 11).unwrap();
        db::upsert_directory(&conn, &source.join("2009/jan"), "dirhash", 8).unwrap();
        #[cfg(unix)]
        let inode = std::os::unix::fs::MetadataExt::ino(&fs::metadata(source.join("2009")).unwrap());

        let stats = merge_one(&conn, &canon, &source, true, &MergeOptions::default(), |_, _, _, _, _| unreachable!()).unwrap();

        assert_eq!(stats.moved, 2);
        assert!(canon.join("2009/jan/b.jpg").exists() && !source.join("2009").exists());
        #[cfg(unix)]
        assert_eq!(std::os::unix::fs::MetadataExt::ino(&fs::metadata(canon.join("2009")).unwrap()), inode, "the folder itself was renamed");
        let record = db::get_file(&conn, &canon.join("2009/jan/a.jpg")).unwrap().unwrap();
        assert_eq!((record.hash.as_str(), record.size, record.modified), ("hash_a", 4, 11));
        assert!(db::get_file(&conn, &a).unwrap().is_none());
        assert_eq!(db::directories_under(&conn, &canon.display().to_string()).unwrap().len(), 1);
    }

    #[test]
    fn test_merge_merges_into_folders_canon_already_has() {
        let dir = tempdir().unwrap();
        let canon = dir.path().join("canon");
        let source = dir.path().join("source");
        let conn = open_test_db();
        write_file(&canon.join("2009/jan/a.jpg"), b"a");
        write_file(&source.join("2009/jan/a.jpg"), b"a");
        write_file(&source.join("2009/jan/new.jpg"), b"new");
        write_file(&source.join("2009/feb/f.jpg"), b"f");

        let stats = merge_one(&conn, &canon, &source, true, &MergeOptions::default(), |_, _, _, _, _| unreachable!()).unwrap();

        assert_eq!((stats.moved, stats.deleted_dups), (2, 1));
        assert!(canon.join("2009/jan/new.jpg").exists() && canon.join("2009/feb/f.jpg").exists());
    }

    #[test]
    fn test_merge_leaves_a_folder_alone_when_canon_has_a_file_of_that_name() {
        let dir = tempdir().unwrap();
        let canon = dir.path().join("canon");
        let source = dir.path().join("source");
        let conn = open_test_db();
        write_file(&canon.join("stuff"), b"a file");
        write_file(&source.join("stuff/x.jpg"), b"x");

        let stats = merge_one(&conn, &canon, &source, true, &MergeOptions::default(), |_, _, _, _, _| unreachable!()).unwrap();

        assert_eq!(stats.skipped, 1);
        assert!(source.join("stuff/x.jpg").exists());
    }

    #[test]
    fn test_merge_skips_self() {
        // execute_merge on canon==source should just do nothing (no files to move)
        let dir = tempdir().unwrap();
        let canon = dir.path().join("canon");
        fs::create_dir_all(&canon).unwrap();
        let conn = open_test_db();
        // Merging into itself: source has no files, so nothing happens
        execute_merge(&conn, &canon, &canon, true, &MergeOptions::default(), |_, _, _, _, _| unreachable!()).unwrap();
    }

    #[test]
    fn test_merge_db_record_moves_with_file() {
        let dir = tempdir().unwrap();
        let canon = dir.path().join("canon");
        let source = dir.path().join("source");
        fs::create_dir_all(&canon).unwrap();
        let conn = open_test_db();

        let src_file = source.join("img.jpg");
        write_file(&src_file, b"data");
        db::upsert_file(&conn, &src_file, "hash_abc", 4, 0).unwrap();

        merge_one(&conn, &canon, &source, true, &MergeOptions::default(), |_, _, _, _, _| unreachable!()).unwrap();

        let dest = canon.join("img.jpg");
        let rec = db::get_file(&conn, &dest).unwrap();
        assert!(rec.is_some(), "DB record should exist at new path");
        assert_eq!(rec.unwrap().hash, "hash_abc");
        assert!(
            db::get_file(&conn, &src_file).unwrap().is_none(),
            "old DB record should be gone"
        );
    }
}
