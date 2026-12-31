use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use walkdir::WalkDir;

// ---------------------------------------------------------------------------
// Folders that are marked read-only
// ---------------------------------------------------------------------------
//
// Windows sets a read-only flag on special folders (`Pictures`, anything with a
// `desktop.ini` or Picasa settings). NTFS then shows them as `r-x` on Linux, and Linux refuses to
// rename them, or to create or remove anything in them, although Windows itself ignores the
// flag on folders. The helpers below clear the flag on just the folders an operation needs,
// retry, and put the flag back.

fn is_locked(meta: &fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o200 == 0
    }
    #[cfg(not(unix))]
    {
        meta.permissions().readonly()
    }
}

fn unlock(path: &Path, meta: &fs::Metadata) -> io::Result<()> {
    let mut permissions = meta.permissions();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        permissions.set_mode(permissions.mode() | 0o200);
    }
    #[cfg(not(unix))]
    {
        #[allow(clippy::permissions_set_readonly_false)]
        permissions.set_readonly(false);
    }
    fs::set_permissions(path, permissions)
}

/// Run `op`. If it is refused for permission, clear the read-only flag on those of `dirs`
/// that have it, try once more, and restore the flags. Each entry is `(folder now, where that
/// folder is when `op` is done)`, which differ for a folder that `op` itself moves.
fn retry_unlocked<T>(dirs: &[(&Path, &Path)], mut op: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    let error = match op() {
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => e,
        other => return other,
    };
    let mut restore: Vec<(PathBuf, fs::Permissions)> = Vec::new();
    for (now, later) in dirs {
        if let Ok(meta) = fs::metadata(now) {
            if meta.is_dir() && is_locked(&meta) && unlock(now, &meta).is_ok() {
                restore.push((later.to_path_buf(), meta.permissions()));
            }
        }
    }
    if restore.is_empty() {
        return Err(error);
    }
    let result = op();
    for (path, permissions) in restore {
        let _ = fs::set_permissions(path, permissions);
    }
    result
}

/// `fs::rename`, also for folders carrying the read-only flag (see above). Renaming a folder
/// to a new parent needs it writable; so do the folders that lose and gain the entry.
pub fn rename_unlocking(from: &Path, to: &Path) -> io::Result<()> {
    let mut dirs: Vec<(&Path, &Path)> = vec![(from, to)];
    if let Some(parent) = from.parent() {
        dirs.push((parent, parent));
    }
    if let Some(parent) = to.parent() {
        dirs.push((parent, parent));
    }
    retry_unlocked(&dirs, || fs::rename(from, to))
}

/// `fs::create_dir_all`, also inside a folder carrying the read-only flag.
pub fn create_dir_all_unlocking(path: &Path) -> io::Result<()> {
    let mut existing = path;
    while !existing.exists() {
        match existing.parent() {
            Some(parent) => existing = parent,
            None => break,
        }
    }
    retry_unlocked(&[(existing, existing)], || fs::create_dir_all(path))
}

// ---------------------------------------------------------------------------
// File operations
// ---------------------------------------------------------------------------

/// Move a file from `from` to `to`, creating parent directories as needed.
/// On the same filesystem this is an atomic rename; across filesystems it
/// falls back to copy-then-delete so cross-volume moves always succeed.
///
/// Note: on Windows, `fs::rename` fails if `to` already exists (unlike Unix,
/// which atomically replaces it). This is safe for our merge use case because
/// we only move files into destinations that don't yet exist, but callers
/// should be aware if that assumption ever changes.
pub fn move_file(from: &Path, to: &Path) -> Result<()> {
    ensure_parent_exists(to)?;
    match rename_unlocking(from, to) {
        Ok(()) => Ok(()),
        Err(_) => {
            // rename failed — likely a cross-device move. Copy without overwriting (keeping the
            // mtime), prove the copy is identical, and only then remove the original.
            copy_new_file(from, to).with_context(|| {
                format!(
                    "copying {} -> {} (cross-device move)",
                    from.display(),
                    to.display()
                )
            })?;
            let same = crate::hashing::compute_file_hash(from)? == crate::hashing::compute_file_hash(to)?;
            if !same {
                let _ = fs::remove_file(to);
                anyhow::bail!(
                    "the copy of {} at {} does not match; the original was kept",
                    from.display(),
                    to.display()
                );
            }
            fs::remove_file(from).with_context(|| {
                format!("deleting source {} after cross-device move", from.display())
            })
        }
    }
}

/// Copy a file from `src` to `dst`, creating parent directories as needed.
/// The original is left in place.
pub fn copy_file(src: &Path, dst: &Path) -> Result<()> {
    ensure_parent_exists(dst)?;
    fs::copy(src, dst)
        .with_context(|| format!("copying {} -> {}", src.display(), dst.display()))?;
    Ok(())
}

/// Delete a single file.
pub fn delete_file(path: &Path) -> Result<()> {
    let dirs: Vec<(&Path, &Path)> = path.parent().map(|p| vec![(p, p)]).unwrap_or_default();
    retry_unlocked(&dirs, || fs::remove_file(path))
        .with_context(|| format!("deleting file {}", path.display()))
}

/// Copy `src` to `dst` without ever overwriting: fails if `dst` already exists. Parent
/// directories are created as needed, and the copy gets the original's modification time
/// (the date sorting falls back to it when a photo has no EXIF date).
pub fn copy_new_file(src: &Path, dst: &Path) -> Result<()> {
    ensure_parent_exists(dst)?;
    let modified = fs::metadata(src)
        .and_then(|m| m.modified())
        .with_context(|| format!("reading mtime of {}", src.display()))?;
    let mut input =
        fs::File::open(src).with_context(|| format!("opening {}", src.display()))?;
    let dst_dir: Vec<(&Path, &Path)> = dst.parent().map(|p| vec![(p, p)]).unwrap_or_default();
    let mut output = retry_unlocked(&dst_dir, || {
        fs::OpenOptions::new().write(true).create_new(true).open(dst)
    })
    .with_context(|| format!("creating {} (it must not already exist)", dst.display()))?;
    std::io::copy(&mut input, &mut output)
        .with_context(|| format!("copying {} -> {}", src.display(), dst.display()))?;
    output.set_modified(modified)?;
    output.sync_all()?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Directory operations
// ---------------------------------------------------------------------------

/// Recursively delete `path` and everything inside it.
pub fn delete_dir_all(path: &Path) -> Result<()> {
    match fs::remove_dir_all(path) {
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
            // folders carrying the read-only flag cannot have anything removed from them; the
            // whole tree is going, so clear the flag on every folder in it and try again
            for entry in WalkDir::new(path).into_iter().flatten() {
                if entry.file_type().is_dir() {
                    if let Ok(meta) = entry.metadata() {
                        if is_locked(&meta) {
                            let _ = unlock(entry.path(), &meta);
                        }
                    }
                }
            }
            fs::remove_dir_all(path)
        }
        other => other,
    }
    .with_context(|| format!("removing directory tree {}", path.display()))
}

/// Walk `root` bottom-up (deepest subdirectory first) and remove any empty
/// subdirectory. The root itself is never removed.
pub fn delete_empty_subdirs(root: &Path) -> Result<()> {
    let mut dirs: Vec<std::path::PathBuf> = WalkDir::new(root)
        .min_depth(1)
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_dir())
        .map(|e| e.into_path())
        .collect();

    // Deepest first so we remove children before parents
    dirs.sort_by(|a, b| b.components().count().cmp(&a.components().count()));

    for dir in &dirs {
        let Ok(mut entries) = fs::read_dir(dir) else {
            continue;
        };
        if entries.next().is_none() {
            // removing a folder needs its parent writable, which a read-only flag prevents
            let parent: Vec<(&Path, &Path)> = dir.parent().map(|p| vec![(p, p)]).unwrap_or_default();
            match retry_unlocked(&parent, || fs::remove_dir(dir)) {
                Ok(()) => println!("  Removed empty dir: {}", dir.display()),
                Err(e) => eprintln!("  Warning: could not remove {}: {}", dir.display(), e),
            }
        }
    }
    Ok(())
}

/// Name of the folder, directly inside each scanned root, that receives everything the
/// program removes. Scans and plans ignore it, so quarantined copies are never mistaken for
/// the surviving copy of anything.
pub const QUARANTINE_DIR: &str = "dedup_quarantine";

/// Whether `path` is the quarantine folder or inside one.
pub fn in_quarantine(path: &Path) -> bool {
    path.components().any(|c| c.as_os_str() == QUARANTINE_DIR)
}

/// Move `path` (a file or a folder) into the quarantine folder `dir` under a numbered name
/// (`00000_<name>`) and note where it came from in `dir/manifest.txt`. Nothing is destroyed:
/// restoring is moving it back. A folder must be on the same filesystem as `dir` (which is
/// why each root has its own quarantine folder); a file is copied across if it is not.
pub fn quarantine(path: &Path, dir: &Path) -> Result<PathBuf> {
    use std::io::Write;
    fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let base = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("item")
        .to_string();
    // number from the items already there, not counting the manifest
    let mut n = fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name() != "manifest.txt")
        .count();
    let dest = loop {
        let candidate = dir.join(format!("{n:05}_{base}"));
        if !candidate.exists() {
            break candidate;
        }
        n += 1;
    };
    if path.is_dir() {
        rename_unlocking(path, &dest).with_context(|| {
            format!(
                "moving {} into the quarantine folder (it must be on the same filesystem)",
                path.display()
            )
        })?;
    } else {
        move_file(path, &dest)?;
    }
    let mut manifest = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("manifest.txt"))?;
    writeln!(
        manifest,
        "{}\t{}",
        dest.file_name().and_then(|n| n.to_str()).unwrap_or(""),
        path.display()
    )?;
    Ok(dest)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Ensure the parent directory of `path` exists, creating it if necessary.
fn ensure_parent_exists(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        create_dir_all_unlocking(parent)
            .with_context(|| format!("creating parent directory for {}", path.display()))?;
    }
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
    use std::fs;
    use tempfile::tempdir;

    // -----------------------------------------------------------------------
    // move_file
    // -----------------------------------------------------------------------

    #[test]
    fn test_move_file_basic() {
        let dir = tempdir().unwrap();
        let src = dir.path().join("a.txt");
        let dst = dir.path().join("b.txt");
        fs::write(&src, b"hello").unwrap();

        move_file(&src, &dst).unwrap();

        assert!(!src.exists());
        assert_eq!(fs::read(&dst).unwrap(), b"hello");
    }

    #[test]
    fn test_move_file_creates_parent() {
        let dir = tempdir().unwrap();
        let src = dir.path().join("a.txt");
        let dst = dir.path().join("sub/dir/b.txt");
        fs::write(&src, b"hello").unwrap();

        move_file(&src, &dst).unwrap();

        assert!(!src.exists());
        assert!(dst.exists());
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn test_cross_device_move_keeps_mtime_and_never_overwrites() {
        // /dev/shm is a different filesystem from the temp dir on most Linux systems;
        // where it is not, this just exercises the rename path
        let shm = Path::new("/dev/shm");
        if !shm.is_dir() {
            return;
        }
        let dir = tempdir().unwrap();
        let other = tempfile::tempdir_in(shm).unwrap();
        let src = dir.path().join("a.jpg");
        fs::write(&src, b"hello").unwrap();
        let old = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_300_000_000);
        fs::File::options().write(true).open(&src).unwrap().set_modified(old).unwrap();

        let dst = other.path().join("b.jpg");
        move_file(&src, &dst).unwrap();
        assert!(!src.exists());
        assert_eq!(fs::read(&dst).unwrap(), b"hello");
        assert_eq!(fs::metadata(&dst).unwrap().modified().unwrap(), old);

        // an existing destination is never replaced
        fs::write(&src, b"new").unwrap();
        assert!(move_file(&src, &dst).is_err());
        assert_eq!(fs::read(&dst).unwrap(), b"hello");
        assert!(src.exists());
    }

    /// A folder marked read-only the way Windows marks `Pictures` (NTFS shows it as `r-x`).
    #[cfg(unix)]
    fn lock(path: &Path) {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o555)).unwrap();
    }

    #[cfg(unix)]
    fn mode(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    #[cfg(unix)]
    fn test_read_only_folders_can_be_moved_into_and_out_of_and_the_flag_comes_back() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        fs::create_dir_all(root.join("src/Pictures/2001")).unwrap();
        fs::write(root.join("src/Pictures/2001/a.jpg"), b"photo").unwrap();
        fs::create_dir_all(root.join("quarantine")).unwrap();
        fs::create_dir_all(root.join("dest/locked")).unwrap();
        fs::write(root.join("src/Pictures/2001/b.jpg"), b"two").unwrap();
        lock(&root.join("src/Pictures/2001"));
        lock(&root.join("src/Pictures"));
        lock(&root.join("dest/locked"));

        // a locked folder renamed to another parent
        let moved = quarantine(&root.join("src/Pictures"), &root.join("quarantine")).unwrap();
        assert!(!root.join("src/Pictures").exists());
        assert_eq!(fs::read(moved.join("2001/a.jpg")).unwrap(), b"photo");
        assert_eq!(mode(&moved), 0o555, "the flag is put back");

        // a file moved out of a locked folder and into another
        let out = root.join("quarantine/2001_copy");
        fs::create_dir_all(&out).unwrap();
        move_file(&moved.join("2001/b.jpg"), &root.join("dest/locked/b.jpg")).unwrap();
        assert_eq!(fs::read(root.join("dest/locked/b.jpg")).unwrap(), b"two");
        assert_eq!(mode(&root.join("dest/locked")), 0o555);
        // a new folder made inside a locked one
        copy_new_file(&moved.join("2001/a.jpg"), &root.join("dest/locked/new/a.jpg")).unwrap();
        assert!(root.join("dest/locked/new/a.jpg").exists());

        // the files and folders can be removed too
        delete_file(&root.join("dest/locked/b.jpg")).unwrap();
        delete_dir_all(&moved).unwrap();
        assert!(!moved.exists());

        // an empty folder inside a locked one can be removed too
        lock_off(&root.join("dest/locked"));
        fs::create_dir_all(root.join("dest/locked/empty")).unwrap();
        lock(&root.join("dest/locked"));
        delete_empty_subdirs(&root.join("dest")).unwrap();
        assert!(!root.join("dest/locked/empty").exists());
        assert_eq!(mode(&root.join("dest/locked")), 0o555);

        // let the temp dir clean up
        lock_off(&root.join("dest/locked"));
    }

    #[cfg(unix)]
    fn lock_off(path: &Path) {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn test_move_file_missing_source_errors() {
        let dir = tempdir().unwrap();
        let src = dir.path().join("nonexistent.txt");
        let dst = dir.path().join("b.txt");

        assert!(move_file(&src, &dst).is_err());
    }

    // -----------------------------------------------------------------------
    // copy_file
    // -----------------------------------------------------------------------

    #[test]
    fn test_copy_file_basic() {
        let dir = tempdir().unwrap();
        let src = dir.path().join("a.txt");
        let dst = dir.path().join("b.txt");
        fs::write(&src, b"data").unwrap();

        copy_file(&src, &dst).unwrap();

        assert!(src.exists(), "source should still exist");
        assert_eq!(fs::read(&dst).unwrap(), b"data");
    }

    #[test]
    fn test_copy_file_creates_parent() {
        let dir = tempdir().unwrap();
        let src = dir.path().join("a.txt");
        let dst = dir.path().join("nested/dir/b.txt");
        fs::write(&src, b"data").unwrap();

        copy_file(&src, &dst).unwrap();

        assert!(dst.exists());
    }

    // -----------------------------------------------------------------------
    // delete_file
    // -----------------------------------------------------------------------

    #[test]
    fn test_delete_file_basic() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("a.txt");
        fs::write(&path, b"x").unwrap();

        delete_file(&path).unwrap();

        assert!(!path.exists());
    }

    #[test]
    fn test_delete_file_missing_errors() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("nonexistent.txt");

        assert!(delete_file(&path).is_err());
    }

    // -----------------------------------------------------------------------
    // ensure_dir_exists
    // -----------------------------------------------------------------------
    // delete_dir_all
    // -----------------------------------------------------------------------

    #[test]
    fn test_delete_dir_all_removes_tree() {
        let dir = tempdir().unwrap();
        let target = dir.path().join("tree");
        fs::create_dir_all(target.join("sub")).unwrap();
        fs::write(target.join("a.txt"), b"x").unwrap();
        fs::write(target.join("sub/b.txt"), b"y").unwrap();

        delete_dir_all(&target).unwrap();

        assert!(!target.exists());
    }

    #[test]
    fn test_delete_dir_all_missing_errors() {
        let dir = tempdir().unwrap();
        let target = dir.path().join("nonexistent");

        assert!(delete_dir_all(&target).is_err());
    }

    // -----------------------------------------------------------------------
    // delete_empty_subdirs
    // -----------------------------------------------------------------------

    #[test]
    fn test_delete_empty_subdirs_removes_empty_child() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        let empty = root.join("empty_sub");
        fs::create_dir(&empty).unwrap();

        delete_empty_subdirs(root).unwrap();

        assert!(!empty.exists(), "empty subdir should be removed");
        assert!(root.exists(), "root should not be removed");
    }

    #[test]
    fn test_delete_empty_subdirs_keeps_nonempty_child() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        let sub = root.join("sub");
        fs::create_dir(&sub).unwrap();
        fs::write(sub.join("file.txt"), b"x").unwrap();

        delete_empty_subdirs(root).unwrap();

        assert!(sub.exists(), "non-empty subdir should remain");
    }

    #[test]
    fn test_delete_empty_subdirs_removes_nested_empty() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        // root/a/b — both empty
        fs::create_dir_all(root.join("a/b")).unwrap();

        delete_empty_subdirs(root).unwrap();

        assert!(!root.join("a/b").exists());
        assert!(!root.join("a").exists());
        assert!(root.exists());
    }

    #[test]
    fn test_delete_empty_subdirs_never_removes_root() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        // root is itself empty (no children at all)
        delete_empty_subdirs(root).unwrap();
        assert!(root.exists(), "root must never be deleted");
    }

    // -----------------------------------------------------------------------
    // ensure_parent_exists
    // -----------------------------------------------------------------------

    #[test]
    fn test_ensure_parent_exists_creates_parents() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("a/b/c/file.txt");

        ensure_parent_exists(&path).unwrap();

        assert!(dir.path().join("a/b/c").is_dir());
    }

    #[test]
    fn test_ensure_parent_exists_no_parent_is_ok() {
        // A path with no parent (e.g. just a filename) should not error.
        ensure_parent_exists(Path::new("file.txt")).unwrap();
    }
}
