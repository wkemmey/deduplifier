use std::cell::RefCell;
use std::fs;
use std::io::Read;
use std::path::Path;

use anyhow::Result;
use rusqlite::Connection;
use sha2::{Digest, Sha256};

use crate::{db, utils};

/// Bytes read per call when hashing a file. Larger reads mean fewer system calls (about 8%
/// faster than 8 KiB reads on a cached file, where SHA-256 itself dominates) and give the OS
/// bigger chunks to read ahead.
const READ_BUFFER: usize = 1 << 20;

thread_local! {
    // One reusable buffer: allocating 1 MiB per file would dominate runs over many small files.
    static BUFFER: RefCell<Vec<u8>> = RefCell::new(vec![0u8; READ_BUFFER]);
}

pub fn compute_file_hash(path: &Path) -> Result<String> {
    let mut file = fs::File::open(path)?;
    let mut hasher = Sha256::new();
    BUFFER.with(|buffer| -> Result<()> {
        let mut buffer = buffer.borrow_mut();
        loop {
            let n = file.read(&mut buffer[..])?;
            if n == 0 {
                return Ok(());
            }
            hasher.update(&buffer[..n]);
        }
    })?;
    Ok(format!("{:x}", hasher.finalize()))
}

/// A file's hash, trusting the database only as far as it is still true: if the recorded size
/// and mtime match the file as it is now the stored hash is returned, otherwise the file is
/// re-hashed and the database refreshed. `size` and `mtime` are the file's current values.
pub fn verified_hash_of(conn: &Connection, path: &Path, size: u64, mtime: i64) -> Result<String> {
    if let Some(record) = db::get_file(conn, path)? {
        if record.modified == mtime && record.size as u64 == size {
            return Ok(record.hash);
        }
    }
    let hash = compute_file_hash(path)?;
    db::upsert_file(conn, path, &hash, size as i64, mtime)?;
    Ok(hash)
}

/// [`verified_hash_of`], reading the file's current size and mtime first.
pub fn verified_hash(conn: &Connection, path: &Path) -> Result<String> {
    let size = fs::metadata(path)?.len();
    verified_hash_of(conn, path, size, utils::mtime(path)?)
}

/// The hash and total size of a directory, from its immediate children as
/// `(name, hash, size)` — files with their content hash, subdirectories with their own
/// directory hash. Only names and content hashes go in (sorted by name for repeatability),
/// never full paths, so identical trees hash alike wherever they sit.
pub fn directory_hash(children: &mut [(String, String, u64)]) -> (String, u64) {
    children.sort_by(|a, b| a.0.cmp(&b.0));
    let mut hasher = Sha256::new();
    let mut total_size = 0u64;
    for (name, hash, size) in children.iter() {
        hasher.update(name.as_bytes());
        hasher.update(b":");
        hasher.update(hash.as_bytes());
        hasher.update(b"\n");
        total_size += size;
    }
    (format!("{:x}", hasher.finalize()), total_size)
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
    use crate::db::EMPTY_DIR_HASH;
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn test_compute_file_hash_known_value() {
        // SHA-256 of "hello world" (no newline) — verifies we produce the correct hash, not just a consistent one
        let dir = tempdir().unwrap();
        let file = dir.path().join("test.txt");
        fs::write(&file, "hello world").unwrap();
        assert_eq!(
            compute_file_hash(&file).unwrap(),
            "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9"
        );
    }

    #[test]
    fn test_compute_file_hash_of_an_empty_file() {
        let dir = tempdir().unwrap();
        let file = dir.path().join("empty");
        fs::write(&file, "").unwrap();
        assert_eq!(compute_file_hash(&file).unwrap(), EMPTY_DIR_HASH);
    }

    #[test]
    fn test_compute_file_hash_spans_several_read_buffers() {
        // 2.5 MiB with a pattern, so a wrong chunk boundary would change the hash
        let data: Vec<u8> = (0..(READ_BUFFER * 5 / 2)).map(|i| (i % 251) as u8).collect();
        let dir = tempdir().unwrap();
        let file = dir.path().join("big.bin");
        fs::write(&file, &data).unwrap();

        let expected = format!("{:x}", Sha256::digest(&data));

        assert_eq!(compute_file_hash(&file).unwrap(), expected);
        // and the reused buffer must not leak the previous file's bytes into a smaller one
        let small = dir.path().join("small.bin");
        fs::write(&small, b"abc").unwrap();
        assert_eq!(
            compute_file_hash(&small).unwrap(),
            format!("{:x}", Sha256::digest(b"abc"))
        );
    }

    #[test]
    fn test_compute_file_hash_deterministic() {
        let dir = tempdir().unwrap();
        let file = dir.path().join("test.txt");
        fs::write(&file, "hello world").unwrap();
        let hash1 = compute_file_hash(&file).unwrap();
        let hash2 = compute_file_hash(&file).unwrap();
        assert_eq!(hash1, hash2);
    }

    #[test]
    fn test_compute_file_hash_different_contents() {
        let dir = tempdir().unwrap();
        let f1 = dir.path().join("a.txt");
        let f2 = dir.path().join("b.txt");
        fs::write(&f1, "hello").unwrap();
        fs::write(&f2, "world").unwrap();
        assert_ne!(
            compute_file_hash(&f1).unwrap(),
            compute_file_hash(&f2).unwrap()
        );
    }

    #[test]
    fn test_compute_file_hash_same_contents() {
        let dir = tempdir().unwrap();
        let f1 = dir.path().join("a.txt");
        let f2 = dir.path().join("b.txt");
        fs::write(&f1, "same content").unwrap();
        fs::write(&f2, "same content").unwrap();
        assert_eq!(
            compute_file_hash(&f1).unwrap(),
            compute_file_hash(&f2).unwrap()
        );
    }

    // -----------------------------------------------------------------------
    // directory_hash
    // -----------------------------------------------------------------------

    fn child(name: &str, hash: &str, size: u64) -> (String, String, u64) {
        (name.to_string(), hash.to_string(), size)
    }

    #[test]
    fn test_directory_hash_of_an_empty_directory_is_the_empty_hash() {
        assert_eq!(directory_hash(&mut []), (EMPTY_DIR_HASH.to_string(), 0));
    }

    #[test]
    fn test_directory_hash_known_value() {
        // the stored format is `name:hash\n` per child, in name order; pinning it keeps
        // hashes in existing databases valid
        let (hash, size) = directory_hash(&mut [child("a.txt", "h1", 10), child("b", "h2", 20)]);
        assert_eq!(hash, format!("{:x}", Sha256::digest(b"a.txt:h1\nb:h2\n")));
        assert_eq!(size, 30);
    }

    #[test]
    fn test_directory_hash_does_not_depend_on_the_order_children_are_given() {
        let a = directory_hash(&mut [child("a", "h1", 1), child("b", "h2", 2)]);
        let b = directory_hash(&mut [child("b", "h2", 2), child("a", "h1", 1)]);
        assert_eq!(a, b);
    }

    #[test]
    fn test_directory_hash_changes_with_content_and_with_names() {
        let base = directory_hash(&mut [child("a.txt", "h1", 10)]);
        assert_ne!(base, directory_hash(&mut [child("a.txt", "different", 10)]));
        assert_ne!(base, directory_hash(&mut [child("renamed.txt", "h1", 10)]));
    }

    #[test]
    fn test_directory_hash_size_is_the_sum_of_children() {
        let (_, size) = directory_hash(&mut [child("a", "h1", 100), child("b", "h2", 200)]);
        assert_eq!(size, 300);
    }
}
