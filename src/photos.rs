use std::collections::HashSet;
use std::fs;
use std::io::{BufReader, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use rusqlite::Connection;
use walkdir::WalkDir;

use crate::{classify, db, file_system, hashing, labels, plan, utils};

// ---------------------------------------------------------------------------
// Date sanity
// ---------------------------------------------------------------------------

// Sanity-check range for EXIF dates
const YEAR_MIN: i32 = 1990;

// ---------------------------------------------------------------------------
// Public entry point
// ---------------------------------------------------------------------------

pub enum SortEvent<'a> {
    FileCount(usize),
    Duplicate(&'a Path),
    Moved(&'a Path, &'a Path),
    /// An already-sorted copy was moved to a more informative folder and/or file name.
    Relabeled(&'a Path, &'a Path),
}

pub struct SortStats {
    pub moved: usize,
    pub skipped: usize,
    pub deleted_dups: usize,
    pub relabeled: usize,
    /// Thumbnail databases and similar leftovers removed (or, with `dry_run`, that would be).
    pub junk_removed: usize,
}

#[derive(Default)]
pub struct SortOptions {
    /// Keep the descriptive folder name a photo came from as a subfolder of its date
    /// folder (`YYYY/YYYY-MM/YYYY-MM-DD/maine_vacation/`), and treat identical content
    /// anywhere under canon as a duplicate, keeping the more informative label and name.
    pub labels: bool,
    /// Work out and report what would happen, but change nothing. (Photos that would
    /// become duplicates of one another only by being moved are counted as moves.)
    pub dry_run: bool,
    /// Move duplicates into this folder instead of deleting them.
    pub quarantine: Option<PathBuf>,
    /// Leave photos inside junk folders (recycle bins, previews, …) alone.
    pub skip_junk: bool,
    /// Labels are never taken from this folder or anything above it. Defaults to the folder
    /// being sorted, so its own name is not a label; pass its parent to let it be one.
    pub label_root: Option<PathBuf>,
    /// Look for existing copies of a photo anywhere under this folder. Defaults to the
    /// destination.
    pub dedupe_root: Option<PathBuf>,
}

/// Written at the root of canon: which original folder each labeled date folder came from.
pub const CATALOG_FILE: &str = "albums_catalog.txt";

pub fn sort_root_opts(
    conn: &Connection,
    root: &Path,
    canon: &Path,
    options: &SortOptions,
    on_event: &mut impl FnMut(SortEvent<'_>),
) -> Result<SortStats> {
    let dest_root = canon;
    let root_str = utils::path_to_str(root)?.trim_end_matches(std::path::MAIN_SEPARATOR).to_string();

    let files: Vec<PathBuf> = WalkDir::new(root)
        .into_iter()
        .filter_entry(|e| {
            !(e.depth() > 0 && e.file_type().is_dir() && e.file_name() == file_system::QUARANTINE_DIR)
        })
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_file())
        .filter(|e| is_media(e.path()))
        .filter(|e| !utils::path_to_str(e.path()).is_ok_and(classify::is_photo_junk))
        .filter(|e| {
            !options.skip_junk
                || !utils::path_to_str(e.path())
                    .is_ok_and(|p| plan::junk_folder(p, &root_str).is_some())
        })
        .map(|e| e.into_path())
        .collect();

    on_event(SortEvent::FileCount(files.len()));

    let mut moved = 0usize;
    let mut skipped = 0usize;
    let mut deleted_dups = 0usize;
    let mut relabeled = 0usize;

    let label_root = options.label_root.as_deref().unwrap_or(root);
    let label_roots = vec![utils::path_to_str(label_root)?.to_string()];
    let dedupe_root = options.dedupe_root.as_deref().unwrap_or(dest_root);
    let mut catalog = (options.labels && !options.dry_run).then(|| Catalog::open(canon));

    for src in &files {
        let date = photo_date(src)?;
        let src_label = if options.labels {
            utils::path_to_str(src)
                .ok()
                .and_then(|s| labels::label_for_file(s, &label_roots))
        } else {
            None
        };
        let mut dest_dir = dest_root
            .join(format!("{:04}", date.0))
            .join(format!("{:04}-{:02}", date.0, date.1))
            .join(format!("{:04}-{:02}-{:02}", date.0, date.1, date.2));
        if let Some(label) = &src_label {
            dest_dir = dest_dir.join(label);
        }

        if let Some(src_parent) = src.parent() {
            if src_parent == dest_dir {
                skipped += 1;
                continue;
            }
        }

        if options.labels {
            if let Some(existing) = find_existing_copy(conn, src, dedupe_root, dest_root)? {
                let kept = upgrade_existing(
                    conn,
                    &existing,
                    dest_root,
                    src_label.as_deref(),
                    src,
                    options.dry_run,
                    on_event,
                )?;
                if kept != existing {
                    relabeled += 1;
                }
                if let (Some(catalog), Some(_), Some(original)) =
                    (catalog.as_mut(), &src_label, src.parent())
                {
                    if let Some(folder) = kept.parent() {
                        catalog.record(folder, original)?;
                    }
                }
                on_event(SortEvent::Duplicate(src));
                if !options.dry_run {
                    remove_duplicate(conn, src, options)?;
                }
                deleted_dups += 1;
                continue;
            }
        }

        let dest_path = resolve_dest(src, &dest_dir, conn)?;

        match dest_path {
            DestResult::TrueDuplicate => {
                on_event(SortEvent::Duplicate(src));
                if !options.dry_run {
                    remove_duplicate(conn, src, options)?;
                }
                deleted_dups += 1;
            }
            DestResult::Path(dest) => {
                let original = src.parent().map(Path::to_path_buf);
                if !options.dry_run {
                    file_system::move_file(src, &dest)?;
                    db::move_file(conn, src, &dest)?;
                    if let (Some(catalog), Some(_), Some(original)) =
                        (catalog.as_mut(), &src_label, original)
                    {
                        catalog.record(&dest_dir, &original)?;
                    }
                }
                on_event(SortEvent::Moved(src, &dest));
                moved += 1;
            }
        }
    }

    // Thumbnail databases and the like, left behind by photo programs, are of no use once the
    // photos are filed. Junk folders are left alone when asked, as for the photos.
    let junk_files: Vec<PathBuf> = WalkDir::new(root)
        .into_iter()
        .filter_entry(|e| {
            !(e.depth() > 0 && e.file_type().is_dir() && e.file_name() == file_system::QUARANTINE_DIR)
        })
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_file())
        .filter(|e| {
            utils::path_to_str(e.path()).is_ok_and(|p| {
                classify::is_photo_junk(p)
                    && !(options.skip_junk && plan::junk_folder(p, &root_str).is_some())
            })
        })
        .map(|e| e.into_path())
        .collect();
    let junk_removed = junk_files.len();
    if !options.dry_run {
        for file in &junk_files {
            match &options.quarantine {
                Some(dir) => {
                    file_system::quarantine(file, dir)?;
                }
                None => file_system::delete_file(file)?,
            }
            db::remove_file(conn, file)?;
        }
        file_system::delete_empty_subdirs(root)?;
    }

    Ok(SortStats {
        moved,
        skipped,
        deleted_dups,
        relabeled,
        junk_removed,
    })
}

/// Remove a photo that is a duplicate of one already filed: quarantine it if asked to,
/// otherwise delete it.
fn remove_duplicate(conn: &Connection, src: &Path, options: &SortOptions) -> Result<()> {
    match &options.quarantine {
        Some(dir) => {
            file_system::quarantine(src, dir)?;
        }
        None => file_system::delete_file(src)?,
    }
    db::remove_file(conn, src)
}

// ---------------------------------------------------------------------------
// Labels: duplicates anywhere under canon, and the catalog
// ---------------------------------------------------------------------------

/// Another copy of `src`'s content filed under `search_root` (preferably one inside
/// `prefer_root`, the date hierarchy, where its label and name can be improved). Nothing is
/// taken on trust from the database: a candidate must exist and still hash to `src`'s hash.
fn find_existing_copy(
    conn: &Connection,
    src: &Path,
    search_root: &Path,
    prefer_root: &Path,
) -> Result<Option<PathBuf>> {
    let hash = hashing::verified_hash(conn, src)
        .with_context(|| format!("hashing {}", src.display()))?;
    let mut found: Vec<PathBuf> = Vec::new();
    for record in db::files_with_hash(conn, &hash)? {
        let path = PathBuf::from(&record.path);
        if path == src || !path.starts_with(search_root) || !path.is_file() {
            continue;
        }
        if hashing::verified_hash(conn, &path).is_ok_and(|actual| actual == hash) {
            found.push(path);
        }
    }
    let preferred = found.iter().position(|p| p.starts_with(prefer_root));
    Ok(match preferred {
        Some(i) => Some(found.swap_remove(i)),
        None => found.into_iter().next(),
    })
}

/// `existing` is a copy of `src` already in the date hierarchy under `canon`. If `src` came
/// from a more informative folder, or has a more informative file name, move `existing` to
/// the better folder and/or rename it. Returns where the surviving copy now is (or, with
/// `dry_run`, would be).
fn upgrade_existing(
    conn: &Connection,
    existing: &Path,
    canon: &Path,
    src_label: Option<&str>,
    src: &Path,
    dry_run: bool,
    on_event: &mut impl FnMut(SortEvent<'_>),
) -> Result<PathBuf> {
    let Ok(relative) = existing.strip_prefix(canon) else {
        return Ok(existing.to_path_buf());
    };
    let parts: Vec<String> = relative
        .components()
        .map(|c| c.as_os_str().to_string_lossy().to_string())
        .collect();
    // Only files in the date hierarchy: YYYY/YYYY-MM/YYYY-MM-DD[/label]/file
    let in_date_hierarchy = matches!(parts.len(), 4 | 5)
        && parts[0].len() == 4
        && parts[0].chars().all(|c| c.is_ascii_digit())
        && parts[1].starts_with(&parts[0])
        && parts[2].starts_with(&parts[1]);
    if !in_date_hierarchy {
        return Ok(existing.to_path_buf());
    }

    let existing_label = (parts.len() == 5).then(|| parts[3].clone());
    let best_label = labels::prefer_label(existing_label.clone(), src_label.map(str::to_string));
    let existing_name = parts[parts.len() - 1].clone();
    let src_name = src
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(&existing_name)
        .to_string();
    let stem = |name: &str| {
        Path::new(name)
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or(name)
            .to_string()
    };
    let new_name = if labels::is_generic_file_stem(&stem(&existing_name))
        && !labels::is_generic_file_stem(&stem(&src_name))
    {
        src_name
    } else {
        existing_name.clone()
    };
    if best_label == existing_label && new_name == existing_name {
        return Ok(existing.to_path_buf());
    }

    let day_dir = canon.join(&parts[0]).join(&parts[1]).join(&parts[2]);
    let target_dir = match &best_label {
        Some(label) => day_dir.join(label),
        None => day_dir,
    };
    let target = free_path(&target_dir, &new_name);
    if dry_run {
        on_event(SortEvent::Relabeled(existing, &target));
        return Ok(target);
    }
    file_system::move_file(existing, &target)?;
    db::move_file(conn, existing, &target)?;
    on_event(SortEvent::Relabeled(existing, &target));
    if let Some(old_dir) = existing.parent() {
        // only succeeds if the old label folder is now empty
        let _ = fs::remove_dir(old_dir);
    }
    Ok(target)
}

/// `dir/name`, or `dir/stem-N.ext` if that is taken.
fn free_path(dir: &Path, name: &str) -> PathBuf {
    let plain = dir.join(name);
    if !plain.exists() {
        return plain;
    }
    let stem = Path::new(name)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(name);
    let ext = Path::new(name)
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| format!(".{e}"))
        .unwrap_or_default();
    (1..)
        .map(|n| dir.join(format!("{stem}-{n}{ext}")))
        .find(|p| !p.exists())
        .expect("unbounded range")
}

/// Append-only record of which original folder name each labeled date folder came from,
/// so a name is not lost when its photos merge into a folder with a different label.
struct Catalog {
    path: PathBuf,
    canon: PathBuf,
    seen: HashSet<String>,
}

impl Catalog {
    fn open(canon: &Path) -> Self {
        let path = canon.join(CATALOG_FILE);
        let seen = fs::read_to_string(&path)
            .map(|text| text.lines().map(str::to_string).collect())
            .unwrap_or_default();
        Catalog {
            path,
            canon: canon.to_path_buf(),
            seen,
        }
    }

    fn record(&mut self, dest_dir: &Path, original_dir: &Path) -> Result<()> {
        let relative = dest_dir.strip_prefix(&self.canon).unwrap_or(dest_dir);
        let line = format!("{}\t{}", relative.display(), original_dir.display());
        if !self.seen.insert(line.clone()) {
            return Ok(());
        }
        let is_new = !self.path.exists();
        let mut file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .with_context(|| format!("opening {}", self.path.display()))?;
        if is_new {
            writeln!(file, "# folder under canon<TAB>original folder its photos came from")?;
        }
        writeln!(file, "{line}")?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Destination path resolution
// ---------------------------------------------------------------------------

enum DestResult {
    Path(PathBuf),
    TrueDuplicate,
}

/// Return the destination path for `src` inside `dest_dir`, handling collisions.
/// If an identical file (same hash) already exists there, return TrueDuplicate.
fn resolve_dest(src: &Path, dest_dir: &Path, conn: &Connection) -> Result<DestResult> {
    let fname = src.file_name().and_then(|n| n.to_str()).unwrap_or("file");

    let stem = Path::new(fname)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("file");
    let ext = Path::new(fname)
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| format!(".{}", e))
        .unwrap_or_default();

    // Try the plain name first, then -1, -2, …
    let mut candidate = dest_dir.join(fname);
    let mut suffix = 0u32;

    loop {
        if !candidate.exists() {
            return Ok(DestResult::Path(candidate));
        }

        // File exists at destination — compare hashes
        let src_hash = hashing::compute_file_hash(src)
            .with_context(|| format!("hashing {}", src.display()))?;
        let dest_hash = hashing::compute_file_hash(&candidate)
            .with_context(|| format!("hashing {}", candidate.display()))?;

        if src_hash == dest_hash {
            return Ok(DestResult::TrueDuplicate);
        }

        // Different content — try next suffix
        suffix += 1;
        // Keep the newer file under the suffixed name; we're moving src,
        // so src gets the suffix (dest stays as-is).
        candidate = dest_dir.join(format!("{}-{}{}", stem, suffix, ext));
        let _ = conn; // conn reserved for future use if needed here
    }
}

// ---------------------------------------------------------------------------
// Date extraction
// ---------------------------------------------------------------------------

/// Returns (year, month, day) for the file.
/// Tries EXIF DateTimeOriginal first; falls back to mtime.
fn photo_date(path: &Path) -> Result<(i32, u32, u32)> {
    if let Some(date) = exif_date(path) {
        return Ok(date);
    }
    mtime_date(path)
}

/// How much of a TIFF-based file (RAW photos) is read before giving up on finding the date there.
const TIFF_PREFIX_BYTES: u64 = 512 * 1024;

const ORIGINAL_DATE_TAGS: &[exif::Tag] = &[exif::Tag::DateTimeOriginal, exif::Tag::DateTimeDigitized];

fn exif_date(path: &Path) -> Option<(i32, u32, u32)> {
    if let Some(date) = tiff_prefix_date(path) {
        return Some(date);
    }
    let file = fs::File::open(path).ok()?;
    let mut reader = BufReader::new(file);
    let exif = exif::Reader::new().read_from_container(&mut reader).ok()?;
    // Prefer DateTimeOriginal, fall back to DateTimeDigitized, then DateTime
    date_from_exif(
        &exif,
        &[
            exif::Tag::DateTimeOriginal,
            exif::Tag::DateTimeDigitized,
            exif::Tag::DateTime,
        ],
    )
}

/// RAW formats (`.CR2`, `.NEF`, `.ARW`, `.DNG` …) are TIFF files of 20 MB or more, and the
/// EXIF library reads the whole file for them. The capture date is near the start, so try the
/// first part alone; `None` means it was not found there and the caller reads everything.
/// Only the capture dates count here: a file's `DateTime` can be a later edit.
fn tiff_prefix_date(path: &Path) -> Option<(i32, u32, u32)> {
    use std::io::Read;
    let mut prefix = Vec::new();
    fs::File::open(path)
        .ok()?
        .take(TIFF_PREFIX_BYTES)
        .read_to_end(&mut prefix)
        .ok()?;
    if !(prefix.starts_with(b"II*\0") || prefix.starts_with(b"MM\0*")) {
        return None;
    }
    let exif = exif::Reader::new()
        .continue_on_error(true)
        .read_raw(prefix)
        .or_else(|e| e.distill_partial_result(|_| {}))
        .ok()?;
    date_from_exif(&exif, ORIGINAL_DATE_TAGS)
}

fn date_from_exif(exif: &exif::Exif, tags: &[exif::Tag]) -> Option<(i32, u32, u32)> {
    for tag in tags {
        if let Some(field) = exif.get_field(*tag, exif::In::PRIMARY) {
            if let exif::Value::Ascii(ref vecs) = field.value {
                if let Some(bytes) = vecs.first() {
                    // Format: "YYYY:MM:DD HH:MM:SS"
                    if let Ok(s) = std::str::from_utf8(bytes) {
                        if let Some((year, month, day)) = parse_exif_date(s) {
                            if year >= YEAR_MIN {
                                return Some((year, month, day));
                            }
                        }
                    }
                }
            }
        }
    }
    None
}

fn parse_exif_date(s: &str) -> Option<(i32, u32, u32)> {
    // "YYYY:MM:DD HH:MM:SS"
    let parts: Vec<&str> = s.splitn(2, ' ').collect();
    let date_part = parts.first()?;
    let date_fields: Vec<&str> = date_part.split(':').collect();
    if date_fields.len() < 3 {
        return None;
    }
    let year: i32 = date_fields[0].parse().ok()?;
    let month: u32 = date_fields[1].parse().ok()?;
    let day: u32 = date_fields[2].parse().ok()?;
    if month == 0 || month > 12 || day == 0 || day > 31 {
        return None;
    }
    Some((year, month, day))
}

fn mtime_date(path: &Path) -> Result<(i32, u32, u32)> {
    Ok(utils::secs_to_ymd(utils::mtime(path)?))
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn is_media(path: &Path) -> bool {
    path.to_str().is_some_and(classify::is_photo_or_video)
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
    use crate::utils::secs_to_ymd;
    use rusqlite::Connection;
    use std::fs;
    use std::time::UNIX_EPOCH;
    use tempfile::tempdir;

    fn open_test_db() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        db::setup_schema(&conn).unwrap();
        conn
    }

    /// Sorting without labels: the original behaviour.
    fn sort_root(
        conn: &Connection,
        root: &Path,
        canon: &Path,
        on_event: &mut impl FnMut(SortEvent<'_>),
    ) -> Result<SortStats> {
        sort_root_opts(conn, root, canon, &SortOptions::default(), on_event)
    }

    // -- Unit: parse_exif_date -----------------------------------------------

    #[test]
    fn test_parse_exif_date_valid() {
        assert_eq!(parse_exif_date("2009:01:05 16:17:00"), Some((2009, 1, 5)));
    }

    #[test]
    fn test_parse_exif_date_no_time() {
        // splitn(2, ' ') on a string with no space still yields the whole string
        // as the date portion, which parses fine.
        assert_eq!(parse_exif_date("2009:01:05"), Some((2009, 1, 5)));
    }

    #[test]
    fn test_parse_exif_date_invalid_month() {
        assert_eq!(parse_exif_date("2009:13:05 00:00:00"), None);
    }

    #[test]
    fn test_parse_exif_date_zero_day() {
        assert_eq!(parse_exif_date("2009:01:00 00:00:00"), None);
    }

    #[test]
    fn test_parse_exif_date_garbage() {
        assert_eq!(parse_exif_date("not a date"), None);
    }

    /// A little-endian TIFF whose IFD0 points at an EXIF IFD at `exif_at`, holding
    /// DateTimeOriginal `date`, followed by zeros up to `total` bytes.
    fn tiff_with_date(date: &str, exif_at: usize, total: usize) -> Vec<u8> {
        let mut out = vec![0u8; total];
        out[..8].copy_from_slice(b"II*\0\x08\0\0\0");
        // IFD0 at 8: one entry, ExifIFD pointer (0x8769, LONG, 1)
        let mut ifd0 = Vec::new();
        ifd0.extend_from_slice(&1u16.to_le_bytes());
        ifd0.extend_from_slice(&0x8769u16.to_le_bytes());
        ifd0.extend_from_slice(&4u16.to_le_bytes());
        ifd0.extend_from_slice(&1u32.to_le_bytes());
        ifd0.extend_from_slice(&(exif_at as u32).to_le_bytes());
        ifd0.extend_from_slice(&0u32.to_le_bytes());
        out[8..8 + ifd0.len()].copy_from_slice(&ifd0);
        // EXIF IFD: one entry, DateTimeOriginal (0x9003, ASCII, 20) stored right after it
        let value_at = exif_at + 2 + 12 + 4;
        let mut exif = Vec::new();
        exif.extend_from_slice(&1u16.to_le_bytes());
        exif.extend_from_slice(&0x9003u16.to_le_bytes());
        exif.extend_from_slice(&2u16.to_le_bytes());
        exif.extend_from_slice(&20u32.to_le_bytes());
        exif.extend_from_slice(&(value_at as u32).to_le_bytes());
        exif.extend_from_slice(&0u32.to_le_bytes());
        out[exif_at..exif_at + exif.len()].copy_from_slice(&exif);
        out[value_at..value_at + date.len()].copy_from_slice(date.as_bytes());
        out
    }

    #[test]
    fn a_raw_files_date_is_found_in_its_first_part() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("a.CR2");
        fs::write(&path, tiff_with_date("2012:05:06 07:08:09", 100, 3 << 20)).unwrap();
        assert_eq!(tiff_prefix_date(&path), Some((2012, 5, 6)));
        assert_eq!(exif_date(&path), Some((2012, 5, 6)));
    }

    #[test]
    fn a_date_beyond_the_first_part_is_still_found_by_reading_the_whole_file() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("b.CR2");
        let at = (TIFF_PREFIX_BYTES as usize) + 4096;
        fs::write(&path, tiff_with_date("2011:01:02 03:04:05", at, at + 4096)).unwrap();
        assert_eq!(tiff_prefix_date(&path), None);
        assert_eq!(exif_date(&path), Some((2011, 1, 2)));
    }
    // -- Unit: is_media ------------------------------------------------------

    #[test]
    fn test_is_media_known_extensions() {
        for ext in &["jpg", "JPG", "Jpg", "mp4", "CR2", "heic", "thm"] {
            assert!(
                is_media(Path::new(&format!("file.{}", ext))),
                "expected {} to be media",
                ext
            );
        }
    }

    #[test]
    fn test_is_media_unknown_extensions() {
        for ext in &["txt", "xml", "db", "rs", "pdf"] {
            assert!(
                !is_media(Path::new(&format!("file.{}", ext))),
                "expected {} not to be media",
                ext
            );
        }
    }

    #[test]
    fn test_is_media_no_extension() {
        assert!(!is_media(Path::new("README")));
    }

    // -- Integration: sort_root ----------------------------------------------

    /// Helper: write bytes to a file, creating parent dirs.
    fn write_file(path: &Path, content: &[u8]) {
        if let Some(p) = path.parent() {
            fs::create_dir_all(p).unwrap();
        }
        fs::write(path, content).unwrap();
    }

    #[test]
    fn test_sort_root_moves_file_by_mtime() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        let conn = open_test_db();

        // Create a JPEG with a known mtime via filetime
        let src = root.join("photo.jpg");
        write_file(&src, b"fake jpeg content");

        // Set mtime to 2009-01-05 (Unix: 1230422400)
        let mtime = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1230422400);
        fs::File::open(&src)
            .unwrap()
            .set_modified(mtime)
            .unwrap_or(()); // best-effort; fallback if unsupported

        sort_root(&conn, root, root, &mut |_| ()).unwrap();

        // File should have moved somewhere under root/YYYY/...
        // We don't assert the exact date since set_modified may not work everywhere,
        // but we can assert the original location is gone and exactly one jpg exists.
        let remaining: Vec<_> = WalkDir::new(root)
            .into_iter()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().and_then(|x| x.to_str()) == Some("jpg"))
            .collect();
        assert_eq!(
            remaining.len(),
            1,
            "exactly one jpg should exist after sort"
        );
        assert_ne!(
            remaining[0].path(),
            src.as_path(),
            "jpg should have moved from its original location"
        );
    }

    #[test]
    fn test_sort_root_skips_already_sorted() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        let conn = open_test_db();

        // Write a file, then figure out what date dir sort_root would compute
        // from its mtime (we can't set mtime portably, so derive the dir)
        let tmp = root.join("photo.jpg");
        write_file(&tmp, b"already sorted");
        let secs = fs::metadata(&tmp)
            .unwrap()
            .modified()
            .unwrap()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let (y, m, d) = secs_to_ymd(secs);
        let target_dir = root
            .join(format!("{:04}", y))
            .join(format!("{:04}-{:02}", y, m))
            .join(format!("{:04}-{:02}-{:02}", y, m, d));
        let target = target_dir.join("photo.jpg");

        // Move the file to where sort_root would put it
        fs::create_dir_all(&target_dir).unwrap();
        fs::rename(&tmp, &target).unwrap();

        sort_root(&conn, root, root, &mut |_| ()).unwrap();

        // File should still be in place — already sorted
        assert!(target.exists(), "already-sorted file should not move");
    }

    #[test]
    fn test_sort_root_removes_true_duplicate() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        let conn = open_test_db();

        let content = b"identical photo content";

        // Source file in an unsorted subdir
        let src_dir = root.join("album");
        let src = src_dir.join("photo.jpg");
        write_file(&src, content);

        // Determine where sort_root will try to put it (mtime-based)
        let secs = fs::metadata(&src)
            .unwrap()
            .modified()
            .unwrap()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let (y, m, d) = secs_to_ymd(secs);
        let dest_dir = root
            .join(format!("{:04}", y))
            .join(format!("{:04}-{:02}", y, m))
            .join(format!("{:04}-{:02}-{:02}", y, m, d));
        let dest = dest_dir.join("photo.jpg");

        // Pre-place the identical file at the destination
        write_file(&dest, content);

        sort_root(&conn, root, root, &mut |_| ()).unwrap();

        // Source should be deleted (true duplicate)
        assert!(!src.exists(), "true duplicate source should be removed");
        // Destination should still exist
        assert!(dest.exists(), "destination copy should remain");
    }

    #[test]
    fn test_sort_root_suffixes_name_collision() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        let conn = open_test_db();

        // Source file
        let src_dir = root.join("album");
        let src = src_dir.join("photo.jpg");
        write_file(&src, b"version A");

        // Determine destination dir
        let secs = fs::metadata(&src)
            .unwrap()
            .modified()
            .unwrap()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let (y, m, d) = secs_to_ymd(secs);
        let dest_dir = root
            .join(format!("{:04}", y))
            .join(format!("{:04}-{:02}", y, m))
            .join(format!("{:04}-{:02}-{:02}", y, m, d));

        // Pre-place a DIFFERENT file with the same name
        write_file(&dest_dir.join("photo.jpg"), b"version B");

        sort_root(&conn, root, root, &mut |_| ()).unwrap();

        // Source should be gone from original location
        assert!(!src.exists(), "source should have moved");
        // A suffixed copy should exist at the destination
        assert!(
            dest_dir.join("photo-1.jpg").exists(),
            "suffixed file photo-1.jpg should exist"
        );
        // Original destination should be untouched
        assert!(dest_dir.join("photo.jpg").exists());
    }

    #[test]
    fn test_sort_root_leaves_non_media_alone() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        let conn = open_test_db();

        let txt = root.join("notes.txt");
        write_file(&txt, b"some notes");

        sort_root(&conn, root, root, &mut |_| ()).unwrap();

        assert!(txt.exists(), "non-media files should not be moved");
    }

    #[test]
    fn test_sort_root_deletes_empty_subdir() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        let conn = open_test_db();

        // Create a subdir with a single photo
        let album = root.join("summer_vacation");
        let src = album.join("photo.jpg");
        write_file(&src, b"vacation photo");

        sort_root(&conn, root, root, &mut |_| ()).unwrap();

        // The photo moved out, so summer_vacation should be gone
        assert!(
            !album.exists(),
            "empty album subdir should be removed after photos are moved out"
        );
    }

    #[test]
    fn test_sort_root_keeps_nonempty_subdir() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        let conn = open_test_db();

        let album = root.join("mixed");
        let photo = album.join("photo.jpg");
        let notes = album.join("notes.txt");
        write_file(&photo, b"photo");
        write_file(&notes, b"notes");

        sort_root(&conn, root, root, &mut |_| ()).unwrap();

        // Photo moved, but notes.txt keeps the dir non-empty
        assert!(
            album.exists(),
            "subdir with remaining non-media files should not be deleted"
        );
        assert!(notes.exists());
    }

    #[test]
    fn test_sort_root_with_canon() {
        let dir = tempdir().unwrap();
        let src_root = dir.path().join("source");
        let canon_root = dir.path().join("canon");
        fs::create_dir_all(&src_root).unwrap();
        fs::create_dir_all(&canon_root).unwrap();
        let conn = open_test_db();

        let src = src_root.join("photo.jpg");
        write_file(&src, b"canon test photo");

        sort_root(&conn, &src_root, &canon_root, &mut |_| ()).unwrap();

        // File should have moved into canon_root, not src_root
        let moved: Vec<_> = WalkDir::new(&canon_root)
            .into_iter()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().and_then(|x| x.to_str()) == Some("jpg"))
            .collect();
        assert_eq!(moved.len(), 1, "photo should be under canon root");

        let in_src: Vec<_> = WalkDir::new(&src_root)
            .into_iter()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().and_then(|x| x.to_str()) == Some("jpg"))
            .collect();
        assert_eq!(in_src.len(), 0, "photo should not remain under source root");
    }

    // -- Labeled sort ---------------------------------------------------------

    /// 2009-01-05 00:00:00 UTC
    const DAY: u64 = 1231113600;

    fn set_mtime(path: &Path, secs: u64) {
        let file = fs::OpenOptions::new().write(true).open(path).unwrap();
        file.set_modified(UNIX_EPOCH + std::time::Duration::from_secs(secs))
            .unwrap();
    }

    fn photo(path: &Path, content: &[u8]) {
        write_file(path, content);
        set_mtime(path, DAY);
    }

    fn register(conn: &Connection, path: &Path) {
        let hash = hashing::compute_file_hash(path).unwrap();
        let size = fs::metadata(path).unwrap().len() as i64;
        db::upsert_file(conn, path, &hash, size, 0).unwrap();
    }

    fn sort_labeled(conn: &Connection, src_root: &Path, canon: &Path) -> SortStats {
        sort_root_opts(
            conn,
            src_root,
            canon,
            &SortOptions { labels: true, ..Default::default() },
            &mut |_| (),
        )
        .unwrap()
    }

    fn day_dir(canon: &Path) -> PathBuf {
        canon.join("2009").join("2009-01").join("2009-01-05")
    }

    fn jpgs(root: &Path) -> Vec<PathBuf> {
        WalkDir::new(root)
            .into_iter()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().and_then(|x| x.to_str()) == Some("jpg"))
            .map(|e| e.into_path())
            .collect()
    }

    #[test]
    fn test_labels_put_photos_in_a_label_subfolder_and_record_the_original_name() {
        let dir = tempdir().unwrap();
        let (src_root, canon) = (dir.path().join("src"), dir.path().join("canon"));
        fs::create_dir_all(&canon).unwrap();
        let conn = open_test_db();
        photo(&src_root.join("Megan's birthday").join("IMG_1.jpg"), b"one");
        photo(&src_root.join("Pictures").join("IMG_2.jpg"), b"two");

        sort_labeled(&conn, &src_root, &canon);

        assert!(day_dir(&canon).join("megans_birthday").join("IMG_1.jpg").exists());
        assert!(day_dir(&canon).join("IMG_2.jpg").exists(), "generic folder -> plain date folder");
        let catalog = fs::read_to_string(canon.join(CATALOG_FILE)).unwrap();
        assert!(catalog.contains("2009/2009-01/2009-01-05/megans_birthday\t"), "{catalog}");
        assert!(catalog.contains("Megan's birthday"), "{catalog}");
    }

    #[test]
    fn test_duplicate_with_a_better_label_moves_the_existing_copy_there() {
        let dir = tempdir().unwrap();
        let (src_root, canon) = (dir.path().join("src"), dir.path().join("canon"));
        let conn = open_test_db();
        let existing = day_dir(&canon).join("IMG_1.jpg");
        photo(&existing, b"same photo");
        register(&conn, &existing);
        let incoming = src_root.join("maine vacation").join("IMG_1.jpg");
        photo(&incoming, b"same photo");

        let stats = sort_labeled(&conn, &src_root, &canon);

        assert_eq!((stats.deleted_dups, stats.relabeled), (1, 1));
        assert_eq!(jpgs(dir.path()), vec![day_dir(&canon).join("maine_vacation").join("IMG_1.jpg")]);
    }

    #[test]
    fn test_duplicate_with_a_more_informative_name_renames_the_existing_copy() {
        let dir = tempdir().unwrap();
        let (src_root, canon) = (dir.path().join("src"), dir.path().join("canon"));
        let conn = open_test_db();
        let existing = day_dir(&canon).join("IMG_1.jpg");
        photo(&existing, b"same photo");
        register(&conn, &existing);
        photo(&src_root.join("Pictures").join("megan_blowing_candles.jpg"), b"same photo");

        sort_labeled(&conn, &src_root, &canon);

        assert_eq!(jpgs(dir.path()), vec![day_dir(&canon).join("megan_blowing_candles.jpg")]);
    }

    #[test]
    fn test_duplicate_never_downgrades_an_existing_label_or_name() {
        let dir = tempdir().unwrap();
        let (src_root, canon) = (dir.path().join("src"), dir.path().join("canon"));
        let conn = open_test_db();
        let existing = day_dir(&canon).join("maine_vacation").join("cake.jpg");
        photo(&existing, b"same photo");
        register(&conn, &existing);
        photo(&src_root.join("Pictures").join("IMG_1.jpg"), b"same photo");

        let stats = sort_labeled(&conn, &src_root, &canon);

        assert_eq!((stats.deleted_dups, stats.relabeled), (1, 0));
        assert_eq!(jpgs(dir.path()), vec![existing]);
    }

    #[test]
    fn test_labels_are_stable_when_canon_is_sorted_again() {
        let dir = tempdir().unwrap();
        let canon = dir.path().join("canon");
        let conn = open_test_db();
        photo(&canon.join("trip").join("IMG_1.jpg"), b"one");
        sort_labeled(&conn, &canon, &canon);
        let first = jpgs(&canon);

        let stats = sort_labeled(&conn, &canon, &canon);

        assert_eq!(stats.moved, 0);
        assert_eq!(jpgs(&canon), first);
    }

    // -- Options used when applying a plan ---------------------------------------

    fn sort_with(conn: &Connection, src_root: &Path, canon: &Path, options: SortOptions) -> SortStats {
        sort_root_opts(conn, src_root, canon, &options, &mut |_| ()).unwrap()
    }

    #[test]
    fn photo_leftovers_are_removed_after_a_sort_but_only_those_exact_kinds() {
        let dir = tempdir().unwrap();
        let (src_root, canon) = (dir.path().join("src"), dir.path().join("canon"));
        let conn = open_test_db();
        let album = src_root.join("Maine Vacation");
        photo(&album.join("IMG_1.jpg"), b"one");
        for junk in ["Thumbs.db", "Picasa.ini", "ZbThumbnail.info", "hpothb07.dat", "hpothb07.tif", "desktop.ini"] {
            photo(&album.join(junk), b"junk");
        }
        photo(&src_root.join("iPod Photo Cache/F1/F1019.ithmb"), b"cache");
        // not junk: an .ithmb elsewhere, a real tif, a document
        photo(&src_root.join("other/F1019.ithmb"), b"keep");
        photo(&album.join("scan.tif"), b"keep");
        photo(&album.join("notes.doc"), b"keep");

        let stats = sort_with(&conn, &src_root, &canon, SortOptions { labels: true, ..Default::default() });

        assert_eq!(stats.junk_removed, 7);
        for gone in ["Thumbs.db", "Picasa.ini", "ZbThumbnail.info", "hpothb07.dat", "hpothb07.tif", "desktop.ini"] {
            assert!(!album.join(gone).exists(), "{gone}");
        }
        assert!(!src_root.join("iPod Photo Cache").exists(), "the emptied cache folder goes too");
        assert!(src_root.join("other/F1019.ithmb").exists());
        // a real tif is a photo: it is filed, not deleted
        let filed = WalkDir::new(&canon).into_iter().flatten().filter(|e| e.file_name() == "scan.tif").count();
        assert_eq!(filed, 1);
        assert!(album.join("notes.doc").exists());
    }

    #[test]
    fn photo_leftovers_respect_dry_run_quarantine_and_junk_folders() {
        let dir = tempdir().unwrap();
        let (src_root, canon, q) = (dir.path().join("src"), dir.path().join("canon"), dir.path().join("q"));
        let conn = open_test_db();
        photo(&src_root.join("a/IMG_1.jpg"), b"one");
        photo(&src_root.join("a/Thumbs.db"), b"t");
        photo(&src_root.join("$RECYCLE.BIN/x/Thumbs.db"), b"t2");

        let dry = sort_with(&conn, &src_root, &canon, SortOptions { dry_run: true, skip_junk: true, ..Default::default() });
        assert_eq!(dry.junk_removed, 1, "the one outside the recycle bin");
        assert!(src_root.join("a/Thumbs.db").exists());

        let stats = sort_with(
            &conn,
            &src_root,
            &canon,
            SortOptions { quarantine: Some(q.clone()), skip_junk: true, ..Default::default() },
        );
        assert_eq!(stats.junk_removed, 1);
        assert!(!src_root.join("a/Thumbs.db").exists());
        assert!(src_root.join("$RECYCLE.BIN/x/Thumbs.db").exists());
        assert!(fs::read_to_string(q.join("manifest.txt")).unwrap().contains("Thumbs.db"));
    }

    #[test]
    fn test_dry_run_reports_but_changes_nothing() {
        let dir = tempdir().unwrap();
        let (src_root, canon) = (dir.path().join("src"), dir.path().join("canon"));
        let conn = open_test_db();
        let existing = day_dir(&canon).join("IMG_1.jpg");
        photo(&existing, b"already filed");
        register(&conn, &existing);
        photo(&src_root.join("Maine Vacation").join("IMG_1.jpg"), b"already filed");
        photo(&src_root.join("Maine Vacation").join("IMG_2.jpg"), b"brand new");
        let before = jpgs(dir.path());

        let stats = sort_with(
            &conn,
            &src_root,
            &canon,
            SortOptions { labels: true, dry_run: true, ..Default::default() },
        );

        assert_eq!((stats.moved, stats.deleted_dups, stats.relabeled), (1, 1, 1));
        assert_eq!(jpgs(dir.path()), before, "a dry run must not touch the files");
        assert!(!canon.join(CATALOG_FILE).exists());
    }

    #[test]
    fn test_duplicates_can_be_quarantined_instead_of_deleted() {
        let dir = tempdir().unwrap();
        let (src_root, canon, quarantine) =
            (dir.path().join("src"), dir.path().join("canon"), dir.path().join("q"));
        let conn = open_test_db();
        let existing = day_dir(&canon).join("IMG_1.jpg");
        photo(&existing, b"same photo");
        register(&conn, &existing);
        let incoming = src_root.join("Pictures").join("IMG_1.jpg");
        photo(&incoming, b"same photo");

        sort_with(
            &conn,
            &src_root,
            &canon,
            SortOptions { labels: true, quarantine: Some(quarantine.clone()), ..Default::default() },
        );

        assert!(!incoming.exists());
        assert_eq!(fs::read(quarantine.join("00000_IMG_1.jpg")).unwrap(), b"same photo");
        assert!(fs::read_to_string(quarantine.join("manifest.txt")).unwrap().contains("IMG_1.jpg"));
    }

    #[test]
    fn test_photos_in_junk_folders_are_left_alone_when_asked() {
        let dir = tempdir().unwrap();
        let (src_root, canon) = (dir.path().join("src"), dir.path().join("canon"));
        let conn = open_test_db();
        photo(&src_root.join("$RECYCLE.BIN").join("deleted.jpg"), b"in the bin");
        photo(&src_root.join("keepers").join("good.jpg"), b"good");

        sort_with(
            &conn,
            &src_root,
            &canon,
            SortOptions { skip_junk: true, ..Default::default() },
        );

        assert!(src_root.join("$RECYCLE.BIN").join("deleted.jpg").exists());
        assert_eq!(jpgs(&canon).len(), 1);
    }

    #[test]
    fn test_the_folder_being_sorted_can_supply_the_label_when_its_parent_is_the_label_root() {
        let dir = tempdir().unwrap();
        let (event, canon) = (dir.path().join("backups").join("Maine Vacation"), dir.path().join("canon"));
        let conn = open_test_db();
        photo(&event.join("IMG_1.jpg"), b"one");

        // by default the folder's own name is the root and so never a label…
        let plain = tempdir().unwrap();
        let plain_event = plain.path().join("Maine Vacation");
        photo(&plain_event.join("IMG_1.jpg"), b"one");
        sort_with(&conn, &plain_event, &plain.path().join("c"), SortOptions { labels: true, ..Default::default() });
        assert!(day_dir(&plain.path().join("c")).join("IMG_1.jpg").exists());

        // …but with the parent as label root it is
        sort_with(
            &conn,
            &event,
            &canon,
            SortOptions {
                labels: true,
                label_root: event.parent().map(Path::to_path_buf),
                ..Default::default()
            },
        );
        assert!(day_dir(&canon).join("maine_vacation").join("IMG_1.jpg").exists());
    }

    #[test]
    fn test_duplicates_are_found_outside_the_destination_when_dedupe_root_is_wider() {
        let dir = tempdir().unwrap();
        let (src_root, canon) = (dir.path().join("src"), dir.path().join("canon"));
        let (pictures, elsewhere) = (canon.join("pictures"), canon.join("family").join("old"));
        let conn = open_test_db();
        let existing = elsewhere.join("IMG_1.jpg");
        photo(&existing, b"same photo");
        register(&conn, &existing);
        let incoming = src_root.join("Pictures").join("IMG_1.jpg");
        photo(&incoming, b"same photo");

        let stats = sort_with(
            &conn,
            &src_root,
            &pictures,
            SortOptions { labels: true, dedupe_root: Some(canon.clone()), ..Default::default() },
        );

        assert_eq!((stats.moved, stats.deleted_dups), (0, 1));
        assert!(existing.exists());
        assert!(!incoming.exists());
    }

    #[test]
    fn test_a_database_copy_that_has_changed_on_disk_is_not_a_duplicate() {
        let dir = tempdir().unwrap();
        let (src_root, canon) = (dir.path().join("src"), dir.path().join("canon"));
        let conn = open_test_db();
        let existing = day_dir(&canon).join("IMG_1.jpg");
        photo(&existing, b"same photo");
        register(&conn, &existing);
        // the file under canon is replaced after the scan (different size => stale record)
        fs::write(&existing, b"something else entirely").unwrap();
        let incoming = src_root.join("Pictures").join("IMG_1.jpg");
        photo(&incoming, b"same photo");

        let stats = sort_with(
            &conn,
            &src_root,
            &canon,
            SortOptions { labels: true, ..Default::default() },
        );

        assert_eq!(stats.deleted_dups, 0, "the stale record must not be believed");
        assert_eq!(fs::read(&existing).unwrap(), b"something else entirely");
        assert_eq!(stats.moved, 1);
    }
}
