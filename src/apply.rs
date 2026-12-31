//! Carries out a plan file written by `--plan`.
//!
//! The plan is advice, not authority: nothing in it is trusted. Before anything is touched,
//! every entry is re-verified against the files that are on disk right now (the database is
//! only a cache of hashes, and each file is re-hashed when its size or mtime no longer match):
//!
//! * `DELETE src/keep` — every file in `src` must be in `keep` with identical content, at the
//!   same relative path; for folders that are (almost) all photos/music/video, anywhere under
//!   `keep` is enough.
//! * `MERGE from/into` — both must be folders of independent files (no project, program or
//!   bundle). Files only `from` has are moved into `into` (a rename, on the same disk) or
//!   copied across (otherwise, or with `delete-source: no`), never overwriting anything (a
//!   clash gets a `(from <folder>)` suffix); every copy is re-hashed; `from` is removed only
//!   after all of its content is confirmed in `into`.
//! * `JUNK path` — the folder must be one the junk rules recognise by name.
//! * `SORT from/into/canon` — `from` must still be (almost) all photos/video; they are filed
//!   under `into` as `--sort-photos --labels` would.
//! * `ROOT path` — a folder that was scanned. Removed items are moved into `dedup_quarantine`
//!   inside the innermost root they are under, unless `--purge` deletes them.
//!
//! If any entry fails verification nothing is changed. Runs are idempotent: an entry whose
//! source is already gone counts as done, so an interrupted run can simply be repeated.

use std::collections::HashSet;
use std::fs;
use std::path::{Component, Path, PathBuf};

use anyhow::{bail, Context, Result};
use rusqlite::Connection;
use walkdir::WalkDir;

use crate::{classify, db, file_system, hashing, photos, plan, utils};

const SEP: char = std::path::MAIN_SEPARATOR;
/// How many offending files are named in an error message.
const MAX_REPORTED: usize = 5;

// ---------------------------------------------------------------------------
// Plan file parsing
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Entry {
    Delete {
        src: PathBuf,
        keep: PathBuf,
        line: usize,
    },
    Merge {
        from: PathBuf,
        into: PathBuf,
        delete_source: bool,
        conflicts: plan::ConflictMode,
        line: usize,
    },
    Junk {
        path: PathBuf,
        line: usize,
    },
    Sort {
        from: PathBuf,
        into: PathBuf,
        canon: PathBuf,
        line: usize,
    },
}

impl Entry {
    pub fn describe(&self) -> String {
        match self {
            Entry::Delete { src, line, .. } => format!("DELETE {} (line {line})", src.display()),
            Entry::Merge { from, line, .. } => format!("MERGE {} (line {line})", from.display()),
            Entry::Junk { path, line } => format!("JUNK {} (line {line})", path.display()),
            Entry::Sort { from, line, .. } => format!("SORT {} (line {line})", from.display()),
        }
    }
}

struct Block {
    action: String,
    line: usize,
    fields: Vec<(String, String, usize)>,
}

/// What a plan file asks for, and the folders that were scanned to make it.
#[derive(Debug, Default)]
pub struct Parsed {
    pub entries: Vec<Entry>,
    pub roots: Vec<PathBuf>,
}

/// Parse a plan file into its entries (see [`parse_plan_file`] for the rules).
#[cfg(test)]
pub fn parse_plan(text: &str) -> std::result::Result<Vec<Entry>, Vec<String>> {
    parse_plan_file(text).map(|parsed| parsed.entries)
}

/// Parse a plan file. Blocks start with an unindented keyword; indented `key: value` lines
/// belong to the block above; `#` lines and blank lines are ignored. Anything unrecognised is
/// an error rather than being skipped: a mistyped `DELTE` must not silently do nothing.
pub fn parse_plan_file(text: &str) -> std::result::Result<Parsed, Vec<String>> {
    let mut blocks: Vec<Block> = Vec::new();
    let mut errors: Vec<String> = Vec::new();

    for (i, raw) in text.lines().enumerate() {
        let number = i + 1;
        let line = raw.trim_end_matches('\r');
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if !line.starts_with(char::is_whitespace) {
            blocks.push(Block {
                action: trimmed.to_string(),
                line: number,
                fields: Vec::new(),
            });
        } else if let Some(block) = blocks.last_mut() {
            match line.trim_start().split_once(':') {
                Some((key, value)) => block.fields.push((
                    key.trim().to_string(),
                    // the writer pads values for alignment; a path never starts or ends with spaces
                    value.trim().to_string(),
                    number,
                )),
                None => errors.push(format!("line {number}: expected `key: value`")),
            }
        } else {
            errors.push(format!("line {number}: data before any block"));
        }
    }

    let mut entries = Vec::new();
    let mut roots = Vec::new();
    for block in &blocks {
        match block.action.as_str() {
            // informational blocks: nothing to do
            "FAMILY" | "REVIEW" | "UNPLACED" => {}
            "ROOT" => {
                let path = take_path(block, "path", &mut errors);
                reject_unknown(block, &["path"], &mut errors);
                roots.extend(path);
            }
            "DELETE" => {
                let src = take_path(block, "src", &mut errors);
                let keep = take_path(block, "keep", &mut errors);
                reject_unknown(block, &["src", "keep"], &mut errors);
                if let (Some(src), Some(keep)) = (src, keep) {
                    entries.push(Entry::Delete { src, keep, line: block.line });
                }
            }
            "MERGE" => {
                let from = take_path(block, "from", &mut errors);
                let into = take_path(block, "into", &mut errors);
                reject_unknown(block, &["from", "into", "delete-source", "conflicts"], &mut errors);
                let conflicts = match find_field(block, "conflicts") {
                    None => Some(plan::ConflictMode::KeepBoth),
                    Some((value, number)) => {
                        let mode = plan::ConflictMode::parse(value);
                        if mode.is_none() {
                            errors.push(format!(
                                "line {number}: conflicts must be keep-both or newest, not `{value}`"
                            ));
                        }
                        mode
                    }
                };
                let delete_source = match find_field(block, "delete-source") {
                    None => Some(true),
                    Some((value, _)) if value.eq_ignore_ascii_case("yes") => Some(true),
                    Some((value, _)) if value.eq_ignore_ascii_case("no") => Some(false),
                    Some((value, number)) => {
                        errors.push(format!(
                            "line {number}: delete-source must be yes or no, not `{value}`"
                        ));
                        None
                    }
                };
                if let (Some(from), Some(into), Some(delete_source), Some(conflicts)) =
                    (from, into, delete_source, conflicts)
                {
                    entries.push(Entry::Merge {
                        from,
                        into,
                        delete_source,
                        conflicts,
                        line: block.line,
                    });
                }
            }
            "JUNK" => {
                let path = take_path(block, "path", &mut errors);
                reject_unknown(block, &["path"], &mut errors);
                if let Some(path) = path {
                    entries.push(Entry::Junk { path, line: block.line });
                }
            }
            "SORT" => {
                let from = take_path(block, "from", &mut errors);
                let into = take_path(block, "into", &mut errors);
                let canon = take_path(block, "canon", &mut errors);
                reject_unknown(block, &["from", "into", "canon"], &mut errors);
                if let (Some(from), Some(into), Some(canon)) = (from, into, canon) {
                    entries.push(Entry::Sort { from, into, canon, line: block.line });
                }
            }
            other => errors.push(format!(
                "line {}: unknown block type `{other}` (expected ROOT, DELETE, MERGE, JUNK, SORT, FAMILY, REVIEW or UNPLACED)",
                block.line
            )),
        }
    }

    if errors.is_empty() {
        Ok(Parsed { entries, roots })
    } else {
        Err(errors)
    }
}

fn find_field<'a>(block: &'a Block, key: &str) -> Option<(&'a str, usize)> {
    block
        .fields
        .iter()
        .find(|(k, _, _)| k == key)
        .map(|(_, v, n)| (v.as_str(), *n))
}

fn take_path(block: &Block, key: &str, errors: &mut Vec<String>) -> Option<PathBuf> {
    let found: Vec<&(String, String, usize)> =
        block.fields.iter().filter(|(k, _, _)| k == key).collect();
    match found.as_slice() {
        [] => {
            errors.push(format!(
                "line {}: {} block is missing `{key}:`",
                block.line, block.action
            ));
            None
        }
        [(_, value, number)] => {
            let path = PathBuf::from(value);
            if value.is_empty() || !path.is_absolute() {
                errors.push(format!("line {number}: `{key}` must be an absolute path, not `{value}`"));
                None
            } else {
                Some(path)
            }
        }
        [_, (_, _, number), ..] => {
            errors.push(format!("line {number}: `{key}:` appears twice in one block"));
            None
        }
    }
}

fn reject_unknown(block: &Block, known: &[&str], errors: &mut Vec<String>) {
    for (key, _, number) in &block.fields {
        if !known.contains(&key.as_str()) {
            errors.push(format!(
                "line {number}: unknown key `{key}` in {} block",
                block.action
            ));
        }
    }
}

// ---------------------------------------------------------------------------
// Shape validation (no I/O)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct Options {
    /// Verify and report, but change nothing.
    pub dry_run: bool,
    /// `Some(roots)`: removed items are moved into `dedup_quarantine` inside the innermost
    /// root they are under (so on the same disk) instead of being deleted. `None` deletes.
    pub quarantine_roots: Option<Vec<PathBuf>>,
}

impl Options {
    /// Where something removed from `path` goes: `Ok(None)` when quarantine is off, an error
    /// when it is on but `path` is not under any of the plan's roots.
    pub fn quarantine_for(&self, path: &Path) -> Result<Option<PathBuf>> {
        let Some(roots) = &self.quarantine_roots else {
            return Ok(None);
        };
        roots
            .iter()
            .filter(|root| path.starts_with(root))
            .max_by_key(|root| depth(root))
            .map(|root| Some(root.join(file_system::QUARANTINE_DIR)))
            .with_context(|| format!("{} is not inside any ROOT listed in the plan", path.display()))
    }
}

fn check_quarantine(options: &Options, path: &Path, label: &str, errors: &mut Vec<String>) {
    match options.quarantine_for(path) {
        Err(e) => errors.push(format!("{label}: {e}")),
        Ok(Some(q)) if overlaps(path, &q) => {
            errors.push(format!("{label}: it overlaps the quarantine folder {}", q.display()));
        }
        Ok(_) => {}
    }
}

fn overlaps(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

fn depth(path: &Path) -> usize {
    path.components()
        .filter(|c| matches!(c, Component::Normal(_)))
        .count()
}

/// Check the plan as a whole, without touching the disk: sane paths, and no entry removes
/// something another entry relies on.
pub fn validate_shape(entries: &[Entry], options: &Options) -> Vec<String> {
    let mut errors = Vec::new();
    let mut removed: Vec<(&Path, String, bool)> = Vec::new(); // (path, label, is_junk)
    let mut kept: Vec<(&Path, String)> = Vec::new();
    let mut sorted: Vec<(&Path, String)> = Vec::new();

    for entry in entries {
        let label = entry.describe();
        match entry {
            Entry::Sort { from, into, canon, .. } => {
                if !into.starts_with(canon) || into == canon {
                    errors.push(format!("{label}: into must be a folder inside canon"));
                }
                if overlaps(from, canon) || overlaps(from, into) {
                    errors.push(format!("{label}: from may not overlap canon"));
                }
                sorted.push((from, label.clone()));
                kept.push((into, label));
            }
            Entry::Delete { src, keep, .. } => {
                removed.push((src, label.clone(), false));
                kept.push((keep, label));
            }
            Entry::Merge { from, into, delete_source, .. } => {
                if overlaps(from, into) {
                    errors.push(format!("{label}: from and into overlap"));
                }
                if *delete_source {
                    removed.push((from, label.clone(), false));
                }
                kept.push((into, label));
            }
            Entry::Junk { path, .. } => removed.push((path, label, true)),
        }
    }

    for (path, label, _) in removed.iter().map(|(p, l, j)| (*p, l, *j)).chain(
        kept.iter().map(|(p, l)| (*p, l, false)),
    ) {
        if path.components().any(|c| matches!(c, Component::ParentDir)) {
            errors.push(format!("{label}: `..` is not allowed in paths"));
        }
        if depth(path) < 2 {
            errors.push(format!("{label}: {} is too close to the root", path.display()));
        }
    }

    for (i, (a, a_label, _)) in removed.iter().enumerate() {
        for (b, b_label, _) in &removed[i + 1..] {
            if overlaps(a, b) {
                errors.push(format!("{a_label} and {b_label} remove overlapping folders"));
            }
        }
    }
    for (path, label, is_junk) in &removed {
        for (sort_from, sort_label) in &sorted {
            // junk inside a sorted folder is left alone by the sort; junk above it would take it along
            let conflict = if *is_junk { sort_from.starts_with(path) } else { overlaps(path, sort_from) };
            if conflict {
                errors.push(format!("{label} removes a folder that {sort_label} sorts"));
            }
        }
        for (keeper, keeper_label) in &kept {
            // junk inside a keeper may go; anything else overlapping a keeper may not
            let conflict = if *is_junk {
                keeper.starts_with(path)
            } else {
                overlaps(path, keeper)
            };
            if conflict && label != keeper_label {
                errors.push(format!("{label} removes a folder that {keeper_label} depends on"));
            } else if conflict && !*is_junk {
                errors.push(format!("{label} removes its own keeper"));
            }
        }
        check_quarantine(options, path, label, &mut errors);
    }
    for (i, (a, a_label)) in sorted.iter().enumerate() {
        for (b, b_label) in &sorted[i + 1..] {
            if overlaps(a, b) {
                errors.push(format!("{a_label} and {b_label} sort overlapping folders"));
            }
        }
        for (keeper, keeper_label) in &kept {
            if a_label != keeper_label && overlaps(a, keeper) {
                errors.push(format!("{a_label} sorts a folder that {keeper_label} depends on"));
            }
        }
        check_quarantine(options, a, a_label, &mut errors);
    }
    for entry in entries {
        if let Entry::Sort { from, into, canon, .. } = entry {
            for path in [from, into, canon] {
                if path.components().any(|c| matches!(c, Component::ParentDir)) {
                    errors.push(format!("{}: `..` is not allowed in paths", entry.describe()));
                }
            }
            if depth(from) < 2 || depth(canon) < 2 {
                errors.push(format!("{}: a path is too close to the root", entry.describe()));
            }
        }
    }
    errors
}

// ---------------------------------------------------------------------------
// Verification against the files on disk
// ---------------------------------------------------------------------------

struct FileInfo {
    path: PathBuf,
    rel: String,
    size: u64,
    mtime: i64,
}

fn file_info(path: &Path, rel: String) -> Result<FileInfo> {
    let meta = fs::metadata(path).with_context(|| format!("reading {}", path.display()))?;
    Ok(FileInfo {
        path: path.to_path_buf(),
        rel,
        size: meta.len(),
        mtime: utils::mtime(path)?,
    })
}

/// The files that count when comparing folders: regular files, minus housekeeping files and
/// anything inside a junk folder (the planner leaves both out of its comparisons too).
fn list_files(dir: &Path) -> Result<Vec<FileInfo>> {
    let dir_str = utils::path_to_str(dir)?.trim_end_matches(SEP).to_string();
    let mut files = Vec::new();
    let walker = WalkDir::new(dir).follow_links(false).into_iter().filter_entry(|e| {
        !(e.depth() > 0 && e.file_type().is_dir() && e.file_name() == file_system::QUARANTINE_DIR)
    });
    for entry in walker {
        let entry = entry.with_context(|| format!("walking {}", dir.display()))?;
        if !entry.file_type().is_file() {
            continue;
        }
        let path = entry.path();
        let path_str = utils::path_to_str(path)?;
        if classify::is_neutral(path_str) || plan::junk_folder(path_str, &dir_str).is_some() {
            continue;
        }
        files.push(file_info(path, path_str[dir_str.len() + SEP.len_utf8()..].to_string())?);
    }
    Ok(files)
}

/// A file's hash: the database's if its size and mtime still match, otherwise re-computed
/// from the file (and the database refreshed).
fn verified_hash(conn: &Connection, file: &FileInfo) -> Result<String> {
    hashing::verified_hash_of(conn, &file.path, file.size, file.mtime)
        .with_context(|| format!("hashing {}", file.path.display()))
}

fn hashes_of(conn: &Connection, files: &[FileInfo]) -> Result<HashSet<String>> {
    files.iter().map(|f| verified_hash(conn, f)).collect()
}

/// The hashes of every file in some folders, remembered during one verification pass:
/// many entries share a keeper, and hashing it once is enough. A fresh cache is used
/// whenever an entry is about to be carried out, so it never sees stale content.
#[derive(Default)]
pub struct Cache(std::collections::HashMap<PathBuf, HashSet<String>>);

impl Cache {
    fn hashes_under(&mut self, conn: &Connection, dir: &Path) -> Result<&HashSet<String>> {
        if !self.0.contains_key(dir) {
            let set = hashes_of(conn, &list_files(dir)?)?;
            self.0.insert(dir.to_path_buf(), set);
        }
        Ok(&self.0[dir])
    }
}

/// A regular file (not a symlink) that really lives inside `root` once symlinks in the path
/// are resolved. A symlink in a keeper pointing back at the folder being removed would
/// otherwise pass for a surviving copy.
fn regular_file_inside(path: &Path, root: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|m| m.is_file())
        && path.canonicalize().is_ok_and(|real| real.starts_with(root))
}

/// What running an entry would do, established from the disk as it is now.
#[derive(Debug)]
pub enum Checked {
    /// Its source is already gone.
    AlreadyDone,
    Delete {
        files: usize,
        bytes: u64,
    },
    Merge {
        copies: Vec<Copy>,
        files: usize,
        bytes: u64,
        already_present: usize,
        delete_source: bool,
        /// With `conflicts: newest`: files at an already-used path, and which side wins.
        conflicts: Vec<Conflict>,
    },
    /// The destination does not exist yet: the whole folder is renamed into place.
    Move {
        files: usize,
        bytes: u64,
    },
    Junk {
        files: usize,
        bytes: u64,
    },
    /// Photos and videos that will be filed into dated folders.
    Sort {
        files: usize,
        bytes: u64,
    },
}

#[derive(Debug)]
pub struct Copy {
    pub src: PathBuf,
    pub dest: PathBuf,
    pub hash: String,
    pub size: u64,
    /// `dest` holds an older file that must be set aside first.
    pub replace: bool,
}

/// Two different files at the same path, one in the source and one in the destination.
#[derive(Debug)]
pub struct Conflict {
    pub rel: String,
    pub from_size: u64,
    pub from_mtime: i64,
    pub into_size: u64,
    pub into_mtime: i64,
    pub from_wins: bool,
}

pub fn check_entry(conn: &Connection, entry: &Entry, cache: &mut Cache) -> Result<Checked> {
    match entry {
        Entry::Delete { src, keep, .. } => check_delete(conn, src, keep, cache),
        Entry::Merge { from, into, delete_source, conflicts, .. } => {
            check_merge(conn, from, into, *delete_source, *conflicts, cache)
        }
        Entry::Junk { path, .. } => check_junk(path),
        Entry::Sort { from, into, canon, .. } => check_sort(from, into, canon),
    }
}

/// Files `--sort-photos` would take from `from`, and what else is in there. A folder that is
/// not (almost) all photos and videos is refused: sorting would scatter whatever it was.
fn check_sort(from: &Path, into: &Path, canon: &Path) -> Result<Checked> {
    if !from.exists() {
        return Ok(Checked::AlreadyDone);
    }
    if !from.is_dir() || fs::symlink_metadata(from)?.file_type().is_symlink() {
        bail!("{} is not a plain folder", from.display());
    }
    if !canon.is_dir() {
        bail!("canon {} is not a folder", canon.display());
    }
    if overlaps(from, canon) || overlaps(from, into) {
        bail!("{} overlaps canon", from.display());
    }
    let root = utils::path_to_str(from)?.trim_end_matches(SEP).to_string();
    let (mut photos, mut others, mut bytes) = (0usize, 0usize, 0u64);
    for entry in WalkDir::new(from).follow_links(false).into_iter().flatten() {
        if !entry.file_type().is_file() {
            continue;
        }
        let Ok(path) = utils::path_to_str(entry.path()) else {
            others += 1;
            continue;
        };
        if plan::junk_folder(path, &root).is_some() || classify::is_neutral(path) {
            continue;
        }
        if classify::is_photo_or_video(path) {
            photos += 1;
            bytes += entry.metadata().map(|m| m.len()).unwrap_or(0);
        } else {
            others += 1;
        }
    }
    if photos == 0 {
        return Ok(Checked::AlreadyDone);
    }
    if (photos as f64) < plan::SORT_PHOTO_FRACTION * (photos + others) as f64 {
        bail!(
            "{} is not (almost) all photos and videos ({others} other files among {photos}); refusing to sort it",
            from.display()
        );
    }
    Ok(Checked::Sort { files: photos, bytes })
}

fn check_delete(
    conn: &Connection,
    src: &Path,
    keep: &Path,
    cache: &mut Cache,
) -> Result<Checked> {
    if !src.exists() {
        return Ok(Checked::AlreadyDone);
    }
    if !src.is_dir() {
        bail!("{} is not a folder", src.display());
    }
    if !keep.is_dir() {
        bail!("keep folder {} does not exist", keep.display());
    }
    let (real_src, real_keep) = (src.canonicalize()?, keep.canonicalize()?);
    if overlaps(&real_src, &real_keep) {
        bail!(
            "{} and {} are the same folder, or one is inside the other, once symlinks are resolved",
            src.display(),
            keep.display()
        );
    }

    let files = list_files(src)?;
    let anywhere_is_enough = classify::is_mostly_media(files.iter().map(|f| f.rel.as_str()));
    let (mut missing, mut missing_count) = (Vec::new(), 0usize);

    for file in &files {
        let hash = verified_hash(conn, file)?;
        let same_place = keep.join(&file.rel);
        let mut preserved = regular_file_inside(&same_place, &real_keep)
            && verified_hash(conn, &file_info(&same_place, file.rel.clone())?)? == hash;
        if !preserved && anywhere_is_enough {
            preserved = cache.hashes_under(conn, keep)?.contains(&hash);
        }
        if !preserved {
            missing_count += 1;
            if missing.len() < MAX_REPORTED {
                missing.push(file.rel.clone());
            }
        }
    }
    if missing_count > 0 {
        bail!(
            "{missing_count} file(s) are not preserved in {} (for example: {})",
            keep.display(),
            missing.join(", ")
        );
    }
    Ok(Checked::Delete {
        files: files.len(),
        bytes: files.iter().map(|f| f.size).sum(),
    })
}

fn check_merge(
    conn: &Connection,
    from: &Path,
    into: &Path,
    delete_source: bool,
    conflict_mode: plan::ConflictMode,
    cache: &mut Cache,
) -> Result<Checked> {
    if !from.exists() {
        return Ok(Checked::AlreadyDone);
    }
    if !from.is_dir() {
        bail!("{} is not a folder", from.display());
    }
    if fs::symlink_metadata(into).is_err() {
        return check_move(from, into, delete_source);
    }
    if !into.is_dir() {
        bail!("destination {} is not a folder", into.display());
    }
    let (real_from, real_into) = (from.canonicalize()?, into.canonicalize()?);
    if overlaps(&real_from, &real_into) {
        bail!(
            "{} and {} are the same folder, or one is inside the other, once symlinks are resolved",
            from.display(),
            into.display()
        );
    }
    let from_files = list_files(from)?;
    let into_files = list_files(into)?;
    for (dir, files) in [(from, &from_files), (into, &into_files)] {
        let dir_in_bundle = utils::path_to_str(dir).is_ok_and(classify::in_bundle);
        if dir_in_bundle || !classify::is_bag(files.iter().map(|f| f.rel.as_str())) {
            bail!(
                "{} holds source code, a program, a bundle or a project, not just independent files; merging is limited to folders of independent files",
                dir.display()
            );
        }
    }

    let into_hashes = cache.hashes_under(conn, into)?.clone();
    let occupied = |path: &Path| fs::symlink_metadata(path).is_ok();
    let mut plain: Vec<&FileInfo> = Vec::new();
    let mut clashing: Vec<&FileInfo> = Vec::new();
    let mut already_present = 0usize;
    for file in &from_files {
        let hash = verified_hash(conn, file)?;
        let target = into.join(&file.rel);
        let identical = regular_file_inside(&target, &real_into)
            && verified_hash(conn, &file_info(&target, file.rel.clone())?)? == hash;
        if identical || into_hashes.contains(&hash) {
            already_present += 1;
        } else if occupied(&target) {
            clashing.push(file);
        } else {
            plain.push(file);
        }
    }

    let from_name = from
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("source");
    let mut taken: HashSet<String> = plain.iter().map(|f| f.rel.clone()).collect();
    let mut copies: Vec<Copy> = Vec::new();
    for file in &plain {
        copies.push(Copy {
            src: file.path.clone(),
            dest: into.join(&file.rel),
            hash: verified_hash(conn, file)?,
            size: file.size,
            replace: false,
        });
    }
    let mut conflicts: Vec<Conflict> = Vec::new();
    for file in &clashing {
        let target = into.join(&file.rel);
        // `newest` settles it by modification time, when the other is an ordinary file
        if conflict_mode == plan::ConflictMode::Newest && regular_file_inside(&target, &real_into) {
            let existing = file_info(&target, file.rel.clone())?;
            let from_wins = file.mtime > existing.mtime;
            conflicts.push(Conflict {
                rel: file.rel.clone(),
                from_size: file.size,
                from_mtime: file.mtime,
                into_size: existing.size,
                into_mtime: existing.mtime,
                from_wins,
            });
            if from_wins {
                copies.push(Copy {
                    src: file.path.clone(),
                    dest: target,
                    hash: verified_hash(conn, file)?,
                    size: file.size,
                    replace: true,
                });
            }
            continue;
        }
        let dest_rel = plan::suffixed_rel(&file.rel, from_name, &mut taken, |candidate| {
            fs::symlink_metadata(into.join(candidate)).is_ok()
        });
        copies.push(Copy {
            src: file.path.clone(),
            dest: into.join(dest_rel),
            hash: verified_hash(conn, file)?,
            size: file.size,
            replace: false,
        });
    }
    copies.sort_by(|a, b| a.dest.cmp(&b.dest));
    conflicts.sort_by(|a, b| a.rel.cmp(&b.rel));

    Ok(Checked::Merge {
        copies,
        files: from_files.len(),
        bytes: from_files.iter().map(|f| f.size).sum(),
        already_present,
        delete_source,
        conflicts,
    })
}

/// The destination does not exist: moving the folder there loses nothing and mixes nothing,
/// so it is renamed whole (instantly, on one disk) and no file-by-file checks are needed.
fn check_move(from: &Path, into: &Path, delete_source: bool) -> Result<Checked> {
    if !delete_source {
        bail!(
            "destination {} does not exist; use delete-source: yes to move the folder there",
            into.display()
        );
    }
    if overlaps(from, into) {
        bail!("{} and {} overlap", from.display(), into.display());
    }
    let parent_ok = into.parent().is_some_and(|p| {
        // an ancestor that exists and is a folder, so the destination can be made
        p.ancestors().find(|a| a.exists()).is_some_and(|a| a.is_dir())
    });
    if !parent_ok {
        bail!("cannot create the destination {}", into.display());
    }
    let (mut files, mut bytes) = (0usize, 0u64);
    for entry in WalkDir::new(from).follow_links(false).into_iter().flatten() {
        if entry.file_type().is_file() {
            files += 1;
            bytes += entry.metadata().map(|m| m.len()).unwrap_or(0);
        }
    }
    Ok(Checked::Move { files, bytes })
}

fn check_junk(path: &Path) -> Result<Checked> {
    if !path.exists() {
        return Ok(Checked::AlreadyDone);
    }
    if !path.is_dir() {
        bail!("{} is not a folder", path.display());
    }
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    let parent_name = path
        .parent()
        .and_then(|p| p.file_name())
        .and_then(|n| n.to_str());
    if classify::junk_kind(name, parent_name).is_none() {
        bail!(
            "{} is not a folder the junk rules recognise; refusing to delete it as junk",
            path.display()
        );
    }
    let (mut files, mut bytes) = (0usize, 0u64);
    for entry in WalkDir::new(path).follow_links(false).into_iter().flatten() {
        if entry.file_type().is_file() {
            files += 1;
            bytes += entry.metadata().map(|m| m.len()).unwrap_or(0);
        }
    }
    Ok(Checked::Junk { files, bytes })
}

/// Verify the whole plan against the disk. Returns one result per entry, or every problem
/// found; nothing is changed either way.
pub fn check_all(
    conn: &Connection,
    entries: &[Entry],
    options: &Options,
) -> std::result::Result<Vec<Checked>, Vec<String>> {
    let mut problems = validate_shape(entries, options);
    if !problems.is_empty() {
        return Err(problems);
    }
    let mut checked = Vec::new();
    let mut cache = Cache::default();
    for entry in entries {
        match check_entry(conn, entry, &mut cache) {
            Ok(result) => checked.push(result),
            Err(error) => problems.push(format!("{}: {error:#}", entry.describe())),
        }
    }
    if problems.is_empty() {
        Ok(checked)
    } else {
        Err(problems)
    }
}

/// Make sure every quarantine folder the plan will need exists and can be written, so a
/// read-only disk is found before anything is moved. With `dry_run` nothing is created; the
/// root must merely exist.
pub fn prepare_quarantine(entries: &[Entry], options: &Options) -> Result<()> {
    let mut needed: Vec<PathBuf> = Vec::new();
    for entry in entries {
        let source = match entry {
            Entry::Delete { src, .. } => src,
            Entry::Merge { from, delete_source: true, .. } | Entry::Sort { from, .. } => from,
            Entry::Junk { path, .. } => path,
            Entry::Merge { .. } => continue,
        };
        if !source.exists() {
            continue;
        }
        if let Some(dir) = options.quarantine_for(source)? {
            if !needed.contains(&dir) {
                needed.push(dir);
            }
        }
        // a `newest` merge may set aside files already in the destination
        if let Entry::Merge { into, conflicts: plan::ConflictMode::Newest, .. } = entry {
            if into.exists() {
                if let Some(dir) = options.quarantine_for(into)? {
                    if !needed.contains(&dir) {
                        needed.push(dir);
                    }
                }
            }
        }
    }
    for dir in needed {
        if options.dry_run {
            let root = dir.parent().unwrap_or(&dir);
            if !root.is_dir() {
                bail!("{} does not exist, so nothing can be quarantined there", root.display());
            }
            continue;
        }
        fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
        let probe = dir.join(".write-test");
        fs::write(&probe, b"").with_context(|| format!("{} is not writable", dir.display()))?;
        fs::remove_file(&probe)?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Doing it
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Outcome {
    pub already_done: bool,
    pub removed_files: usize,
    pub removed_bytes: u64,
    pub copied_files: usize,
    pub copied_bytes: u64,
    /// Photos filed into dated folders (SORT).
    pub moved_files: usize,
    pub moved_bytes: u64,
}

/// Re-verify one entry and carry it out (or, with `dry_run`, only report what it would do).
pub fn run_entry(
    conn: &Connection,
    entry: &Entry,
    options: &Options,
    on_event: &mut impl FnMut(&str),
) -> Result<Outcome> {
    // a fresh cache: what is on disk right now, not what an earlier pass saw
    let checked = check_entry(conn, entry, &mut Cache::default())?;
    let mut outcome = Outcome::default();
    match (entry, checked) {
        (_, Checked::AlreadyDone) => outcome.already_done = true,
        (Entry::Delete { src, .. }, Checked::Delete { files, bytes }) => {
            outcome.removed_files = files;
            outcome.removed_bytes = bytes;
            if !options.dry_run {
                remove_tree(conn, src, options, on_event)?;
            }
        }
        (Entry::Junk { path, .. }, Checked::Junk { files, bytes }) => {
            outcome.removed_files = files;
            outcome.removed_bytes = bytes;
            if !options.dry_run {
                remove_tree(conn, path, options, on_event)?;
            }
        }
        (
            Entry::Merge { from, into, .. },
            Checked::Merge { copies, files, bytes, delete_source, conflicts, .. },
        ) => {
            outcome.copied_files = copies.len();
            outcome.copied_bytes = copies.iter().map(|c| c.size).sum();
            if delete_source {
                outcome.removed_files = files;
                outcome.removed_bytes = bytes;
            }
            if options.dry_run {
                for c in &conflicts {
                    on_event(&format!(
                        "Conflict {}: source {} bytes, {}; destination {} bytes, {} -> {} wins",
                        c.rel,
                        c.from_size,
                        format_mtime(c.from_mtime),
                        c.into_size,
                        format_mtime(c.into_mtime),
                        if c.from_wins { "the source" } else { "the destination" },
                    ));
                }
            } else {
                let mut moved = 0usize;
                for copy in &copies {
                    if copy.replace {
                        set_aside(conn, &copy.dest, options, on_event)?;
                    }
                    // `from` is going away, so what only it has can be moved: on one disk that
                    // is a rename, which keeps every date and needs no extra space. Across
                    // disks, or if `from` is to stay, it is copied.
                    if delete_source && move_into_place(conn, copy)? {
                        moved += 1;
                        on_event(&format!("Moved {} -> {}", copy.src.display(), copy.dest.display()));
                    } else {
                        copy_verified(conn, copy)?;
                        on_event(&format!("Copied {} -> {}", copy.src.display(), copy.dest.display()));
                    }
                }
                outcome.moved_files += moved;
                outcome.copied_files = copies.len() - moved;
                if delete_source {
                    // a source file that lost a conflict is meant to go with the folder
                    let lost: HashSet<&str> =
                        conflicts.iter().filter(|c| !c.from_wins).map(|c| c.rel.as_str()).collect();
                    confirm_covered(conn, from, into, &lost)?;
                    remove_tree(conn, from, options, on_event)?;
                }
            }
        }
        (Entry::Merge { from, into, .. }, Checked::Move { files, bytes }) => {
            outcome.moved_files += files;
            outcome.moved_bytes = bytes;
            if !options.dry_run {
                move_whole_folder(conn, from, into, on_event)?;
            }
        }
        (Entry::Sort { from, into, canon, .. }, Checked::Sort { files, bytes }) => {
            let stats = sort_entry(conn, from, into, canon, options, on_event)?;
            outcome.moved_files = stats.moved;
            outcome.moved_bytes = if files == 0 { 0 } else { bytes / files as u64 * stats.moved as u64 };
            outcome.removed_files = stats.deleted_dups + stats.junk_removed;
        }
        _ => bail!("internal error: entry and check do not match"),
    }
    Ok(outcome)
}

/// File the photos in `from` under `into` with their folder names kept as labels, removing
/// those that already exist under canon, then tidy what is left behind.
fn sort_entry(
    conn: &Connection,
    from: &Path,
    into: &Path,
    canon: &Path,
    options: &Options,
    on_event: &mut impl FnMut(&str),
) -> Result<photos::SortStats> {
    let quarantine = options.quarantine_for(from)?;
    let sort_options = photos::SortOptions {
        labels: true,
        dry_run: options.dry_run,
        quarantine: quarantine.clone(),
        skip_junk: true,
        label_root: from.parent().map(Path::to_path_buf),
        dedupe_root: Some(canon.to_path_buf()),
    };
    let stats = photos::sort_root_opts(conn, from, into, &sort_options, &mut |_| {})?;
    let action = match (options.dry_run, quarantine.is_some()) {
        (true, true) => "would be quarantined",
        (true, false) => "would be removed",
        (false, true) => "quarantined",
        (false, false) => "removed",
    };
    on_event(&format!(
        "Sorted {} photos into {} ({} duplicates of photos already under canon and {} thumbnail/settings leftovers, {action})",
        stats.moved,
        into.display(),
        stats.deleted_dups,
        stats.junk_removed,
    ));
    if options.dry_run {
        return Ok(stats);
    }

    // Housekeeping files go; anything else stays where it was, and is reported.
    let mut left = 0usize;
    for entry in WalkDir::new(from).follow_links(false).into_iter().flatten() {
        if !entry.file_type().is_file() {
            continue;
        }
        match utils::path_to_str(entry.path()) {
            Ok(path) if classify::is_neutral(path) => {
                file_system::delete_file(entry.path())?;
                db::remove_file(conn, entry.path())?;
            }
            _ => left += 1,
        }
    }
    file_system::delete_empty_subdirs(from)?;
    if fs::remove_dir(from).is_ok() {
        on_event(&format!("Removed the now-empty {}", from.display()));
    } else if left > 0 {
        on_event(&format!("{left} other files remain in {} (not photos or videos, or in junk folders)", from.display()));
    }
    Ok(stats)
}

/// Rename `copy.src` to `copy.dest` (never replacing anything), so the file keeps its dates.
/// `Ok(false)` means it could not be renamed (typically because the two are on different
/// disks) and nothing was changed; the caller then copies instead.
fn move_into_place(conn: &Connection, copy: &Copy) -> Result<bool> {
    if fs::symlink_metadata(&copy.dest).is_ok() {
        bail!("{} already exists; not replacing it", copy.dest.display());
    }
    if fs::metadata(&copy.src).map(|m| m.len()).ok() != Some(copy.size) {
        bail!("{} changed since it was verified", copy.src.display());
    }
    if let Some(parent) = copy.dest.parent() {
        file_system::create_dir_all_unlocking(parent)
            .with_context(|| format!("creating {}", parent.display()))?;
    }
    if file_system::rename_unlocking(&copy.src, &copy.dest).is_err() {
        return Ok(false);
    }
    db::move_file(conn, &copy.src, &copy.dest)?;
    Ok(true)
}

/// Copy without overwriting, re-hash the copy, and record it in the database.
fn copy_verified(conn: &Connection, copy: &Copy) -> Result<()> {
    file_system::copy_new_file(&copy.src, &copy.dest)?;
    let actual = hashing::compute_file_hash(&copy.dest)
        .with_context(|| format!("hashing the copy {}", copy.dest.display()))?;
    if actual != copy.hash {
        bail!(
            "the copy {} does not match its source {}; nothing has been removed",
            copy.dest.display(),
            copy.src.display()
        );
    }
    db::upsert_file(
        conn,
        &copy.dest,
        &actual,
        copy.size as i64,
        utils::mtime(&copy.dest)?,
    )?;
    Ok(())
}

/// After a merge: every file in `from` must now be in `into`, or `from` stays. Files whose
/// relative path is in `lost` are the older side of a `newest` conflict and go with `from`.
fn confirm_covered(conn: &Connection, from: &Path, into: &Path, lost: &HashSet<&str>) -> Result<()> {
    let into_hashes = hashes_of(conn, &list_files(into)?)?;
    for file in list_files(from)? {
        if lost.contains(file.rel.as_str()) {
            continue;
        }
        if !into_hashes.contains(&verified_hash(conn, &file)?) {
            bail!(
                "refusing to remove {}: {} is not in {}",
                from.display(),
                file.rel,
                into.display()
            );
        }
    }
    Ok(())
}

/// Move a file out of the way (into the quarantine of the root it is under, or delete it
/// with `--purge`) and forget its database record.
fn set_aside(
    conn: &Connection,
    path: &Path,
    options: &Options,
    on_event: &mut impl FnMut(&str),
) -> Result<()> {
    match options.quarantine_for(path)? {
        Some(dir) => {
            let dest = file_system::quarantine(path, &dir)?;
            on_event(&format!("Quarantined {} -> {}", path.display(), dest.display()));
        }
        None => {
            file_system::delete_file(path)?;
            on_event(&format!("Removed {}", path.display()));
        }
    }
    db::remove_file(conn, path)
}

/// Rename a folder to a destination that does not exist. If that cannot be done (typically a
/// different disk), move its files one by one, each copy checked before the original goes.
fn move_whole_folder(
    conn: &Connection,
    from: &Path,
    into: &Path,
    on_event: &mut impl FnMut(&str),
) -> Result<()> {
    if let Some(parent) = into.parent() {
        file_system::create_dir_all_unlocking(parent)
            .with_context(|| format!("creating {}", parent.display()))?;
    }
    if file_system::rename_unlocking(from, into).is_ok() {
        db::move_subtree(conn, from, into)?;
        on_event(&format!("Moved {} -> {}", from.display(), into.display()));
        return Ok(());
    }
    file_system::create_dir_all_unlocking(into)
        .with_context(|| format!("creating {}", into.display()))?;
    for entry in WalkDir::new(from).follow_links(false).into_iter().flatten() {
        let rel = entry.path().strip_prefix(from)?;
        let dest = into.join(rel);
        if entry.file_type().is_dir() {
            file_system::create_dir_all_unlocking(&dest)?;
        } else if entry.file_type().is_file() {
            file_system::move_file(entry.path(), &dest)?;
            db::move_file(conn, entry.path(), &dest)?;
        }
    }
    file_system::delete_empty_subdirs(from)?;
    if fs::remove_dir(from).is_err() {
        on_event(&format!("Some items remain in {} (not regular files)", from.display()));
    }
    on_event(&format!("Moved {} -> {} file by file", from.display(), into.display()));
    Ok(())
}

fn format_mtime(mtime: i64) -> String {
    let secs = u64::try_from(mtime).unwrap_or(0);
    let days = secs / 86_400;
    // civil date from days since 1970-01-01
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + if month <= 2 { 1 } else { 0 };
    format!("{year:04}-{month:02}-{day:02}")
}

fn remove_tree(
    conn: &Connection,
    path: &Path,
    options: &Options,
    on_event: &mut impl FnMut(&str),
) -> Result<()> {
    match options.quarantine_for(path)? {
        Some(dir) => {
            let dest = file_system::quarantine(path, &dir)?;
            on_event(&format!("Quarantined {} -> {}", path.display(), dest.display()));
        }
        None => {
            file_system::delete_dir_all(path)?;
            on_event(&format!("Removed {}", path.display()));
        }
    }
    db::remove_subtree(conn, path)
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
    use tempfile::tempdir;

    fn open_db() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        db::setup_schema(&conn).unwrap();
        conn
    }

    fn write(root: &Path, rel: &str, content: &str) -> PathBuf {
        let path = root.join(rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, content).unwrap();
        path
    }

    fn delete(src: &Path, keep: &Path) -> Entry {
        Entry::Delete { src: src.to_path_buf(), keep: keep.to_path_buf(), line: 1 }
    }

    fn merge(from: &Path, into: &Path, delete_source: bool) -> Entry {
        Entry::Merge {
            from: from.to_path_buf(),
            into: into.to_path_buf(),
            delete_source,
            conflicts: plan::ConflictMode::KeepBoth,
            line: 1,
        }
    }

    fn check(conn: &Connection, entry: &Entry) -> Result<Checked> {
        check_entry(conn, entry, &mut Cache::default())
    }

    fn apply_all(conn: &Connection, entries: &[Entry], options: &Options) -> Result<Vec<Outcome>> {
        entries
            .iter()
            .map(|e| run_entry(conn, e, options, &mut |_| ()))
            .collect()
    }

    // -- parsing ---------------------------------------------------------------

    /// A path that is absolute on this platform (Windows needs a drive letter).
    fn abs(path: &str) -> String {
        if cfg!(windows) {
            format!("C:{path}")
        } else {
            path.to_string()
        }
    }

    #[test]
    fn parses_every_block_type_and_ignores_comments_family_and_review() {
        let text = format!(
            "\
# a comment
DELETE
  src:  {}
  keep: {}
  # evidence

MERGE
  from: {}
  into: {}
  delete-source: no

JUNK
  path: {}

FAMILY
  dir: {}
  dir: {}

REVIEW
  file: {}
",
            abs("/a/one"),
            abs("/b/one"),
            abs("/a/two"),
            abs("/b/two"),
            abs("/a/x.app"),
            abs("/a/proj01"),
            abs("/a/proj02"),
            abs("/a/big.vhd"),
        );
        let entries = parse_plan(&text).unwrap();
        assert_eq!(
            entries,
            vec![
                Entry::Delete { src: abs("/a/one").into(), keep: abs("/b/one").into(), line: 2 },
                Entry::Merge { from: abs("/a/two").into(), into: abs("/b/two").into(), delete_source: false, conflicts: plan::ConflictMode::KeepBoth, line: 7 },
                Entry::Junk { path: abs("/a/x.app").into(), line: 12 },
            ]
        );
    }

    #[test]
    fn paths_keep_spaces_and_colons() {
        let (src, keep) = (abs("/My Photos/Megan's: party"), abs("/b/k"));
        let entries = parse_plan(&format!("DELETE\n  src:  {src}\n  keep: {keep}\n")).unwrap();
        assert_eq!(
            entries,
            vec![Entry::Delete { src: src.into(), keep: keep.into(), line: 1 }]
        );
    }

    #[test]
    fn mistakes_are_errors_not_silently_skipped() {
        for (text, expect) in [
            ("DELTE\n  src: /a\n", "unknown block type"),
            ("DELETE\n  src: /a\n", "missing `keep:`"),
            ("DELETE\n  src: a/relative\n  keep: /b\n", "absolute path"),
            ("DELETE\n  src: /a\n  keep: /b\n  extra: 1\n", "unknown key"),
            ("MERGE\n  from: /a\n  into: /b\n  delete-source: maybe\n", "yes or no"),
            ("  src: /a\n", "data before any block"),
            ("JUNK\n  path: /a\n  path: /b\n", "appears twice"),
        ] {
            let errors = parse_plan(text).unwrap_err();
            assert!(errors.iter().any(|e| e.contains(expect)), "{text:?} -> {errors:?}");
        }
    }

    // -- shape -----------------------------------------------------------------

    #[test]
    fn a_plan_may_not_remove_a_folder_another_entry_keeps() {
        let entries = vec![
            delete(Path::new("/x/a"), Path::new("/x/b")),
            delete(Path::new("/x/b"), Path::new("/x/c")),
        ];
        let errors = validate_shape(&entries, &Options::default());
        assert!(errors.iter().any(|e| e.contains("depends on")), "{errors:?}");
    }

    #[test]
    fn overlapping_removals_and_shallow_paths_are_rejected() {
        let entries = vec![
            delete(Path::new("/x/a"), Path::new("/y/k")),
            Entry::Junk { path: "/x/a/b.app".into(), line: 2 },
            Entry::Junk { path: "/x".into(), line: 3 },
        ];
        let errors = validate_shape(&entries, &Options::default());
        assert!(errors.iter().any(|e| e.contains("overlapping")), "{errors:?}");
        assert!(errors.iter().any(|e| e.contains("too close to the root")), "{errors:?}");
    }

    #[test]
    fn junk_inside_a_keeper_is_allowed() {
        let entries = vec![
            delete(Path::new("/x/a"), Path::new("/y/keep")),
            Entry::Junk { path: "/y/keep/.Trashes".into(), line: 2 },
        ];
        assert!(validate_shape(&entries, &Options::default()).is_empty());
    }

    // -- delete ----------------------------------------------------------------

    #[test]
    fn delete_removes_an_exact_copy_and_leaves_the_keeper() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        for root in ["a", "b"] {
            write(dir.path(), &format!("{root}/x/one.txt"), "one");
            write(dir.path(), &format!("{root}/x/sub/two.txt"), "two");
        }
        let (src, keep) = (dir.path().join("a/x"), dir.path().join("b/x"));

        let outcomes = apply_all(&conn, &[delete(&src, &keep)], &Options::default()).unwrap();

        assert_eq!((outcomes[0].removed_files, outcomes[0].removed_bytes), (2, 6));
        assert!(!src.exists());
        assert!(keep.join("sub/two.txt").exists());
    }

    #[test]
    fn delete_is_refused_if_any_file_is_not_preserved_and_nothing_changes() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        write(dir.path(), "a/x/one.txt", "one");
        write(dir.path(), "a/x/two.txt", "two");
        write(dir.path(), "b/x/one.txt", "one");
        write(dir.path(), "b/x/two.txt", "DIFFERENT");
        let good_src = write(dir.path(), "c/y/f.txt", "f");
        write(dir.path(), "d/y/f.txt", "f");
        let entries = vec![
            delete(&dir.path().join("c/y"), &dir.path().join("d/y")),
            delete(&dir.path().join("a/x"), &dir.path().join("b/x")),
        ];

        let problems = check_all(&conn, &entries, &Options::default()).unwrap_err();

        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("two.txt"), "{problems:?}");
        assert!(good_src.exists(), "verification must not change anything");
    }

    #[test]
    fn media_may_be_covered_anywhere_under_keep_but_documents_need_the_same_path() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        for i in 1..=3 {
            write(dir.path(), &format!("photos_old/p{i}.jpg"), &format!("photo{i}"));
            write(dir.path(), &format!("photos_new/2010/q{i}.jpg"), &format!("photo{i}"));
            write(dir.path(), &format!("docs_old/d{i}.doc"), &format!("doc{i}"));
            write(dir.path(), &format!("docs_new/2010/e{i}.doc"), &format!("doc{i}"));
        }
        let photos = delete(&dir.path().join("photos_old"), &dir.path().join("photos_new"));
        let docs = delete(&dir.path().join("docs_old"), &dir.path().join("docs_new"));

        assert!(check(&conn, &photos).is_ok());
        assert!(check(&conn, &docs).is_err());
    }

    #[test]
    fn a_stale_database_is_not_trusted() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        let src_file = write(dir.path(), "a/x/f.txt", "original");
        let keep_file = write(dir.path(), "b/x/f.txt", "original");
        // the database remembers both files as identical…
        for f in [&src_file, &keep_file] {
            let info = file_info(f, "f.txt".into()).unwrap();
            db::upsert_file(&conn, f, &hashing::compute_file_hash(f).unwrap(), info.size as i64, info.mtime).unwrap();
        }
        // …then the keeper changes on disk (different size, so the cached record is stale)
        fs::write(&keep_file, "changed since the scan").unwrap();

        let result = check(&conn, &delete(&dir.path().join("a/x"), &dir.path().join("b/x")));

        assert!(result.is_err(), "the changed keeper must be re-hashed and found different");
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_in_the_keeper_pointing_back_at_the_source_is_not_a_surviving_copy() {
        use std::os::unix::fs::symlink;
        let dir = tempdir().unwrap();
        let conn = open_db();
        let src_file = write(dir.path(), "a/x/f.txt", "precious");
        fs::create_dir_all(dir.path().join("b/x")).unwrap();
        // keep/f.txt looks identical, but it is only a link to the file about to be deleted
        symlink(&src_file, dir.path().join("b/x/f.txt")).unwrap();
        // and a whole subfolder that is really the source's
        write(dir.path(), "a/x/sub/g.txt", "also precious");
        symlink(dir.path().join("a/x/sub"), dir.path().join("b/x/sub")).unwrap();

        let result = check(&conn, &delete(&dir.path().join("a/x"), &dir.path().join("b/x")));

        let error = result.unwrap_err().to_string();
        assert!(error.contains("not preserved"), "{error}");
        assert!(src_file.exists());
    }

    #[cfg(unix)]
    #[test]
    fn a_keeper_that_is_a_symlink_to_the_source_is_refused() {
        use std::os::unix::fs::symlink;
        let dir = tempdir().unwrap();
        let conn = open_db();
        write(dir.path(), "a/x/f.txt", "precious");
        fs::create_dir_all(dir.path().join("b")).unwrap();
        symlink(dir.path().join("a/x"), dir.path().join("b/x")).unwrap();

        let result = check(&conn, &delete(&dir.path().join("a/x"), &dir.path().join("b/x")));

        assert!(result.unwrap_err().to_string().contains("symlinks"));
    }

    #[test]
    fn housekeeping_and_junk_files_do_not_block_a_delete() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        write(dir.path(), "a/x/f.txt", "f");
        write(dir.path(), "a/x/Thumbs.db", "thumbs-a");
        write(dir.path(), "a/x/.Trashes/junk.bin", "junk");
        write(dir.path(), "b/x/f.txt", "f");

        let result = check(&conn, &delete(&dir.path().join("a/x"), &dir.path().join("b/x")));

        assert!(matches!(result, Ok(Checked::Delete { files: 1, .. })), "{result:?}");
    }

    #[test]
    fn rerunning_is_harmless_and_dry_run_changes_nothing() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        write(dir.path(), "a/x/f.txt", "f");
        write(dir.path(), "b/x/f.txt", "f");
        let entry = delete(&dir.path().join("a/x"), &dir.path().join("b/x"));

        let dry = Options { dry_run: true, ..Options::default() };
        let outcome = run_entry(&conn, &entry, &dry, &mut |_| ()).unwrap();
        assert_eq!(outcome.removed_files, 1);
        assert!(dir.path().join("a/x/f.txt").exists());

        run_entry(&conn, &entry, &Options::default(), &mut |_| ()).unwrap();
        let again = run_entry(&conn, &entry, &Options::default(), &mut |_| ()).unwrap();
        assert!(again.already_done);
    }

    #[test]
    fn quarantine_moves_into_the_dedup_quarantine_of_the_root_the_item_was_under() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        let (disk1, disk2) = (dir.path().join("disk1"), dir.path().join("disk2"));
        write(&disk1, "a/x/f.txt", "f");
        write(&disk2, "b/x/f.txt", "f");
        let options = Options {
            quarantine_roots: Some(vec![disk1.clone(), disk2.clone()]),
            ..Options::default()
        };

        run_entry(&conn, &delete(&disk1.join("a/x"), &disk2.join("b/x")), &options, &mut |_| ()).unwrap();

        // the removed copy goes to its own disk's quarantine, not the keeper's
        let quarantine = disk1.join(file_system::QUARANTINE_DIR);
        assert!(!disk1.join("a/x").exists());
        assert!(quarantine.join("00000_x/f.txt").exists());
        assert!(!disk2.join(file_system::QUARANTINE_DIR).exists());
        let manifest = fs::read_to_string(quarantine.join("manifest.txt")).unwrap();
        assert!(manifest.contains(&disk1.join("a/x").display().to_string()), "{manifest}");
    }

    #[test]
    fn the_innermost_root_wins_and_items_outside_every_root_are_refused() {
        let options = Options {
            quarantine_roots: Some(vec!["/m/storage".into(), "/m/storage/backups".into()]),
            ..Options::default()
        };
        assert_eq!(
            options.quarantine_for(Path::new("/m/storage/backups/x")).unwrap(),
            Some(PathBuf::from("/m/storage/backups").join(file_system::QUARANTINE_DIR))
        );
        assert_eq!(
            options.quarantine_for(Path::new("/m/storage/other/x")).unwrap(),
            Some(PathBuf::from("/m/storage").join(file_system::QUARANTINE_DIR))
        );
        assert!(options.quarantine_for(Path::new("/elsewhere/x")).is_err());
        assert_eq!(Options::default().quarantine_for(Path::new("/elsewhere/x")).unwrap(), None);

        // validation reports it up front, and a root itself may not be removed
        let outside = delete(Path::new("/elsewhere/x"), Path::new("/m/storage/k"));
        assert!(!validate_shape(&[outside], &options).is_empty());
        let whole_root = delete(Path::new("/m/storage"), Path::new("/m/other"));
        assert!(!validate_shape(&[whole_root], &options).is_empty());
    }

    #[test]
    fn roots_are_read_from_the_plan_and_dry_run_creates_no_quarantine_folder() {
        let dir = tempdir().unwrap();
        let root = dir.path().join("disk");
        write(&root, "a/f.txt", "f");
        write(&root, "b/f.txt", "f");
        let text = format!(
            "ROOT\n  path: {}\n\nDELETE\n  src:  {}\n  keep: {}\n",
            root.display(),
            root.join("a").display(),
            root.join("b").display()
        );
        let parsed = parse_plan_file(&text).unwrap();
        assert_eq!(parsed.roots, vec![root.clone()]);
        assert_eq!(parsed.entries.len(), 1);

        let options = Options {
            dry_run: true,
            quarantine_roots: Some(parsed.roots),
        };
        prepare_quarantine(&parsed.entries, &options).unwrap();
        assert!(!root.join(file_system::QUARANTINE_DIR).exists());
        let real = Options { dry_run: false, ..options };
        prepare_quarantine(&parsed.entries, &real).unwrap();
        assert!(root.join(file_system::QUARANTINE_DIR).is_dir());
    }

    #[test]
    fn database_rows_are_removed_by_exact_prefix_not_wildcard() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        let (mine, other) = (dir.path().join("my_photos/f.txt"), dir.path().join("myXphotos/f.txt"));
        db::upsert_file(&conn, &mine, "h", 1, 0).unwrap();
        db::upsert_file(&conn, &other, "h", 1, 0).unwrap();

        db::remove_subtree(&conn, &dir.path().join("my_photos")).unwrap();

        assert!(db::get_file(&conn, &mine).unwrap().is_none());
        assert!(db::get_file(&conn, &other).unwrap().is_some());
    }

    // -- merge -----------------------------------------------------------------

    fn merge_fixture(dir: &Path) -> (PathBuf, PathBuf) {
        for i in 1..=5 {
            write(dir, &format!("into/f{i}.jpg"), &format!("photo{i}"));
            write(dir, &format!("from/f{i}.jpg"), &format!("photo{i}"));
        }
        write(dir, "into/f6.jpg", "original six");
        write(dir, "from/f6.jpg", "edited six");
        write(dir, "from/only.jpg", "only in from");
        (dir.join("from"), dir.join("into"))
    }

    #[test]
    fn merge_moves_what_is_missing_never_overwrites_and_quarantines_the_rest() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        let (from, into) = merge_fixture(dir.path());
        let mtime = fs::metadata(from.join("only.jpg")).unwrap().modified().unwrap();
        #[cfg(unix)]
        let inode = std::os::unix::fs::MetadataExt::ino(&fs::metadata(from.join("only.jpg")).unwrap());
        let options = Options {
            quarantine_roots: Some(vec![dir.path().to_path_buf()]),
            ..Options::default()
        };

        let outcome = run_entry(&conn, &merge(&from, &into, true), &options, &mut |_| ()).unwrap();

        // on one disk the files are renamed into place, not copied
        assert_eq!((outcome.moved_files, outcome.copied_files), (2, 0));
        assert_eq!(fs::read_to_string(into.join("f6.jpg")).unwrap(), "original six");
        assert_eq!(fs::read_to_string(into.join("f6 (from from).jpg")).unwrap(), "edited six");
        assert_eq!(fs::read_to_string(into.join("only.jpg")).unwrap(), "only in from");
        assert_eq!(fs::metadata(into.join("only.jpg")).unwrap().modified().unwrap(), mtime);
        #[cfg(unix)]
        assert_eq!(
            std::os::unix::fs::MetadataExt::ino(&fs::metadata(into.join("only.jpg")).unwrap()),
            inode,
            "the very same file, so its creation date is kept too"
        );
        assert!(!from.exists());
        // only what `into` already had is left to quarantine
        let quarantined = tree(&dir.path().join(file_system::QUARANTINE_DIR));
        assert!(quarantined.iter().any(|p| p.ends_with("f1.jpg")), "{quarantined:?}");
        assert!(!quarantined.iter().any(|p| p.ends_with("only.jpg")), "{quarantined:?}");
        assert!(db::get_file(&conn, &into.join("only.jpg")).unwrap().is_some());
        assert!(db::get_file(&conn, &from.join("only.jpg")).unwrap().is_none());

        // running it again finds nothing to do
        let again = run_entry(&conn, &merge(&from, &into, true), &options, &mut |_| ()).unwrap();
        assert!(again.already_done);
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn merge_across_disks_copies_and_checks_the_copy() {
        // /dev/shm is a different filesystem from the temp dir on most Linux systems
        let shm = Path::new("/dev/shm");
        if !shm.is_dir() {
            return;
        }
        let dir = tempdir().unwrap();
        let other = tempfile::tempdir_in(shm).unwrap();
        let conn = open_db();
        for i in 1..=5 {
            write(dir.path(), &format!("from/f{i}.jpg"), &format!("photo{i}"));
            write(other.path(), &format!("into/f{i}.jpg"), &format!("photo{i}"));
        }
        write(dir.path(), "from/only.jpg", "only in from");
        let mtime = fs::metadata(dir.path().join("from/only.jpg")).unwrap().modified().unwrap();

        let outcome = run_entry(
            &conn,
            &merge(&dir.path().join("from"), &other.path().join("into"), true),
            &Options::default(),
            &mut |_| (),
        )
        .unwrap();

        assert_eq!(outcome.moved_files + outcome.copied_files, 1);
        let landed = other.path().join("into/only.jpg");
        assert_eq!(fs::read_to_string(&landed).unwrap(), "only in from");
        assert_eq!(fs::metadata(&landed).unwrap().modified().unwrap(), mtime);
        assert!(!dir.path().join("from").exists());
    }

    fn merge_newest(from: &Path, into: &Path) -> Entry {
        Entry::Merge {
            from: from.to_path_buf(),
            into: into.to_path_buf(),
            delete_source: true,
            conflicts: plan::ConflictMode::Newest,
            line: 1,
        }
    }

    fn set_mtime(path: &Path, secs: u64) {
        let time = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(secs);
        fs::File::options().write(true).open(path).unwrap().set_modified(time).unwrap();
    }

    #[test]
    fn parses_the_conflicts_setting_and_rejects_a_mistyped_one() {
        let text = format!(
            "MERGE\n  from: {}\n  into: {}\n  conflicts: newest\n",
            abs("/a/x"),
            abs("/b/x")
        );
        match &parse_plan(&text).unwrap()[0] {
            Entry::Merge { conflicts, .. } => assert_eq!(*conflicts, plan::ConflictMode::Newest),
            other => panic!("{other:?}"),
        }
        // an older plan without the line keeps both files, as before
        let old = format!("MERGE\n  from: {}\n  into: {}\n", abs("/a/x"), abs("/b/x"));
        match &parse_plan(&old).unwrap()[0] {
            Entry::Merge { conflicts, .. } => assert_eq!(*conflicts, plan::ConflictMode::KeepBoth),
            other => panic!("{other:?}"),
        }
        let bad = format!("MERGE\n  from: {}\n  into: {}\n  conflicts: newset\n", abs("/a/x"), abs("/b/x"));
        assert!(parse_plan(&bad).is_err());
        assert!(parse_plan(&format!("UNPLACED\n  dir: {}\n", abs("/a/x"))).unwrap().is_empty());
    }

    #[test]
    fn merge_newest_puts_the_later_file_at_the_path_and_quarantines_the_other() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        let (from, into) = (dir.path().join("from"), dir.path().join("into"));
        for i in 1..=5 {
            write(dir.path(), &format!("from/f{i}.jpg"), &format!("photo{i}"));
            write(dir.path(), &format!("into/f{i}.jpg"), &format!("photo{i}"));
        }
        // the source's version is newer here ...
        write(dir.path(), "from/a.jpg", "newer from");
        write(dir.path(), "into/a.jpg", "older into");
        set_mtime(&from.join("a.jpg"), 1_400_000_000);
        set_mtime(&into.join("a.jpg"), 1_300_000_000);
        // ... and older here
        write(dir.path(), "from/b.jpg", "older from");
        write(dir.path(), "into/b.jpg", "newer into");
        set_mtime(&from.join("b.jpg"), 1_300_000_000);
        set_mtime(&into.join("b.jpg"), 1_400_000_000);
        let options = Options {
            quarantine_roots: Some(vec![dir.path().to_path_buf()]),
            ..Options::default()
        };

        let entry = merge_newest(&from, &into);
        match check(&conn, &entry).unwrap() {
            Checked::Merge { conflicts, .. } => {
                assert_eq!(conflicts.len(), 2);
                assert!(conflicts.iter().any(|c| c.rel == "a.jpg" && c.from_wins));
                assert!(conflicts.iter().any(|c| c.rel == "b.jpg" && !c.from_wins));
            }
            other => panic!("{other:?}"),
        }
        let outcome = run_entry(&conn, &entry, &options, &mut |_| ()).unwrap();

        assert_eq!(outcome.moved_files, 1);
        assert_eq!(fs::read_to_string(into.join("a.jpg")).unwrap(), "newer from");
        assert_eq!(fs::metadata(into.join("a.jpg")).unwrap().modified().unwrap(),
            std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_400_000_000));
        assert_eq!(fs::read_to_string(into.join("b.jpg")).unwrap(), "newer into");
        assert!(!from.exists());
        let aside = tree(&dir.path().join(file_system::QUARANTINE_DIR));
        assert!(aside.iter().any(|p| p.ends_with("a.jpg")), "the older destination file: {aside:?}");
        assert!(aside.iter().any(|p| p.ends_with("b.jpg")), "the older source file: {aside:?}");
        assert!(db::get_file(&conn, &from.join("a.jpg")).unwrap().is_none());
    }

    #[test]
    fn merge_newest_dry_run_lists_each_conflict_and_changes_nothing() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        let (from, into) = (dir.path().join("from"), dir.path().join("into"));
        for i in 1..=5 {
            write(dir.path(), &format!("from/f{i}.jpg"), &format!("photo{i}"));
            write(dir.path(), &format!("into/f{i}.jpg"), &format!("photo{i}"));
        }
        write(dir.path(), "from/a.jpg", "newer from");
        write(dir.path(), "into/a.jpg", "older into");
        set_mtime(&from.join("a.jpg"), 1_400_000_000);
        set_mtime(&into.join("a.jpg"), 1_300_000_000);
        let mut lines: Vec<String> = Vec::new();
        let dry = Options { dry_run: true, ..Options::default() };

        run_entry(&conn, &merge_newest(&from, &into), &dry, &mut |m| lines.push(m.to_string())).unwrap();

        assert!(lines.iter().any(|l| l.contains("a.jpg") && l.contains("the source wins")), "{lines:?}");
        assert_eq!(fs::read_to_string(into.join("a.jpg")).unwrap(), "older into");
        assert!(from.join("a.jpg").exists());
    }

    #[test]
    fn a_merge_into_a_folder_that_does_not_exist_renames_the_whole_folder() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        let from = dir.path().join("old/music");
        write(dir.path(), "old/music/a/1.mp3", "one");
        write(dir.path(), "old/music/a/2.mp3", "two");
        write(dir.path(), "old/music/notes.xyz", "n");
        // a project is fine to move whole: nothing gets mixed
        write(dir.path(), "old/music/Makefile", "all:");
        db::upsert_file(&conn, &from.join("a/1.mp3"), "h1", 3, 5).unwrap();
        let into = dir.path().join("canon/media/music");
        #[cfg(unix)]
        let inode = std::os::unix::fs::MetadataExt::ino(&fs::metadata(&from).unwrap());
        let entry = merge(&from, &into, true);

        assert!(matches!(check(&conn, &entry), Ok(Checked::Move { files: 4, .. })));
        let outcome = run_entry(&conn, &entry, &Options::default(), &mut |_| ()).unwrap();

        assert_eq!(outcome.moved_files, 4);
        assert!(into.join("a/1.mp3").exists() && !from.exists());
        #[cfg(unix)]
        assert_eq!(std::os::unix::fs::MetadataExt::ino(&fs::metadata(&into).unwrap()), inode, "the folder itself was renamed");
        let record = db::get_file(&conn, &into.join("a/1.mp3")).unwrap().unwrap();
        assert_eq!((record.hash.as_str(), record.modified), ("h1", 5));
        assert!(db::get_file(&conn, &from.join("a/1.mp3")).unwrap().is_none());
        // running it again finds nothing to do
        assert!(run_entry(&conn, &entry, &Options::default(), &mut |_| ()).unwrap().already_done);
    }

    #[test]
    fn merge_with_delete_source_no_copies_and_keeps_the_source() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        let (from, into) = merge_fixture(dir.path());

        let outcome = run_entry(&conn, &merge(&from, &into, false), &Options::default(), &mut |_| ()).unwrap();

        assert_eq!((outcome.moved_files, outcome.copied_files), (0, 2));
        assert!(from.join("only.jpg").exists());
        assert!(into.join("only.jpg").exists());
    }

    #[test]
    fn merge_is_refused_for_source_code_folders() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        for i in 1..=5 {
            write(dir.path(), &format!("into/f{i}.rs"), &format!("code{i}"));
            write(dir.path(), &format!("from/f{i}.rs"), &format!("code{i}"));
        }
        write(dir.path(), "from/new.rs", "new");

        let result = check(&conn, &merge(&dir.path().join("from"), &dir.path().join("into"), true));

        assert!(result.unwrap_err().to_string().contains("merging is limited"));
    }

    // -- junk ------------------------------------------------------------------

    #[test]
    fn junk_removes_recognised_folders_and_refuses_everything_else() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        write(dir.path(), "Apps/Tool.app/Contents/a.bin", "x");
        write(dir.path(), "photos/p.jpg", "p");
        let app = Entry::Junk { path: dir.path().join("Apps/Tool.app"), line: 1 };
        let photos = Entry::Junk { path: dir.path().join("photos"), line: 2 };

        assert!(check(&conn, &photos).is_err());
        run_entry(&conn, &app, &Options::default(), &mut |_| ()).unwrap();

        assert!(!dir.path().join("Apps/Tool.app").exists());
        assert!(dir.path().join("photos/p.jpg").exists());
    }

    // -- the whole pipeline ----------------------------------------------------

    #[test]
    fn a_plan_written_for_real_files_applies_cleanly() {
        use crate::{plan, scan};

        let dir = tempdir().unwrap();
        let root = dir.path();
        let conn = open_db();
        // an exact copy, a merge, junk, and a project that must survive
        for i in 1..=6 {
            write(root, &format!("canon/pics/f{i}.jpg"), &format!("photo{i}"));
            write(root, &format!("old/pics/f{i}.jpg"), &format!("photo{i}"));
        }
        write(root, "old/pics/extra.jpg", "extra");
        write(root, "old/notes.bin", "notes");
        write(root, "old/Apps/Tool.app/Contents/a.bin", "app");
        write(root, "work/proj/Gemfile", "gems");
        write(root, "work/proj/vendor/gems/g.rb", "g");
        write(root, "other/proj/Gemfile", "gems2");
        write(root, "other/proj/vendor/gems/g.rb", "g");

        scan::scan_directory(&conn, root, |_, _, _| ()).unwrap();
        let rows: Vec<plan::FileRow> = db::all_files(&conn)
            .unwrap()
            .into_iter()
            .map(|r| plan::FileRow { path: r.path, hash: r.hash, size: r.size as u64 })
            .collect();
        let roots = vec![root.display().to_string()];
        let canon = root.join("canon").display().to_string();
        let text = plan::render(&plan::build_plan(rows, &roots, Some(&canon)), &roots);

        let entries = parse_plan(&text).unwrap();
        assert!(!entries.is_empty(), "{text}");
        let checked = check_all(&conn, &entries, &Options::default()).unwrap();
        assert_eq!(checked.len(), entries.len());
        apply_all(&conn, &entries, &Options::default()).unwrap();

        // canon untouched and now holds everything the old copy had
        assert!(root.join("canon/pics/extra.jpg").exists());
        assert!(!root.join("old/Apps/Tool.app").exists());
        assert!(root.join("work/proj/vendor/gems/g.rb").exists());
        assert!(root.join("other/proj/vendor/gems/g.rb").exists());
        // a second run finds everything already done
        let again = apply_all(&conn, &entries, &Options::default()).unwrap();
        assert!(again.iter().all(|o| o.already_done));
    }

    // -- SORT ------------------------------------------------------------------

    fn sort_entry_for(from: &Path, canon: &Path) -> Entry {
        Entry::Sort {
            from: from.to_path_buf(),
            into: canon.join("photos"),
            canon: canon.to_path_buf(),
            line: 1,
        }
    }

    /// Every file under `dir`, relative, with `/` separators.
    fn tree(dir: &Path) -> Vec<String> {
        let mut found: Vec<String> = WalkDir::new(dir)
            .into_iter()
            .flatten()
            .filter(|e| e.file_type().is_file())
            .map(|e| {
                e.path()
                    .strip_prefix(dir)
                    .unwrap()
                    .components()
                    .map(|c| c.as_os_str().to_string_lossy().to_string())
                    .collect::<Vec<_>>()
                    .join("/")
            })
            .collect();
        found.sort();
        found
    }

    fn sort_fixture(root: &Path, conn: &Connection) -> (PathBuf, PathBuf) {
        let from = root.join("old/Maine Vacation");
        let canon = root.join("canon");
        write(root, "old/Maine Vacation/IMG_1.jpg", "one");
        write(root, "old/Maine Vacation/IMG_2.jpg", "two");
        write(root, "old/Maine Vacation/IMG_3.jpg", "three");
        write(root, "old/Maine Vacation/Thumbs.db", "t");
        // IMG_3 is already filed in canon
        write(root, "canon/photos/2010/2010-07/2010-07-14/IMG_3.jpg", "three");
        crate::scan::scan_directory(conn, root, |_, _, _| ()).unwrap();
        (from, canon)
    }

    #[test]
    fn parses_a_sort_block_and_wants_all_three_paths() {
        let text = format!(
            "SORT\n  from:  {}\n  into:  {}\n  canon: {}\n  # 3 photos\n",
            abs("/a/trip"),
            abs("/c/photos"),
            abs("/c")
        );
        assert_eq!(
            parse_plan(&text).unwrap(),
            vec![Entry::Sort {
                from: abs("/a/trip").into(),
                into: abs("/c/photos").into(),
                canon: abs("/c").into(),
                line: 1
            }]
        );
        let missing = format!("SORT\n  from: {}\n  into: {}\n", abs("/a/trip"), abs("/c/photos"));
        assert!(parse_plan(&missing).is_err());
    }

    #[test]
    fn a_sort_may_not_touch_canon_and_junk_may_only_sit_inside_it() {
        let options = Options::default();
        let sort = sort_entry_for(Path::new("/x/a/trip"), Path::new("/x/canon"));
        assert!(validate_shape(std::slice::from_ref(&sort), &options).is_empty());

        let inside_canon = sort_entry_for(Path::new("/x/canon/trip"), Path::new("/x/canon"));
        assert!(!validate_shape(&[inside_canon], &options).is_empty());

        let outside_pictures = Entry::Sort {
            from: "/x/a/trip".into(),
            into: "/x/elsewhere".into(),
            canon: "/x/canon".into(),
            line: 1,
        };
        assert!(!validate_shape(&[outside_pictures], &options).is_empty());

        let junk_inside = Entry::Junk { path: "/x/a/trip/.Trashes".into(), line: 2 };
        assert!(validate_shape(&[sort.clone(), junk_inside], &options).is_empty());
        let junk_above = Entry::Junk { path: "/x/a".into(), line: 2 };
        assert!(!validate_shape(&[sort.clone(), junk_above], &options).is_empty());
        let delete_inside = delete(Path::new("/x/a/trip/sub"), Path::new("/x/b/sub"));
        assert!(!validate_shape(&[sort, delete_inside], &options).is_empty());
    }

    #[test]
    fn sort_files_photos_by_date_with_the_folder_name_and_drops_copies_already_in_canon() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        let (from, canon) = sort_fixture(dir.path(), &conn);
        let entry = sort_entry_for(&from, &canon);

        assert!(matches!(check(&conn, &entry), Ok(Checked::Sort { files: 3, .. })));
        let outcome = run_entry(&conn, &entry, &Options::default(), &mut |_| ()).unwrap();

        // one duplicate already in canon, plus the folder's Thumbs.db
        assert_eq!((outcome.moved_files, outcome.removed_files), (2, 2));
        assert!(!from.exists(), "an emptied folder, even with a Thumbs.db, is removed");
        let filed: Vec<String> = tree(&canon.join("photos"))
            .into_iter()
            .filter(|p| p != crate::photos::CATALOG_FILE)
            .collect();
        assert_eq!(filed.len(), 3, "{filed:?}");
        assert!(filed.iter().any(|p| p.ends_with("maine_vacation/IMG_1.jpg")), "{filed:?}");
        assert!(filed.iter().any(|p| p.ends_with("maine_vacation/IMG_2.jpg")), "{filed:?}");
        // the copy already in canon is the one that stays, and picks up the better label
        assert_eq!(filed.iter().filter(|p| p.contains("IMG_3")).count(), 1);
        assert!(filed.contains(&"2010/2010-07/2010-07-14/maine_vacation/IMG_3.jpg".to_string()), "{filed:?}");

        let again = run_entry(&conn, &entry, &Options::default(), &mut |_| ()).unwrap();
        assert!(again.already_done);
    }

    #[test]
    fn a_sort_dry_run_and_a_quarantined_sort_behave() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        let (from, canon) = sort_fixture(dir.path(), &conn);
        let entry = sort_entry_for(&from, &canon);

        let dry = Options { dry_run: true, ..Options::default() };
        let outcome = run_entry(&conn, &entry, &dry, &mut |_| ()).unwrap();
        // one duplicate already in canon, plus the folder's Thumbs.db
        assert_eq!((outcome.moved_files, outcome.removed_files), (2, 2));
        assert!(from.join("IMG_1.jpg").exists() && from.join("IMG_3.jpg").exists());
        assert!(from.join("Thumbs.db").exists(), "a dry run removes nothing");
        assert!(!canon.join("photos/albums_catalog.txt").exists());

        let q = dir.path().join(file_system::QUARANTINE_DIR);
        let options = Options {
            quarantine_roots: Some(vec![dir.path().to_path_buf()]),
            ..Options::default()
        };
        run_entry(&conn, &entry, &options, &mut |_| ()).unwrap();
        assert!(!from.join("IMG_3.jpg").exists());
        assert!(tree(&q).iter().any(|p| p.ends_with("IMG_3.jpg")), "{:?}", tree(&q));
    }

    #[test]
    fn a_sort_is_refused_for_a_folder_that_is_not_photos_and_leaves_other_files_alone() {
        let dir = tempdir().unwrap();
        let conn = open_db();
        let root = dir.path();
        write(root, "canon/x.txt", "x");
        for i in 0..4 {
            write(root, &format!("mixed/IMG_{i}.jpg"), &format!("p{i}"));
        }
        write(root, "mixed/report.docx", "doc");
        let refused = check(&conn, &sort_entry_for(&root.join("mixed"), &root.join("canon")));
        assert!(refused.is_err(), "{refused:?}");

        // junk folders inside are skipped by the sort and so survive it
        write(root, "trip/IMG_1.jpg", "a");
        write(root, "trip/IMG_2.jpg", "b");
        write(root, "trip/.Trashes/IMG_9.jpg", "c");
        let entry = sort_entry_for(&root.join("trip"), &root.join("canon"));
        run_entry(&conn, &entry, &Options::default(), &mut |_| ()).unwrap();
        assert!(root.join("trip/.Trashes/IMG_9.jpg").exists());
        assert!(!root.join("trip/IMG_1.jpg").exists());
    }

    #[test]
    fn a_planned_sort_round_trips_through_the_plan_file() {
        use crate::{plan, scan};

        let dir = tempdir().unwrap();
        let root = dir.path();
        let conn = open_db();
        // photos must look like photos to the planner: big enough, and at least three
        let big = |tag: &str| format!("{tag}{}", "x".repeat(150_000));
        write(root, "canon/notes.txt", "n");
        for i in 1..=4 {
            write(root, &format!("old/Altofer Wedding/IMG_{i}.jpg"), &big(&format!("p{i}")));
        }
        write(root, "old/readme.bin", "r");
        scan::scan_directory(&conn, root, |_, _, _| ()).unwrap();
        let rows: Vec<plan::FileRow> = db::all_files(&conn)
            .unwrap()
            .into_iter()
            .map(|r| plan::FileRow { path: r.path, hash: r.hash, size: r.size as u64 })
            .collect();
        let roots = vec![root.display().to_string()];
        let canon = root.join("canon").display().to_string();
        let text = plan::render(&plan::build_plan(rows, &roots, Some(&canon)), &roots);
        assert!(text.contains("\nSORT\n"), "{text}");

        // the way the program applies it: roots come from the plan, removals are quarantined
        let parsed = parse_plan_file(&text).unwrap();
        assert_eq!(parsed.roots, vec![root.to_path_buf()]);
        let options = Options { quarantine_roots: Some(parsed.roots), ..Options::default() };
        let entries = parsed.entries;
        let checked = check_all(&conn, &entries, &options).unwrap();
        assert_eq!(checked.len(), entries.len());
        prepare_quarantine(&entries, &options).unwrap();
        apply_all(&conn, &entries, &options).unwrap();

        let filed = tree(&root.join("canon/photos"));
        assert_eq!(filed.iter().filter(|p| p.contains("altofer_wedding/IMG_")).count(), 4, "{filed:?}");
        assert!(!root.join("old/Altofer Wedding").exists());
        assert!(root.join("old/readme.bin").exists());
    }
}
