//! Read-only analysis that proposes a consolidation plan.
//!
//! The plan contains two kinds of entries:
//!
//! * `FAMILY` — sibling directories that look like versions of one thing
//!   (same relative paths, mostly identical content, some files differ).
//!   Nothing inside a family is ever proposed for deletion.
//! * `DELETE` — a directory whose content is fully preserved by a named keeper:
//!   either an exact copy (same relative paths and content, safe for any file
//!   type), or a media-only directory whose every file also exists under the
//!   keeper (structure does not matter for photos, music and video).
//!
//! Everything here works on in-memory data so it can be tested without a
//! database or filesystem; `ui::run_plan` loads the rows and writes the file.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;
use std::ops::Range;
use std::path::Path;

const SEP: char = std::path::MAIN_SEPARATOR;

/// Sibling directories are related only if they share at least this many relative paths…
const MIN_SHARED_PATHS: u32 = 3;
/// …and those shared paths cover at least this fraction of the smaller directory.
const MIN_OVERLAP_FRACTION: f64 = 0.5;
/// Relative paths present in more siblings than this (e.g. `Thumbs.db`) are ignored.
const MAX_SIBLINGS_PER_PATH: usize = 100;
/// Cap on how many locations of one hash are examined when looking for keepers.
const MAX_LOCATIONS: usize = 64;
/// Cap on how many keeper candidates are kept per entry.
const MAX_KEEPERS: usize = 8;
/// Cap on how many evidence lines are printed per family.
const MAX_FAMILY_EVIDENCE: usize = 5;

const MEDIA_EXTENSIONS: &[&str] = &[
    "jpg", "jpeg", "jpe", "png", "gif", "bmp", "tif", "tiff", "heic", "heif", "webp", "cr2", "cr3",
    "nef", "arw", "dng", "orf", "rw2", "srf", "mov", "mp4", "m4v", "avi", "wmv", "mpg", "mpeg",
    "3gp", "mts", "m2ts", "mkv", "mp3", "m4a", "aac", "flac", "wav", "ogg", "wma",
];

/// Housekeeping files that may sit in a media directory without making it "not media".
const NEUTRAL_FILE_NAMES: &[&str] = &[
    "thumbs.db",
    "desktop.ini",
    ".ds_store",
    "picasa.ini",
    ".picasa.ini",
    "zbthumbnail.info",
];

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// A file row as stored in the database.
#[derive(Debug, Clone)]
pub struct FileRow {
    pub path: String,
    pub hash: String,
    pub size: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeleteKind {
    /// Same relative paths and content as the keeper.
    ExactCopy,
    /// Media-only; every file's content exists somewhere under the keeper.
    CoveredCollection,
}

#[derive(Debug, Clone)]
pub struct Delete {
    pub src: String,
    pub keep: String,
    pub other_keepers: Vec<String>,
    pub kind: DeleteKind,
    pub files: usize,
    pub bytes: u64,
    pub keep_under_canon: bool,
}

#[derive(Debug, Clone)]
pub struct Family {
    pub members: Vec<String>,
    pub evidence: Vec<String>,
}

#[derive(Debug, Default)]
pub struct Plan {
    pub deletes: Vec<Delete>,
    pub families: Vec<Family>,
}

impl Plan {
    pub fn reclaimable_bytes(&self) -> u64 {
        self.deletes.iter().map(|d| d.bytes).sum()
    }
}

// ---------------------------------------------------------------------------
// Path helpers
// ---------------------------------------------------------------------------

fn parent(path: &str) -> Option<&str> {
    path.rfind(SEP).map(|i| &path[..i])
}

/// True if `path` is strictly inside `dir`.
fn is_under(path: &str, dir: &str) -> bool {
    path.len() > dir.len() && path.starts_with(dir) && path[dir.len()..].starts_with(SEP)
}

fn overlaps(a: &str, b: &str) -> bool {
    a == b || is_under(a, b) || is_under(b, a)
}

/// A set of directory paths supporting ancestor and descendant queries.
#[derive(Default)]
struct PathSet(BTreeSet<String>);

impl PathSet {
    fn insert(&mut self, path: &str) {
        self.0.insert(path.to_string());
    }

    /// True if `path` or any of its ancestors is in the set.
    fn has_ancestor_or_self(&self, path: &str) -> bool {
        let mut p = path;
        loop {
            if self.0.contains(p) {
                return true;
            }
            match parent(p) {
                Some(q) => p = q,
                None => return false,
            }
        }
    }

    fn has_descendant(&self, path: &str) -> bool {
        let prefix = format!("{path}{SEP}");
        self.0
            .range(prefix.clone()..)
            .next()
            .is_some_and(|s| s.starts_with(&prefix))
    }

    /// True if any member equals, contains, or is contained by `path`.
    fn overlaps(&self, path: &str) -> bool {
        self.has_ancestor_or_self(path) || self.has_descendant(path)
    }
}

// ---------------------------------------------------------------------------
// Index
// ---------------------------------------------------------------------------

struct File {
    path: String,
    hash: u32,
    size: u64,
}

/// All scanned files sorted by path, so every directory is a contiguous range.
struct Index {
    files: Vec<File>,
    /// hash id -> indices into `files`
    locations: Vec<Vec<u32>>,
    /// every directory below a root (roots excluded), sorted
    dirs: Vec<String>,
}

impl Index {
    fn new(rows: Vec<FileRow>, roots: &[String]) -> Self {
        let roots: Vec<String> = roots
            .iter()
            .map(|r| r.trim_end_matches(SEP).to_string())
            .collect();

        let mut files: Vec<File> = Vec::new();
        let mut ids: HashMap<String, u32> = HashMap::new();
        for row in rows {
            if !roots.iter().any(|r| is_under(&row.path, r)) {
                continue;
            }
            let next = ids.len() as u32;
            let hash = *ids.entry(row.hash).or_insert(next);
            files.push(File {
                path: row.path,
                hash,
                size: row.size,
            });
        }
        files.sort_by(|a, b| a.path.cmp(&b.path));

        let mut locations: Vec<Vec<u32>> = vec![Vec::new(); ids.len()];
        let mut dirs: BTreeSet<String> = BTreeSet::new();
        for (i, f) in files.iter().enumerate() {
            locations[f.hash as usize].push(i as u32);
            let mut p = parent(&f.path);
            while let Some(d) = p {
                if roots.iter().any(|r| r == d) || !dirs.insert(d.to_string()) {
                    break;
                }
                p = parent(d);
            }
        }

        Index {
            files,
            locations,
            dirs: dirs.into_iter().collect(),
        }
    }

    /// Files strictly inside `dir`.
    fn range(&self, dir: &str) -> Range<usize> {
        let prefix = format!("{dir}{SEP}");
        let start = self
            .files
            .partition_point(|f| f.path.as_str() < prefix.as_str());
        let len = self.files[start..].partition_point(|f| f.path.starts_with(&prefix));
        start..start + len
    }

    fn find(&self, path: &str) -> Option<&File> {
        self.files
            .binary_search_by(|f| f.path.as_str().cmp(path))
            .ok()
            .map(|i| &self.files[i])
    }

    fn is_dir(&self, path: &str) -> bool {
        self.dirs
            .binary_search_by(|d| d.as_str().cmp(path))
            .is_ok()
    }
}

// ---------------------------------------------------------------------------
// Families
// ---------------------------------------------------------------------------

struct UnionFind(Vec<usize>);

impl UnionFind {
    fn find(&mut self, x: usize) -> usize {
        if self.0[x] != x {
            let root = self.find(self.0[x]);
            self.0[x] = root;
        }
        self.0[x]
    }

    fn union(&mut self, a: usize, b: usize) {
        let (ra, rb) = (self.find(a), self.find(b));
        self.0[ra] = rb;
    }
}

/// Find groups of sibling directories that are versions of each other: they share
/// many relative paths, mostly with identical content, but some of those files differ.
fn find_families(index: &Index) -> Vec<Family> {
    let mut children: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for d in &index.dirs {
        if let Some(p) = parent(d) {
            children.entry(p).or_default().push(d);
        }
    }

    let mut families = Vec::new();
    for (p, kids) in children {
        if kids.len() < 2 {
            continue;
        }
        let kid_index: HashMap<&str, usize> = kids
            .iter()
            .enumerate()
            .map(|(i, k)| (&k[p.len() + SEP.len_utf8()..], i))
            .collect();

        let mut counts = vec![0usize; kids.len()];
        let mut groups: HashMap<&str, Vec<(usize, u32)>> = HashMap::new();
        for f in &index.files[index.range(p)] {
            let rel = &f.path[p.len() + SEP.len_utf8()..];
            let Some(i) = rel.find(SEP) else { continue };
            let Some(&kid) = kid_index.get(&rel[..i]) else {
                continue;
            };
            counts[kid] += 1;
            groups
                .entry(&rel[i + SEP.len_utf8()..])
                .or_default()
                .push((kid, f.hash));
        }

        // (kid_a, kid_b) -> (same content, different content) over shared relative paths
        let mut pairs: HashMap<(usize, usize), (u32, u32)> = HashMap::new();
        for entries in groups.values() {
            if entries.len() < 2 || entries.len() > MAX_SIBLINGS_PER_PATH {
                continue;
            }
            for (i, &(ka, ha)) in entries.iter().enumerate() {
                for &(kb, hb) in &entries[i + 1..] {
                    let entry = pairs.entry((ka.min(kb), ka.max(kb))).or_default();
                    if ha == hb {
                        entry.0 += 1;
                    } else {
                        entry.1 += 1;
                    }
                }
            }
        }

        let mut related: Vec<((usize, usize), (u32, u32))> = pairs
            .into_iter()
            .filter(|&((a, b), (same, diff))| {
                let smaller = counts[a].min(counts[b]) as f64;
                same >= MIN_SHARED_PATHS
                    && diff >= 1
                    && same >= diff
                    && f64::from(same + diff) >= MIN_OVERLAP_FRACTION * smaller
            })
            .collect();
        related.sort_by(|x, y| (y.1 .0 + y.1 .1).cmp(&(x.1 .0 + x.1 .1)).then(x.0.cmp(&y.0)));

        let mut uf = UnionFind((0..kids.len()).collect());
        for &((a, b), _) in &related {
            uf.union(a, b);
        }
        let mut components: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        for i in 0..kids.len() {
            let root = uf.find(i);
            components.entry(root).or_default().push(i);
        }

        for (root, members) in components {
            if members.len() < 2 {
                continue;
            }
            let evidence = related
                .iter()
                .filter(|((a, _), _)| uf.find(*a) == root)
                .take(MAX_FAMILY_EVIDENCE)
                .map(|&((a, b), (same, diff))| {
                    format!(
                        "{} vs {}: {} shared files identical, {} differ",
                        &kids[a][p.len() + SEP.len_utf8()..],
                        &kids[b][p.len() + SEP.len_utf8()..],
                        same,
                        diff
                    )
                })
                .collect();
            families.push(Family {
                members: members.iter().map(|&i| kids[i].to_string()).collect(),
                evidence,
            });
        }
    }
    families
}

// ---------------------------------------------------------------------------
// Delete candidates
// ---------------------------------------------------------------------------

struct Candidate {
    dir: String,
    keepers: Vec<String>,
    kind: DeleteKind,
    files: usize,
    bytes: u64,
}

fn is_media_only(files: &[File]) -> bool {
    let mut any_media = false;
    for f in files {
        let path = Path::new(&f.path);
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        if NEUTRAL_FILE_NAMES.contains(&name.as_str()) {
            continue;
        }
        let is_media = path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|e| MEDIA_EXTENSIONS.contains(&e.to_ascii_lowercase().as_str()));
        if !is_media {
            return false;
        }
        any_media = true;
    }
    any_media
}

/// Directories that hold exactly the same relative paths and content as `dir`.
fn find_exact_copies(index: &Index, dir: &str, range: Range<usize>) -> Vec<String> {
    let files = &index.files[range];
    let prefix_len = dir.len() + SEP.len_utf8();
    let Some(rarest) = files
        .iter()
        .min_by_key(|f| index.locations[f.hash as usize].len())
    else {
        return Vec::new();
    };
    let rel = &rarest.path[prefix_len..];

    let mut found = Vec::new();
    for &li in index.locations[rarest.hash as usize].iter().take(MAX_LOCATIONS) {
        let loc = &index.files[li as usize].path;
        let Some(before) = loc.strip_suffix(rel) else {
            continue;
        };
        let Some(candidate) = before.strip_suffix(SEP) else {
            continue;
        };
        if overlaps(candidate, dir) || found.iter().any(|f| f == candidate) {
            continue;
        }
        if index.range(candidate).len() != files.len() {
            continue;
        }
        let identical = files.iter().all(|f| {
            let path = format!("{candidate}{SEP}{}", &f.path[prefix_len..]);
            index.find(&path).is_some_and(|other| other.hash == f.hash)
        });
        if identical {
            found.push(candidate.to_string());
        }
    }
    found
}

/// Directories under which every file's content (by hash) can be found, wherever it sits.
fn find_covering_dirs(index: &Index, dir: &str, range: Range<usize>) -> Vec<String> {
    let files = &index.files[range];
    let Some(rarest) = files
        .iter()
        .min_by_key(|f| index.locations[f.hash as usize].len())
    else {
        return Vec::new();
    };

    let mut candidates: Vec<String> = Vec::new();
    for &li in index.locations[rarest.hash as usize].iter().take(MAX_LOCATIONS) {
        let mut p = parent(&index.files[li as usize].path);
        while let Some(d) = p {
            if !index.is_dir(d) {
                break;
            }
            if !overlaps(d, dir) && !candidates.iter().any(|c| c == d) {
                candidates.push(d.to_string());
            }
            p = parent(d);
        }
    }

    let mut seen: HashSet<u32> = HashSet::new();
    for f in files {
        if candidates.is_empty() {
            break;
        }
        if !seen.insert(f.hash) {
            continue;
        }
        let locations = &index.locations[f.hash as usize];
        candidates.retain(|c| {
            let prefix = format!("{c}{SEP}");
            locations
                .iter()
                .any(|&li| index.files[li as usize].path.starts_with(&prefix))
        });
    }
    candidates
}

fn find_candidates(
    index: &Index,
    protected: &PathSet,
    canon: Option<&str>,
) -> Vec<Candidate> {
    let mut accepted = PathSet::default();
    let mut candidates = Vec::new();

    // `dirs` is sorted, so ancestors always come before descendants.
    for dir in &index.dirs {
        if accepted.has_ancestor_or_self(dir) || protected.has_ancestor_or_self(dir) {
            continue;
        }
        if canon.is_some_and(|c| overlaps(c, dir)) || dir.contains(['\n', '\r']) {
            continue;
        }
        let range = index.range(dir);
        if range.is_empty() {
            continue;
        }

        let (keepers, kind) = {
            let exact = find_exact_copies(index, dir, range.clone());
            if !exact.is_empty() {
                (exact, DeleteKind::ExactCopy)
            } else if is_media_only(&index.files[range.clone()]) {
                (
                    find_covering_dirs(index, dir, range.clone()),
                    DeleteKind::CoveredCollection,
                )
            } else {
                continue;
            }
        };
        let mut keepers: Vec<String> = keepers
            .into_iter()
            .filter(|k| !k.contains(['\n', '\r']))
            .collect();
        if keepers.is_empty() {
            continue;
        }
        // A keeper that contains another keeper is just a looser match for the same content.
        let tighter: Vec<String> = keepers.clone();
        keepers.retain(|k| !tighter.iter().any(|other| is_under(other, k)));
        keepers.sort_by_key(|k| keep_rank(canon, k));
        keepers.truncate(MAX_KEEPERS);

        accepted.insert(dir);
        candidates.push(Candidate {
            dir: dir.clone(),
            keepers,
            kind,
            files: range.len(),
            bytes: index.files[range].iter().map(|f| f.size).sum(),
        });
    }
    candidates
}

/// Lower sorts first and is preferred as a keeper: under canon, then the shallower
/// (more deliberately placed) path, then by path for determinism.
fn keep_rank(canon: Option<&str>, path: &str) -> (bool, usize, String) {
    let in_canon = canon.is_some_and(|c| path == c || is_under(path, c));
    (!in_canon, path.matches(SEP).count(), path.to_string())
}

// ---------------------------------------------------------------------------
// Plan construction
// ---------------------------------------------------------------------------

/// Analyse `rows` (restricted to files under `roots`) and propose a plan.
/// Nothing under `canon` is ever proposed for deletion.
pub fn build_plan(rows: Vec<FileRow>, roots: &[String], canon: Option<&str>) -> Plan {
    let canon = canon.map(|c| c.trim_end_matches(SEP));
    let index = Index::new(rows, roots);
    let families = find_families(&index);

    let mut protected = PathSet::default();
    for family in &families {
        for member in &family.members {
            protected.insert(member);
        }
    }

    let mut candidates = find_candidates(&index, &protected, canon);
    // Biggest first; among equals, the copy that is least worth keeping goes first.
    candidates.sort_by(|a, b| {
        b.bytes
            .cmp(&a.bytes)
            .then_with(|| keep_rank(canon, &b.dir).cmp(&keep_rank(canon, &a.dir)))
    });

    // Greedy resolution: an entry is accepted only if it touches neither a tree already
    // scheduled for deletion nor a tree already promised as a keeper.
    let mut deleted = PathSet::default();
    let mut kept = PathSet::default();
    let mut deletes = Vec::new();
    for cand in candidates {
        if deleted.overlaps(&cand.dir) || kept.overlaps(&cand.dir) {
            continue;
        }
        let Some(keep) = cand.keepers.iter().find(|k| !deleted.overlaps(k)) else {
            continue;
        };
        deleted.insert(&cand.dir);
        kept.insert(keep);
        deletes.push(Delete {
            src: cand.dir.clone(),
            keep: keep.clone(),
            other_keepers: cand
                .keepers
                .iter()
                .filter(|k| *k != keep && !deleted.overlaps(k))
                .cloned()
                .collect(),
            kind: cand.kind,
            files: cand.files,
            bytes: cand.bytes,
            keep_under_canon: canon.is_some_and(|c| keep == c || is_under(keep, c)),
        });
    }

    Plan { deletes, families }
}

// ---------------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------------

pub fn fmt_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1000.0 && unit < UNITS.len() - 1 {
        value /= 1000.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

/// Render the plan as text. Blocks are separated by blank lines; within a block,
/// `key: value` lines are data and lines starting with `#` are ignored comments.
pub fn render(plan: &Plan, roots: &[String]) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# deduplifier plan");
    let _ = writeln!(out, "#");
    let _ = writeln!(
        out,
        "# Review this file and delete any block you disagree with. Anything not listed"
    );
    let _ = writeln!(
        out,
        "# here is left alone. Lines starting with '#' are comments and are ignored."
    );
    let _ = writeln!(out, "#");
    let _ = writeln!(out, "#   DELETE  src: is removed; keep: must still hold all of its content.");
    let _ = writeln!(out, "#   FAMILY  dirs that look like versions of one thing; nothing inside is touched.");
    let _ = writeln!(out, "#");
    let _ = writeln!(out, "# Scanned roots:");
    for root in roots {
        let _ = writeln!(out, "#   {root}");
    }
    let _ = writeln!(
        out,
        "# Summary: {} DELETE entries reclaiming {}; {} FAMILY groups protected.",
        plan.deletes.len(),
        fmt_bytes(plan.reclaimable_bytes()),
        plan.families.len()
    );

    let _ = writeln!(out, "\n# ===================== DELETE =====================");
    for d in &plan.deletes {
        let _ = writeln!(out, "\nDELETE");
        let _ = writeln!(out, "  src:  {}", d.src);
        let _ = writeln!(out, "  keep: {}", d.keep);
        let _ = writeln!(out, "  # {} files, {}", d.files, fmt_bytes(d.bytes));
        match d.kind {
            DeleteKind::ExactCopy => {
                let _ = writeln!(
                    out,
                    "  # exact copy: keep has every file at the same relative path with identical content"
                );
            }
            DeleteKind::CoveredCollection => {
                let _ = writeln!(
                    out,
                    "  # media only: every file's content also exists somewhere under keep (folder structure may differ)"
                );
            }
        }
        if d.keep_under_canon {
            let _ = writeln!(out, "  # keep is under --canon");
        }
        for other in &d.other_keepers {
            let _ = writeln!(out, "  # alternative keeper: {other}");
        }
    }

    let _ = writeln!(out, "\n# ===================== FAMILY =====================");
    for family in &plan.families {
        let _ = writeln!(out, "\nFAMILY");
        for member in &family.members {
            let _ = writeln!(out, "  dir: {member}");
        }
        for line in &family.evidence {
            let _ = writeln!(out, "  # {line}");
        }
    }
    out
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

    fn p(path: &str) -> String {
        format!("{SEP}r{SEP}{}", path.replace('/', &SEP.to_string()))
    }

    fn rows(items: &[(&str, &str, u64)]) -> Vec<FileRow> {
        items
            .iter()
            .map(|&(path, hash, size)| FileRow {
                path: p(path),
                hash: hash.to_string(),
                size,
            })
            .collect()
    }

    fn root() -> Vec<String> {
        vec![format!("{SEP}r")]
    }

    fn deleted(plan: &Plan) -> Vec<String> {
        let mut v: Vec<String> = plan.deletes.iter().map(|d| d.src.clone()).collect();
        v.sort();
        v
    }

    #[test]
    fn exact_copy_of_any_file_type_is_deleted() {
        let plan = build_plan(
            rows(&[
                ("a/proj/main.rs", "h1", 10),
                ("a/proj/lib.rs", "h2", 20),
                ("b/proj/main.rs", "h1", 10),
                ("b/proj/lib.rs", "h2", 20),
            ]),
            &root(),
            None,
        );
        assert_eq!(plan.deletes.len(), 1);
        assert_eq!(plan.deletes[0].kind, DeleteKind::ExactCopy);
        assert_ne!(plan.deletes[0].src, plan.deletes[0].keep);
    }

    #[test]
    fn partial_overlap_of_non_media_is_not_deleted() {
        // b/proj has everything in a/proj plus an extra file — a newer version, not a copy.
        let plan = build_plan(
            rows(&[
                ("a/proj/main.rs", "h1", 10),
                ("a/proj/lib.rs", "h2", 20),
                ("b/proj/main.rs", "h1", 10),
                ("b/proj/lib.rs", "h2", 20),
                ("b/proj/new.rs", "h3", 5),
            ]),
            &root(),
            None,
        );
        assert!(plan.deletes.is_empty());
    }

    #[test]
    fn canon_is_never_deleted_and_is_preferred_keeper() {
        let plan = build_plan(
            rows(&[
                ("canon/pics/1.jpg", "h1", 10),
                ("canon/pics/2.jpg", "h2", 10),
                ("other/pics/1.jpg", "h1", 10),
                ("other/pics/2.jpg", "h2", 10),
                ("other/notes.txt", "h9", 10),
            ]),
            &root(),
            Some(&p("canon")),
        );
        assert_eq!(deleted(&plan), vec![p("other/pics")]);
        assert_eq!(plan.deletes[0].keep, p("canon/pics"));
        assert!(plan.deletes[0].keep_under_canon);
    }

    #[test]
    fn mutual_copies_never_delete_the_keeper() {
        let plan = build_plan(
            rows(&[
                ("a/x/1.txt", "h1", 10),
                ("b/x/1.txt", "h1", 10),
                ("c/x/1.txt", "h1", 10),
                ("d/x/1.txt", "h1", 10),
            ]),
            &root(),
            None,
        );
        let gone: HashSet<String> = deleted(&plan).into_iter().collect();
        assert_eq!(gone.len(), 3);
        for d in &plan.deletes {
            assert!(!gone.contains(&d.keep), "keeper {} was also deleted", d.keep);
        }
    }

    #[test]
    fn media_covered_by_scattered_structure_is_deleted_but_documents_are_not() {
        let plan = build_plan(
            rows(&[
                ("old/pics/1.jpg", "h1", 10),
                ("old/pics/2.jpg", "h2", 10),
                ("new/2006/a.jpg", "h1", 10),
                ("new/2006/b.jpg", "h2", 10),
                ("new/2006/c.jpg", "h3", 10),
                ("old/docs/1.txt", "h4", 10),
                ("new/docs/renamed.txt", "h4", 10),
                ("new/docs/other.txt", "h5", 10),
            ]),
            &root(),
            None,
        );
        assert_eq!(deleted(&plan), vec![p("old/pics")]);
        assert_eq!(plan.deletes[0].kind, DeleteKind::CoveredCollection);
        assert_eq!(plan.deletes[0].keep, p("new/2006"));
    }

    #[test]
    fn versions_of_a_project_form_a_protected_family() {
        let mut items = Vec::new();
        for proj in ["proj01", "proj02", "proj03"] {
            for f in 0..6 {
                items.push((format!("work/{proj}/f{f}.rs"), format!("same{f}"), 10u64));
            }
        }
        // each version differs from the others in one file
        items.push(("work/proj01/g.rs".to_string(), "v1".to_string(), 10));
        items.push(("work/proj02/g.rs".to_string(), "v2".to_string(), 10));
        items.push(("work/proj03/g.rs".to_string(), "v3".to_string(), 10));
        // an exact copy of proj01 elsewhere is just a backup; proj01 itself must be left alone
        for f in 0..6 {
            items.push((format!("backup/proj01/f{f}.rs"), format!("same{f}"), 10));
        }
        items.push(("backup/proj01/g.rs".to_string(), "v1".to_string(), 10));
        let borrowed: Vec<(&str, &str, u64)> = items
            .iter()
            .map(|(a, b, c)| (a.as_str(), b.as_str(), *c))
            .collect();

        let plan = build_plan(rows(&borrowed), &root(), None);
        assert_eq!(plan.families.len(), 1);
        assert_eq!(plan.families[0].members.len(), 3);
        assert_eq!(deleted(&plan), vec![p("backup/proj01")]);
    }

    #[test]
    fn unrelated_siblings_are_not_a_family() {
        let plan = build_plan(
            rows(&[
                ("pics/2005/IMG_1.jpg", "a1", 10),
                ("pics/2005/IMG_2.jpg", "a2", 10),
                ("pics/2005/IMG_3.jpg", "a3", 10),
                ("pics/2006/IMG_1.jpg", "b1", 10),
                ("pics/2006/IMG_2.jpg", "b2", 10),
                ("pics/2006/IMG_3.jpg", "b3", 10),
            ]),
            &root(),
            None,
        );
        assert!(plan.families.is_empty());
    }

    #[test]
    fn keeper_is_the_shallower_copy_and_parents_are_not_listed_as_alternatives() {
        let plan = build_plan(
            rows(&[
                ("pictures/2005/1.jpg", "h1", 10),
                ("pictures/2005/2.jpg", "h2", 10),
                ("pictures/2006/3.jpg", "h3", 10),
                ("dump/old/deep/2005/1.jpg", "h1", 10),
                ("dump/old/deep/2005/2.jpg", "h2", 10),
                ("dump/old/readme.txt", "h9", 10),
            ]),
            &root(),
            None,
        );
        assert_eq!(plan.deletes.len(), 1);
        assert_eq!(plan.deletes[0].src, p("dump/old/deep"));
        assert_eq!(plan.deletes[0].keep, p("pictures/2005"));
        assert!(plan.deletes[0].other_keepers.is_empty());
    }

    #[test]
    fn render_marks_evidence_as_comments() {
        let plan = build_plan(
            rows(&[("a/x/1.txt", "h1", 10), ("b/x/1.txt", "h1", 10)]),
            &root(),
            None,
        );
        let text = render(&plan, &root());
        assert!(text.contains("\nDELETE\n  src:  "));
        assert!(text.contains("\n  keep: "));
        for line in text.lines().filter(|l| l.trim_start().starts_with('#')) {
            assert!(!line.trim_start().starts_with("src:"));
        }
    }
}
