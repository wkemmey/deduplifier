//! Read-only analysis that proposes a consolidation plan.
//!
//! The plan contains these kinds of entries:
//!
//! * `FAMILY` — sibling directories that look like versions of one thing
//!   (same relative paths, mostly identical content, some files differ).
//!   Nothing inside a family is ever proposed for deletion or merged.
//! * `DELETE` — a directory whose content is fully preserved by a named keeper: an exact
//!   copy (same relative paths and content, safe for any file type), a media-only directory
//!   whose every file also exists under the keeper (structure does not matter for photos,
//!   music and video), or a documents/media directory whose files all sit at the same
//!   relative paths in the keeper.
//! * `MERGE` — a documents/media directory that mostly overlaps a better-placed one: the
//!   files it alone has are copied across (never overwriting; a clash gets a
//!   `(from <folder>)` suffix) and then it is removed. Source-code folders are never merged.
//! * `REVIEW` — large duplicates the plan does not handle, so nothing is silently skipped.
//!
//! Everything here works on in-memory data so it can be tested without a
//! database or filesystem; `ui::run_plan` loads the rows and writes the file.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;
use std::ops::Range;
use std::path::Path;

use crate::classify::{self, FileClass, JunkKind};
use crate::labels;

pub mod route;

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
/// Directories with fewer files than this are never proposed for merging.
const MIN_MERGE_FILES: usize = 5;
/// A merge needs at least this fraction of the source's files already present, at the same
/// relative path with the same content, in the destination…
const MIN_MERGE_IDENTICAL: f64 = 0.5;
/// …and at most this fraction at the same path with different content.
const MAX_MERGE_CONFLICTS: f64 = 0.2;
/// How many files are checked first to rule out hopeless merge pairs cheaply.
const MERGE_SAMPLE: usize = 32;
/// How many files are listed in a MERGE block before the list is cut off.
const MAX_LISTED_ADDS: usize = 100;
/// REVIEW blocks are produced for the largest unhandled duplicates only.
const MAX_REVIEWS: usize = 25;
const MIN_REVIEW_BYTES: u64 = 50_000_000;
const MAX_REVIEW_PATHS: usize = 6;
/// A folder is sorted into the photo tree only if it holds at least this many files…
const MIN_SORT_FILES: usize = 3;
/// …at least this fraction of them are photos or video…
pub const SORT_PHOTO_FRACTION: f64 = 0.99;
/// …and they average at least this size. Web graphics, icons and album art are small;
/// camera photos and video are not.
const MIN_SORT_MEAN_BYTES: u64 = 100_000;
/// How many labels are named in a SORT block's evidence.
const MAX_SORT_LABELS: usize = 3;
/// Where, under canon, sorted photos go: `<canon>/photos/YYYY/YYYY-MM/YYYY-MM-DD/[label/]`.
const PHOTOS_DIR: &str = "photos";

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
    /// Documents/media; every file is at the same relative path in the keeper, which has more.
    Subset,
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
    /// A descriptive folder name on `src` that `keep` does not carry.
    pub dropped_label: Option<String>,
}

/// One file to copy during a merge.
#[derive(Debug, Clone)]
pub struct Add {
    pub rel: String,
    /// Where it lands in the destination; differs from `rel` when it clashes with a
    /// different file at the same path.
    pub dest_rel: String,
}

/// What a merge does with a file that has the same path as one already in the destination
/// but different content.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConflictMode {
    /// Copy it next to the other one as `name (from <folder>).ext`; both stay.
    #[default]
    KeepBoth,
    /// The one modified later ends up at that path; the other is set aside (quarantined).
    Newest,
}

impl ConflictMode {
    pub fn name(self) -> &'static str {
        match self {
            ConflictMode::KeepBoth => "keep-both",
            ConflictMode::Newest => "newest",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        match text.to_ascii_lowercase().as_str() {
            "keep-both" => Some(ConflictMode::KeepBoth),
            "newest" => Some(ConflictMode::Newest),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Merge {
    pub from: String,
    pub into: String,
    pub adds: Vec<Add>,
    pub already_present: usize,
    pub files: usize,
    pub bytes: u64,
    pub add_bytes: u64,
    pub delete_source: bool,
    pub conflicts: ConflictMode,
    pub into_under_canon: bool,
    pub dropped_label: Option<String>,
}

/// A folder of photos or video to be filed into the dated photo tree under canon. Applying
/// it runs the same sort as `--sort-photos --labels`, with every claim verified first.
#[derive(Debug, Clone)]
pub struct Sort {
    pub from: String,
    /// The root of the dated tree: `<canon>/photos`.
    pub into: String,
    pub canon: String,
    pub files: usize,
    pub bytes: u64,
    /// Files whose content already exists under canon, so only the label might be kept.
    pub already_in_canon: usize,
    pub already_bytes: u64,
    /// The most common folder-name labels, with how many photos each would label.
    pub labels: Vec<(String, usize)>,
}

#[derive(Debug, Clone)]
pub struct Family {
    pub members: Vec<String>,
    pub evidence: Vec<String>,
}

/// A folder of regenerable or system clutter, proposed for removal outright. Unlike every
/// other entry it is not backed by a surviving copy, so it says how much exists nowhere else.
#[derive(Debug, Clone)]
pub struct Junk {
    pub path: String,
    pub kind: JunkKind,
    pub files: usize,
    pub bytes: u64,
    /// Bytes whose content exists in no folder outside junk.
    pub unique_bytes: u64,
}

/// An informational block: something the plan does not act on but you should know about.
#[derive(Debug, Clone)]
pub struct Review {
    pub note: String,
    pub files: Vec<String>,
}

/// How much of one file class the plan covers. Sizes count every copy.
#[derive(Debug, Clone)]
pub struct ClassRow {
    pub class: FileClass,
    pub files: usize,
    pub bytes: u64,
    /// Bytes held by copies beyond the first of each distinct file.
    pub extra_bytes: u64,
    /// Extra-copy bytes the plan removes.
    pub removed_bytes: u64,
}

#[derive(Debug, Default)]
pub struct Plan {
    pub deletes: Vec<Delete>,
    pub merges: Vec<Merge>,
    pub junk: Vec<Junk>,
    pub sorts: Vec<Sort>,
    pub families: Vec<Family>,
    pub reviews: Vec<Review>,
    pub classes: Vec<ClassRow>,
}

impl Plan {
    /// Bytes freed: everything deleted, merge sources net of what is copied across, and junk.
    pub fn reclaimable_bytes(&self) -> u64 {
        let deleted: u64 = self.deletes.iter().map(|d| d.bytes).sum();
        let merged: u64 = self
            .merges
            .iter()
            .filter(|m| m.delete_source)
            .map(|m| m.bytes.saturating_sub(m.add_bytes))
            .sum();
        let junk: u64 = self.junk.iter().map(|j| j.bytes).sum();
        deleted + merged + junk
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
#[derive(Default, Clone)]
struct PathSet(BTreeSet<String>);

impl PathSet {
    fn insert(&mut self, path: &str) {
        self.0.insert(path.to_string());
    }

    /// True if `path` itself is in the set.
    fn contains(&self, path: &str) -> bool {
        self.0.contains(path)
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

/// What to do with a candidate directory.
enum Action {
    Delete(DeleteKind),
    Merge {
        adds: Vec<Add>,
        already_present: usize,
        add_bytes: u64,
    },
    /// File the photos into the dated tree under canon.
    Sort {
        already_in_canon: usize,
        already_bytes: u64,
        labels: Vec<(String, usize)>,
    },
}

struct Candidate {
    dir: String,
    keepers: Vec<String>,
    action: Action,
    files: usize,
    bytes: u64,
}

fn paths_of(files: &[File]) -> impl Iterator<Item = &str> {
    files.iter().map(|f| f.path.as_str())
}

/// The files that matter when comparing folders: housekeeping files such as `Thumbs.db`
/// are regenerated by programs, so they are never copied or counted.
fn substantive(files: &[File]) -> Vec<&File> {
    files
        .iter()
        .filter(|f| !classify::is_neutral(&f.path))
        .collect()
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
    let files: Vec<&File> = substantive(&index.files[range]);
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
    for f in &files {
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
    projects: &PathSet,
    canon: Option<&str>,
) -> Vec<Candidate> {
    let mut accepted = PathSet::default();
    let mut candidates = Vec::new();

    let eligible = |dir: &str| {
        !protected.has_ancestor_or_self(dir)
            && !canon.is_some_and(|c| overlaps(c, dir))
            && !dir.contains(['\n', '\r'])
            // A project root may still be removed as a whole (an exact copy of another
            // project); folders inside one never are.
            && !parent(dir).is_some_and(|p| projects.has_ancestor_or_self(p))
    };

    // With a canon, folders of photos are sorted into the dated tree. A folder that merely
    // holds such folders must not be merged or covered as a whole, or the photos in it would
    // never be filed (and an album's name would no longer become a label).
    let mut photo_dirs = PathSet::default();
    if canon.is_some() {
        for dir in index.dirs.iter().filter(|d| eligible(d)) {
            let range = index.range(dir);
            if !range.is_empty() && is_photo_folder(&index.files[range]) {
                photo_dirs.insert(dir);
            }
        }
    }

    // `dirs` is sorted, so ancestors always come before descendants.
    for dir in &index.dirs {
        if accepted.has_ancestor_or_self(dir) || !eligible(dir) {
            continue;
        }
        let range = index.range(dir);
        if range.is_empty() {
            continue;
        }

        let files = &index.files[range.clone()];

        // With a canon, photo folders are filed into the dated photo tree under it instead of
        // being deleted or merged: that keeps their folder names as labels, which a plain
        // delete would lose.
        if let Some(canon) = canon {
            if photo_dirs.contains(dir) {
                accepted.insert(dir);
                candidates.push(sort_candidate(index, dir, files, canon));
                continue;
            }
        }
        let holds_photo_folders = photo_dirs.has_descendant(dir);
        let found = {
            let exact = find_exact_copies(index, dir, range.clone());
            if !exact.is_empty() {
                Some((exact, Action::Delete(DeleteKind::ExactCopy)))
            } else if holds_photo_folders {
                None
            } else if classify::is_mostly_media(paths_of(files)) {
                // Every file's content, including any unrecognised ones, must be under the
                // keeper (find_covering_dirs checks all of them).
                let covering = find_covering_dirs(index, dir, range.clone());
                if !covering.is_empty() {
                    Some((covering, Action::Delete(DeleteKind::CoveredCollection)))
                } else if classify::is_bag(paths_of(files)) {
                    find_merge(index, dir, range.clone(), canon)
                } else {
                    None
                }
            } else if classify::is_bag(paths_of(files)) {
                find_merge(index, dir, range.clone(), canon)
            } else {
                None
            }
        };
        let Some((keepers, action)) = found else {
            continue;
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
            action,
            files: range.len(),
            bytes: index.files[range].iter().map(|f| f.size).sum(),
        });
    }
    candidates
}

/// A folder that is, as far as the file names and sizes can tell, photos or video from a
/// camera or phone: enough files, almost all of them photos/video (mostly stills), and big ones on average.
fn is_photo_folder(files: &[File]) -> bool {
    let content = substantive(files);
    let photos: Vec<&File> = content
        .iter()
        .copied()
        .filter(|f| classify::is_photo_or_video(&f.path))
        .collect();
    if content.len() < MIN_SORT_FILES || (photos.len() as f64) < SORT_PHOTO_FRACTION * content.len() as f64 {
        return false;
    }
    let bytes: u64 = photos.iter().map(|f| f.size).sum();
    // a folder of nothing but video (a film's extras, screen recordings) is not a photo album
    let stills = photos.iter().filter(|f| classify::is_still_image(&f.path)).count();
    stills * 2 >= photos.len() && bytes / photos.len() as u64 >= MIN_SORT_MEAN_BYTES
}

/// The dated photo tree under `canon`.
fn photos_root(canon: &str) -> String {
    format!("{canon}{SEP}{PHOTOS_DIR}")
}

fn sort_candidate(index: &Index, dir: &str, files: &[File], canon: &str) -> Candidate {
    let content = substantive(files);
    let (mut already, mut already_bytes) = (0usize, 0u64);
    let mut label_counts: HashMap<String, usize> = HashMap::new();
    // labels are never taken from the folder's parent or above, so its own name can be one
    let label_roots: Vec<String> = parent(dir).map(|p| vec![p.to_string()]).unwrap_or_default();
    for f in &content {
        let in_canon = index.locations[f.hash as usize].iter().any(|&li| {
            let path = index.files[li as usize].path.as_str();
            is_under(path, canon) && !is_under(path, dir)
        });
        if in_canon {
            already += 1;
            already_bytes += f.size;
        }
        if let Some(label) = labels::label_for_file(&f.path, &label_roots) {
            *label_counts.entry(label).or_default() += 1;
        }
    }
    let mut labels: Vec<(String, usize)> = label_counts.into_iter().collect();
    labels.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    labels.truncate(MAX_SORT_LABELS);

    Candidate {
        dir: dir.to_string(),
        keepers: Vec::new(),
        action: Action::Sort {
            already_in_canon: already,
            already_bytes,
            labels,
        },
        files: content.len(),
        bytes: content.iter().map(|f| f.size).sum(),
    }
}

/// `rel` with ` (from <name>)` inserted before the extension, made unique among `taken` and
/// whatever `exists` says is already in the destination. Shared by the planner (which looks
/// in its index) and by apply (which looks on disk), so both choose the same names.
pub(crate) fn suffixed_rel(
    rel: &str,
    from_name: &str,
    taken: &mut HashSet<String>,
    exists: impl Fn(&str) -> bool,
) -> String {
    let (folder, file) = match rel.rfind(SEP) {
        Some(i) => (&rel[..=i], &rel[i + SEP.len_utf8()..]),
        None => ("", rel),
    };
    let (stem, ext) = match file.rfind('.') {
        Some(i) if i > 0 => (&file[..i], &file[i..]),
        _ => (file, ""),
    };
    for n in 0.. {
        let name = if n == 0 {
            format!("{stem} (from {from_name}){ext}")
        } else {
            format!("{stem} (from {from_name} {n}){ext}")
        };
        let candidate = format!("{folder}{name}");
        if !taken.contains(&candidate) && !exists(&candidate) {
            taken.insert(candidate.clone());
            return candidate;
        }
    }
    unreachable!()
}

/// Propose merging the documents/media directory `dir` into a better-placed directory that
/// already holds most of it at the same relative paths. Returns the destination and either a
/// plain delete (everything is already there) or the merge to perform.
fn find_merge(
    index: &Index,
    dir: &str,
    range: Range<usize>,
    canon: Option<&str>,
) -> Option<(Vec<String>, Action)> {
    let files: Vec<&File> = substantive(&index.files[range]);
    if files.len() < MIN_MERGE_FILES {
        return None;
    }
    let prefix_len = dir.len() + SEP.len_utf8();

    // Every location of a file's content votes for the directory that would line up with
    // `dir` if the file sits at the same relative path there.
    let vote = |sample: &[&File]| -> HashMap<&str, usize> {
        let mut votes: HashMap<&str, usize> = HashMap::new();
        for f in sample {
            let rel = &f.path[prefix_len..];
            for &li in index.locations[f.hash as usize].iter().take(MAX_LOCATIONS) {
                let loc = index.files[li as usize].path.as_str();
                let Some(candidate) = loc
                    .strip_suffix(rel)
                    .and_then(|before| before.strip_suffix(SEP))
                else {
                    continue;
                };
                if !overlaps(candidate, dir) {
                    *votes.entry(candidate).or_default() += 1;
                }
            }
        }
        votes
    };

    let step = (files.len() / MERGE_SAMPLE).max(1);
    let sample: Vec<&File> = files.iter().step_by(step).take(MERGE_SAMPLE).copied().collect();
    let sample_votes = vote(&sample);
    let mut promising: Vec<(&str, usize)> = sample_votes
        .into_iter()
        .filter(|&(c, v)| {
            v as f64 >= 0.5 * MIN_MERGE_IDENTICAL * sample.len() as f64
                && keep_rank(canon, c) < keep_rank(canon, dir)
        })
        .collect();
    promising.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));

    let from_name = dir.rsplit(SEP).next().unwrap_or(dir);
    for (into, _) in promising.into_iter().take(3) {
        if !index.is_dir(into) || !classify::is_bag(paths_of(&index.files[index.range(into)])) {
            continue;
        }

        let under_into = |hash: u32| {
            index.locations[hash as usize]
                .iter()
                .any(|&li| is_under(&index.files[li as usize].path, into))
        };

        let mut identical = 0usize;
        let mut conflicts = 0usize;
        let mut already_present = 0usize;
        let mut plain: Vec<&File> = Vec::new();
        let mut clashing: Vec<&File> = Vec::new();
        for f in &files {
            let rel = &f.path[prefix_len..];
            match index.find(&format!("{into}{SEP}{rel}")) {
                Some(other) if other.hash == f.hash => identical += 1,
                Some(_) => {
                    conflicts += 1;
                    if under_into(f.hash) {
                        already_present += 1;
                    } else {
                        clashing.push(f);
                    }
                }
                None => {
                    if under_into(f.hash) {
                        already_present += 1;
                    } else {
                        plain.push(f);
                    }
                }
            }
        }

        let total = files.len() as f64;
        if (identical as f64) < MIN_MERGE_IDENTICAL * total
            || conflicts as f64 > MAX_MERGE_CONFLICTS * total
        {
            continue;
        }

        // What is added must suit where it goes: a spreadsheet or a folder of scripts does not
        // belong in a tree of photos. (Where `into` is a mixture, anything may be added.)
        if !plain.is_empty() || !clashing.is_empty() {
            let into_files = &index.files[index.range(into)];
            if let Some(kind) = classify::dominant_class(paths_of(into_files)) {
                if plain.iter().chain(clashing.iter()).any(|f| classify::classify(&f.path) != kind) {
                    continue;
                }
            }
        }

        if plain.is_empty() && clashing.is_empty() && already_present == 0 {
            return Some((
                vec![into.to_string()],
                Action::Delete(DeleteKind::Subset),
            ));
        }

        let mut taken: HashSet<String> = plain.iter().map(|f| f.path[prefix_len..].to_string()).collect();
        let mut adds: Vec<Add> = plain
            .iter()
            .map(|f| {
                let rel = f.path[prefix_len..].to_string();
                Add {
                    dest_rel: rel.clone(),
                    rel,
                }
            })
            .collect();
        for f in &clashing {
            let rel = f.path[prefix_len..].to_string();
            let dest_rel = suffixed_rel(&rel, from_name, &mut taken, |candidate| {
                index.find(&format!("{into}{SEP}{candidate}")).is_some()
            });
            adds.push(Add { rel, dest_rel });
        }
        adds.sort_by(|a, b| a.rel.cmp(&b.rel));
        let add_bytes = plain.iter().chain(clashing.iter()).map(|f| f.size).sum();
        return Some((
            vec![into.to_string()],
            Action::Merge {
                adds,
                already_present: already_present + identical,
                add_bytes,
            },
        ));
    }
    None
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
    let rows: Vec<FileRow> = rows
        .into_iter()
        .filter(|r| !crate::file_system::in_quarantine(Path::new(&r.path)))
        .collect();
    // Junk takes no part in comparisons: it can never be the surviving copy of anything.
    let (rows, mut junk) = split_junk(rows, roots);
    let index = Index::new(rows, roots);
    let projects = find_project_roots(&index);
    // Only directories that are not plain photo/document folders need protecting: files in
    // those are independent, and merging never overwrites.
    let families: Vec<Family> = find_families(&index)
        .into_iter()
        .filter_map(|mut family| {
            family
                .members
                .retain(|m| !classify::is_bag(paths_of(&index.files[index.range(m)])));
            (family.members.len() >= 2).then_some(family)
        })
        .collect();

    let mut protected = PathSet::default();
    for family in &families {
        for member in &family.members {
            protected.insert(member);
        }
    }

    let mut candidates = find_candidates(&index, &protected, &projects, canon);
    // If `into` could simply be deleted because `from` already holds all of it, merging
    // `from` into `into` would only copy files for no reason: drop that merge.
    let deletable: HashMap<&str, &Vec<String>> = candidates
        .iter()
        .filter(|c| matches!(c.action, Action::Delete(_)))
        .map(|c| (c.dir.as_str(), &c.keepers))
        .collect();
    let pointless: HashSet<String> = candidates
        .iter()
        .filter(|c| matches!(c.action, Action::Merge { .. }))
        .filter(|c| {
            c.keepers
                .iter()
                .any(|into| deletable.get(into.as_str()).is_some_and(|keepers| keepers.contains(&c.dir)))
        })
        .map(|c| c.dir.clone())
        .collect();
    candidates.retain(|c| !(matches!(c.action, Action::Merge { .. }) && pointless.contains(&c.dir)));
    // Biggest first; among equals, the copy that is least worth keeping goes first.
    candidates.sort_by(|a, b| {
        b.bytes
            .cmp(&a.bytes)
            .then_with(|| keep_rank(canon, &b.dir).cmp(&keep_rank(canon, &a.dir)))
    });

    // Greedy resolution: an entry is accepted only if it touches neither a tree already
    // scheduled for removal nor a tree already promised as a keeper or merge destination.
    let in_canon = |p: &str| canon.is_some_and(|c| p == c || is_under(p, c));
    // Trees that may themselves be removed make poor keepers: choosing one pins it in place
    // and leaves an extra copy somewhere else.
    let mut removable = PathSet::default();
    for cand in &candidates {
        removable.insert(&cand.dir);
    }
    let mut deleted = PathSet::default();
    let mut sorted = PathSet::default();
    let mut kept = PathSet::default();
    let mut deletes = Vec::new();
    let mut merges = Vec::new();
    let mut sorts = Vec::new();
    for cand in candidates {
        if deleted.overlaps(&cand.dir) || sorted.overlaps(&cand.dir) || kept.overlaps(&cand.dir) {
            continue;
        }
        if let Action::Sort {
            already_in_canon,
            already_bytes,
            labels,
        } = cand.action
        {
            // Photos are moved out of the folder; it must not be anything another entry keeps.
            let Some(canon) = canon else { continue };
            sorted.insert(&cand.dir);
            sorts.push(Sort {
                from: cand.dir.clone(),
                into: photos_root(canon),
                canon: canon.to_string(),
                files: cand.files,
                bytes: cand.bytes,
                already_in_canon,
                already_bytes,
                labels,
            });
            continue;
        }
        let usable = |k: &&String| !deleted.overlaps(k) && !sorted.overlaps(k);
        // Reusing a tree that is already protected pins nothing new; after that prefer trees
        // that are not themselves up for removal.
        let Some(keep) = cand
            .keepers
            .iter()
            .filter(usable)
            .find(|k| kept.has_ancestor_or_self(k))
            .or_else(|| cand.keepers.iter().filter(usable).find(|k| !removable.overlaps(k)))
            .or_else(|| cand.keepers.iter().find(usable))
        else {
            continue;
        };
        deleted.insert(&cand.dir);
        kept.insert(keep);
        let dropped_label = dropped_label(&cand.dir, keep, roots);
        match cand.action {
            Action::Delete(kind) => deletes.push(Delete {
                src: cand.dir.clone(),
                keep: keep.clone(),
                other_keepers: cand
                    .keepers
                    .iter()
                    .filter(|k| *k != keep && !deleted.overlaps(k) && !sorted.overlaps(k))
                    .cloned()
                    .collect(),
                kind,
                files: cand.files,
                bytes: cand.bytes,
                keep_under_canon: in_canon(keep),
                dropped_label,
            }),
            Action::Merge {
                adds,
                already_present,
                add_bytes,
            } => merges.push(Merge {
                from: cand.dir.clone(),
                into: keep.clone(),
                adds,
                already_present,
                files: cand.files,
                bytes: cand.bytes,
                add_bytes,
                delete_source: true,
                conflicts: ConflictMode::KeepBoth,
                into_under_canon: in_canon(keep),
                dropped_label,
            }),
            // handled above, before a keeper is chosen
            Action::Sort { .. } => continue,
        }
    }

    // Junk already inside a removed tree is covered by that removal; junk under canon stays.
    // (Junk inside a folder being sorted stays too: sorting moves photos, not the junk.)
    junk.retain(|j| {
        !deleted.has_ancestor_or_self(&j.path)
            && !canon.is_some_and(|c| overlaps(c, &j.path))
            && !j.path.contains(['\n', '\r'])
    });
    junk.sort_by(|a, b| b.bytes.cmp(&a.bytes).then_with(|| a.path.cmp(&b.path)));

    // For the duplicate statistics, the photos in sorted folders count as moved away.
    let mut gone = deleted.clone();
    for sort in &sorts {
        gone.insert(&sort.from);
    }
    let (classes, reviews) = summarize(&index, &gone);
    Plan {
        deletes,
        merges,
        junk,
        sorts,
        families,
        reviews,
        classes,
    }
}

/// Take junk folders (see [`classify::junk_kind`]) out of `rows`. Returns the remaining rows
/// and one entry per outermost junk folder.
fn split_junk(rows: Vec<FileRow>, roots: &[String]) -> (Vec<FileRow>, Vec<Junk>) {
    let roots: Vec<&str> = roots.iter().map(|r| r.trim_end_matches(SEP)).collect();
    let mut kept: Vec<FileRow> = Vec::new();
    let mut found: BTreeMap<String, (JunkKind, Vec<(String, u64)>)> = BTreeMap::new();
    for row in rows {
        let Some(root) = roots.iter().find(|r| is_under(&row.path, r)) else {
            continue;
        };
        match junk_folder(&row.path, root) {
            Some((folder, kind)) => found
                .entry(folder)
                .or_insert_with(|| (kind, Vec::new()))
                .1
                .push((row.hash, row.size)),
            None => kept.push(row),
        }
    }

    let known: HashSet<&str> = kept.iter().map(|r| r.hash.as_str()).collect();
    let junk = found
        .into_iter()
        .map(|(path, (kind, files))| Junk {
            path,
            kind,
            files: files.len(),
            bytes: files.iter().map(|f| f.1).sum(),
            unique_bytes: files
                .iter()
                .filter(|(hash, _)| !known.contains(hash.as_str()))
                .map(|f| f.1)
                .sum(),
        })
        .collect();
    (kept, junk)
}

/// The outermost junk folder `path` sits in below `root`, if any.
pub(crate) fn junk_folder(path: &str, root: &str) -> Option<(String, JunkKind)> {
    let relative = &path[root.len() + SEP.len_utf8()..];
    let parts: Vec<&str> = relative.split(SEP).collect();
    let mut previous = root.rsplit(SEP).next();
    let mut end = root.len();
    // every component but the last is a folder
    for part in &parts[..parts.len() - 1] {
        end += SEP.len_utf8() + part.len();
        if let Some(kind) = classify::junk_kind(part, previous) {
            return Some((path[..end].to_string(), kind));
        }
        previous = Some(part);
    }
    None
}

/// Folders that are the root of a source project: they hold a build or project file, or a
/// `.git` folder. Nothing inside one is ever proposed on its own, because a copy of
/// `vendor/gems` elsewhere does not make it safe to take it out of this project.
fn find_project_roots(index: &Index) -> PathSet {
    let git = format!("{SEP}.git{SEP}");
    let mut roots = PathSet::default();
    for f in &index.files {
        if classify::is_project_marker(&f.path) {
            if let Some(dir) = parent(&f.path) {
                roots.insert(dir);
            }
        } else if let Some(i) = f.path.find(&git) {
            roots.insert(&f.path[..i]);
        }
    }
    roots
}

/// A descriptive folder name on `src` that disappears because `keep` carries none.
fn dropped_label(src: &str, keep: &str, roots: &[String]) -> Option<String> {
    let label = labels::label_for_dir(src, roots)?;
    labels::label_for_dir(keep, roots).is_none().then_some(label)
}

/// Per-class totals, and the largest duplicates that remain after the plan.
/// `removed` holds every directory the plan removes (deleted or merged-away).
fn summarize(index: &Index, removed: &PathSet) -> (Vec<ClassRow>, Vec<Review>) {
    let mut rows: BTreeMap<FileClass, ClassRow> = FileClass::ALL
        .iter()
        .map(|&class| {
            (
                class,
                ClassRow {
                    class,
                    files: 0,
                    bytes: 0,
                    extra_bytes: 0,
                    removed_bytes: 0,
                },
            )
        })
        .collect();
    for f in &index.files {
        let row = rows.get_mut(&classify::classify(&f.path)).expect("all classes present");
        row.files += 1;
        row.bytes += f.size;
    }

    let mut leftovers: Vec<(u64, u64, Vec<&str>)> = Vec::new();
    for locations in &index.locations {
        let Some(&first) = locations.first() else {
            continue;
        };
        let first = &index.files[first as usize];
        let copies = locations.len();
        let remaining: Vec<&str> = locations
            .iter()
            .map(|&li| index.files[li as usize].path.as_str())
            .filter(|p| !parent(p).is_some_and(|d| removed.has_ancestor_or_self(d)))
            .collect();
        // A merge copies a lone survivor of removed folders into its destination.
        let remaining_count = remaining.len().max(1);
        let extra = (copies as u64 - 1) * first.size;
        let remaining_extra = (remaining_count as u64 - 1) * first.size;

        let row = rows.get_mut(&classify::classify(&first.path)).expect("all classes present");
        row.extra_bytes += extra;
        row.removed_bytes += extra.saturating_sub(remaining_extra);

        if remaining_extra >= MIN_REVIEW_BYTES {
            leftovers.push((remaining_extra, first.size, remaining));
        }
    }

    leftovers.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.2.cmp(&b.2)));
    let reviews = leftovers
        .into_iter()
        .take(MAX_REVIEWS)
        .map(|(wasted, size, paths)| Review {
            note: format!(
                "{} copies of a {} file remain; the extra copies waste {}",
                paths.len(),
                fmt_bytes(size),
                fmt_bytes(wasted)
            ),
            files: paths.iter().take(MAX_REVIEW_PATHS).map(|p| p.to_string()).collect(),
        })
        .collect();

    (rows.into_values().collect(), reviews)
}

// ---------------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------------

/// Plan files always end in `.plan` (which is git-ignored, so a plan is never committed by
/// accident). The name given on the command line is without it; the extension is appended
/// unless the name already ends with it.
pub fn plan_file_name(name: &str) -> std::result::Result<std::path::PathBuf, String> {
    if name.is_empty() {
        return Err("the plan name must not be empty".to_string());
    }
    if name.ends_with(".plan") {
        Ok(name.into())
    } else {
        Ok(format!("{name}.plan").into())
    }
}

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
    let _ = writeln!(out, "#   MERGE   files only in from: are moved (same disk) or copied into into: (never overwriting), then from: is removed.");
    let _ = writeln!(out, "#           Set delete-source: no to keep from: after the copy.");
    let _ = writeln!(out, "#           conflicts: keep-both adds a clashing file as 'name (from <folder>).ext'; conflicts: newest");
    let _ = writeln!(out, "#           keeps whichever is modified later at that path and quarantines the other.");
    let _ = writeln!(out, "#   FAMILY  dirs that look like versions of one thing; nothing inside is touched.");
    let _ = writeln!(out, "#   JUNK    path: is regenerable or system clutter (apps, previews, recycle bins); removed outright.");
    let _ = writeln!(out, "#           Unlike the others, no other copy is kept; the evidence says how much exists nowhere else.");
    let _ = writeln!(out, "#   SORT    the photos in from: are filed into dated folders under into: (like --sort-photos --labels),");
    let _ = writeln!(out, "#           keeping a folder name worth keeping as a label; copies already under canon are removed from here.");
    let _ = writeln!(out, "#   ROOT    a folder that was scanned. Everything --apply removes is moved into dedup_quarantine inside the");
    let _ = writeln!(out, "#           ROOT it was under (same disk, so never a slow copy); --purge deletes instead. Don't edit these.");
    let _ = writeln!(out, "#   REVIEW  duplicates this plan does not handle; informational only.");
    let _ = writeln!(out, "#");
    let _ = writeln!(
        out,
        "# Summary: {} DELETE, {} MERGE, {} JUNK and {} SORT entries reclaiming {}; {} FAMILY groups protected.",
        plan.deletes.len(),
        plan.merges.len(),
        plan.junk.len(),
        plan.sorts.len(),
        fmt_bytes(plan.reclaimable_bytes()),
        plan.families.len()
    );
    let _ = writeln!(out, "#");
    let _ = writeln!(out, "# What the plan covers (sizes count every copy):");
    let _ = writeln!(
        out,
        "#   {:<36} {:>10} {:>14} {:>12} {:>16}",
        "", "total", "extra copies", "removed", "still duplicated"
    );
    for row in &plan.classes {
        let _ = writeln!(
            out,
            "#   {:<36} {:>10} {:>14} {:>12} {:>16}",
            row.class.name(),
            fmt_bytes(row.bytes),
            fmt_bytes(row.extra_bytes),
            fmt_bytes(row.removed_bytes),
            fmt_bytes(row.extra_bytes.saturating_sub(row.removed_bytes))
        );
    }
    if !plan.junk.is_empty() {
        let bytes: u64 = plan.junk.iter().map(|j| j.bytes).sum();
        let unique: u64 = plan.junk.iter().map(|j| j.unique_bytes).sum();
        let _ = writeln!(
            out,
            "#   (junk, excluded from the table: {} in {} folders, {} of it exists nowhere else)",
            fmt_bytes(bytes),
            plan.junk.len(),
            fmt_bytes(unique)
        );
    }

    let _ = writeln!(out, "\n# ===================== ROOT =====================");
    for root in roots {
        let _ = writeln!(out, "\nROOT");
        let _ = writeln!(out, "  path: {}", root.trim_end_matches(SEP));
    }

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
            DeleteKind::Subset => {
                let _ = writeln!(
                    out,
                    "  # every file is at the same relative path with identical content in keep, which has more files"
                );
            }
        }
        if d.keep_under_canon {
            let _ = writeln!(out, "  # keep is under --canon");
        }
        if let Some(label) = &d.dropped_label {
            let _ = writeln!(out, "  # note: src folder name \"{label}\" is not carried by keep");
        }
        for other in &d.other_keepers {
            let _ = writeln!(out, "  # alternative keeper: {other}");
        }
    }

    let _ = writeln!(out, "\n# ===================== MERGE =====================");
    for m in &plan.merges {
        let _ = writeln!(out, "\nMERGE");
        let _ = writeln!(out, "  from: {}", m.from);
        let _ = writeln!(out, "  into: {}", m.into);
        let _ = writeln!(out, "  delete-source: {}", if m.delete_source { "yes" } else { "no" });
        let _ = writeln!(out, "  conflicts: {}", m.conflicts.name());
        let renamed = m.adds.iter().filter(|a| a.rel != a.dest_rel).count();
        let _ = writeln!(
            out,
            "  # {} files ({}) in from; {} already in into, {} to copy ({}), {} of those renamed because a different file has the same name",
            m.files,
            fmt_bytes(m.bytes),
            m.already_present,
            m.adds.len(),
            fmt_bytes(m.add_bytes),
            renamed
        );
        if m.into_under_canon {
            let _ = writeln!(out, "  # into is under --canon");
        }
        if let Some(label) = &m.dropped_label {
            let _ = writeln!(out, "  # note: from folder name \"{label}\" is not carried by into");
        }
        for add in m.adds.iter().take(MAX_LISTED_ADDS) {
            if add.rel == add.dest_rel {
                let _ = writeln!(out, "  # add: {}", add.rel);
            } else {
                let _ = writeln!(out, "  # add: {}  ->  {}", add.rel, add.dest_rel);
            }
        }
        if m.adds.len() > MAX_LISTED_ADDS {
            let _ = writeln!(out, "  # ... and {} more", m.adds.len() - MAX_LISTED_ADDS);
        }
    }

    let _ = writeln!(out, "\n# ===================== JUNK =====================");
    for j in &plan.junk {
        let _ = writeln!(out, "\nJUNK");
        let _ = writeln!(out, "  path: {}", j.path);
        let _ = writeln!(out, "  # {}: {} files, {}", j.kind.name(), j.files, fmt_bytes(j.bytes));
        if j.unique_bytes == 0 {
            let _ = writeln!(out, "  # all of this content also exists outside junk folders");
        } else {
            let _ = writeln!(
                out,
                "  # {} of this exists nowhere else outside junk folders",
                fmt_bytes(j.unique_bytes)
            );
        }
    }

    let _ = writeln!(out, "\n# ===================== SORT =====================");
    for s in &plan.sorts {
        let _ = writeln!(out, "\nSORT");
        let _ = writeln!(out, "  from:  {}", s.from);
        let _ = writeln!(out, "  into:  {}", s.into);
        let _ = writeln!(out, "  canon: {}", s.canon);
        let _ = writeln!(out, "  # {} photos/videos, {}", s.files, fmt_bytes(s.bytes));
        let _ = writeln!(
            out,
            "  # {} ({}) already exist under canon and are removed from here; the other {} are moved into dated folders",
            s.already_in_canon,
            fmt_bytes(s.already_bytes),
            s.files - s.already_in_canon
        );
        if s.labels.is_empty() {
            let _ = writeln!(out, "  # no folder name worth keeping as a label");
        } else {
            let labels: Vec<String> = s.labels.iter().map(|(l, n)| format!("{l} ({n})")).collect();
            let _ = writeln!(out, "  # labels: {}", labels.join(", "));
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

    let _ = writeln!(out, "\n# ===================== REVIEW =====================");
    let _ = writeln!(out, "# Large duplicates that remain after this plan (nothing here is acted on).");
    for review in &plan.reviews {
        let _ = writeln!(out, "\nREVIEW");
        let _ = writeln!(out, "  # {}", review.note);
        for file in &review.files {
            let _ = writeln!(out, "  file: {file}");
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

    fn big_photo_folder_fixture(stray_is_covered: bool) -> Vec<FileRow> {
        let mut items: Vec<(String, String)> = Vec::new();
        for i in 0..200 {
            items.push((format!("export/IMG_{i}.jpg"), format!("h{i}")));
            items.push((format!("zoriginals/2010/IMG_{i}.jpg"), format!("h{i}")));
        }
        items.push(("export/DSCN3891[1].".to_string(), "stray".to_string()));
        if stray_is_covered {
            items.push(("zoriginals/2010/DSCN3891.jpg".to_string(), "stray".to_string()));
        }
        // makes zoriginals/2010 strictly bigger than export, so it is the one that stays
        items.push(("zoriginals/2010/extra.jpg".to_string(), "extra".to_string()));
        let borrowed: Vec<(&str, &str, u64)> = items.iter().map(|(a, b)| (a.as_str(), b.as_str(), 10)).collect();
        rows(&borrowed)
    }

    #[test]
    fn a_few_unrecognised_files_do_not_stop_a_photo_folder_being_covered() {
        let data = big_photo_folder_fixture(true);
        let plan = build_plan(data.clone(), &root(), None);
        assert_eq!(deleted(&plan), vec![p("export")]);
        assert_eq!(plan.deletes[0].kind, DeleteKind::CoveredCollection);
        assert_plan_is_safe(&data, &plan);
    }

    #[test]
    fn an_unrecognised_file_whose_content_is_not_covered_is_merged_not_deleted() {
        let plan = build_plan(big_photo_folder_fixture(false), &root(), None);
        // neither folder covers the other, so nothing is deleted outright; one is merged into
        // the other, which copies the one file it lacks
        assert!(plan.deletes.is_empty());
        assert_eq!(plan.merges.len(), 1, "{:?}", plan.merges.len());
        assert_eq!(plan.merges[0].adds.len(), 1);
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
    fn sibling_profiles_with_even_a_few_scripts_are_all_protected_alike() {
        // saved-game profiles: data files plus a few scripts. However few scripts a profile
        // has, it is one thing, so none of the profiles is merged into another.
        let mut items: Vec<(String, String, u64)> = Vec::new();
        for (n, scripts) in [(1, 1), (2, 1), (3, 3), (4, 1)] {
            for f in 0..30 {
                items.push((format!("games/Profile{n}/d{f}.sav"), format!("same{f}"), 10));
            }
            for s in 0..scripts {
                items.push((format!("games/Profile{n}/s{s}.lua"), format!("lua{s}"), 10));
            }
            // each profile differs from the others in one file
            items.push((format!("games/Profile{n}/own.sav"), format!("own{n}"), 10));
        }
        let borrowed: Vec<(&str, &str, u64)> = items.iter().map(|(a, b, c)| (a.as_str(), b.as_str(), *c)).collect();

        let plan = build_plan(rows(&borrowed), &root(), None);

        assert_eq!(plan.families.len(), 1);
        assert_eq!(plan.families[0].members.len(), 4);
        assert!(plan.merges.is_empty() && plan.deletes.is_empty());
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

    /// Independent safety check, deliberately written without the planner's index: replays
    /// the whole plan against the rows and verifies that nothing can be lost.
    fn assert_plan_is_safe(rows: &[FileRow], plan: &Plan) {
        // junk takes no part in comparisons, so look at the rows with junk folders removed
        let in_junk = |path: &str| {
            let parts: Vec<&str> = path.split(SEP).collect();
            parts[..parts.len() - 1]
                .iter()
                .enumerate()
                .any(|(i, part)| classify::junk_kind(part, i.checked_sub(1).map(|j| parts[j])).is_some())
        };
        let all_rows = rows;
        let rows: Vec<FileRow> = all_rows.iter().filter(|r| !in_junk(&r.path)).cloned().collect();
        let rows = &rows[..];
        let under = |dir: &str| -> Vec<&FileRow> {
            let prefix = format!("{dir}{SEP}");
            rows.iter().filter(|r| r.path.starts_with(&prefix)).collect()
        };
        let hash_at = |path: &str| rows.iter().find(|r| r.path == path).map(|r| r.hash.as_str());
        let rel = |dir: &str, r: &FileRow| r.path[dir.len() + SEP.len_utf8()..].to_string();
        let is_content = |r: &FileRow| !classify::is_neutral(&r.path);
        let paths = |files: &[&FileRow]| files.iter().map(|r| r.path.clone()).collect::<Vec<_>>();

        let mut removed: Vec<&str> = Vec::new();
        let mut protected_by_plan: Vec<&str> = Vec::new();

        for d in &plan.deletes {
            let src = under(&d.src);
            let keep = under(&d.keep);
            let same_place = |r: &FileRow| {
                hash_at(&format!("{}{SEP}{}", d.keep, rel(&d.src, r))) == Some(r.hash.as_str())
            };
            let keep_hashes: HashSet<&str> = keep.iter().map(|r| r.hash.as_str()).collect();
            let ok = match d.kind {
                DeleteKind::ExactCopy => {
                    src.len() == keep.len() && src.iter().all(|r| same_place(r))
                }
                DeleteKind::Subset => {
                    src.iter().filter(|r| is_content(r)).all(|r| same_place(r))
                        && classify::is_bag(paths(&src).iter().map(String::as_str))
                }
                DeleteKind::CoveredCollection => {
                    src.iter().filter(|r| is_content(r)).all(|r| keep_hashes.contains(r.hash.as_str()))
                        && classify::is_mostly_media(paths(&src).iter().map(String::as_str))
                }
            };
            assert!(ok, "unsafe {:?} delete of {}", d.kind, d.src);
            removed.push(&d.src);
            protected_by_plan.push(&d.keep);
        }

        for m in &plan.merges {
            let src = under(&m.from);
            let into = under(&m.into);
            let into_hashes: HashSet<&str> = into.iter().map(|r| r.hash.as_str()).collect();
            let added: HashSet<String> = m.adds.iter().map(|a| a.rel.clone()).collect();
            assert!(
                classify::is_bag(paths(&src).iter().map(String::as_str))
                    && classify::is_bag(paths(&into).iter().map(String::as_str)),
                "merge touches a folder that is not photos/documents: {}",
                m.from
            );
            for r in src.iter().filter(|r| is_content(r)) {
                assert!(
                    into_hashes.contains(r.hash.as_str()) || added.contains(&rel(&m.from, r)),
                    "merge of {} would lose {}",
                    m.from,
                    r.path
                );
            }
            let mut landing: HashSet<&str> = HashSet::new();
            for a in &m.adds {
                assert!(
                    hash_at(&format!("{}{SEP}{}", m.into, a.dest_rel)).is_none(),
                    "merge would overwrite {}",
                    a.dest_rel
                );
                assert!(landing.insert(&a.dest_rel), "two files land on {}", a.dest_rel);
            }
            if m.delete_source {
                removed.push(&m.from);
            }
            protected_by_plan.push(&m.into);
        }

        for (i, a) in removed.iter().enumerate() {
            for b in &removed[i + 1..] {
                assert!(!overlaps(a, b), "{a} and {b} are both removed but overlap");
            }
            for k in &protected_by_plan {
                assert!(!overlaps(a, k), "{a} is removed but is or contains keeper {k}");
            }
            for family in &plan.families {
                for member in &family.members {
                    assert!(
                        *a != member && !is_under(a, member),
                        "{a} is inside protected family member {member}"
                    );
                }
            }
        }

        // sorted folders: the "already under canon" claim must be true, and nothing else in
        // the plan may remove or rely on the folder the photos are moved out of
        for s in &plan.sorts {
            let from_files = under(&s.from);
            let canon_hashes: HashSet<&str> = under(&s.canon)
                .iter()
                .filter(|r| !is_under(&r.path, &s.from))
                .map(|r| r.hash.as_str())
                .collect();
            let content: Vec<&&FileRow> = from_files.iter().filter(|r| is_content(r)).collect();
            let already = content.iter().filter(|r| canon_hashes.contains(r.hash.as_str())).count();
            assert_eq!(already, s.already_in_canon, "wrong already-in-canon count for {}", s.from);
            assert_eq!(s.into, format!("{}{SEP}photos", s.canon));
            assert!(!overlaps(&s.from, &s.canon), "{} must be outside canon", s.from);
            for a in &removed {
                assert!(!overlaps(&s.from, a), "sort of {} overlaps removed {a}", s.from);
            }
            for k in &protected_by_plan {
                assert!(!overlaps(&s.from, k), "sort of {} overlaps keeper {k}", s.from);
            }
        }

        // junk is removed outright: it must not overlap anything else the plan removes
        let junk_dirs: Vec<&str> = plan.junk.iter().map(|j| j.path.as_str()).collect();
        for j in &junk_dirs {
            for a in &removed {
                assert!(!overlaps(j, a), "junk {j} overlaps removed {a}");
            }
        }

        // replay: every distinct content must still exist after the removals and copies
        // (content that lives only in junk folders is the one intended exception)
        let mut surviving: HashSet<&str> = rows
            .iter()
            .filter(|r| !removed.iter().chain(junk_dirs.iter()).any(|d| is_under(&r.path, d)))
            .map(|r| r.hash.as_str())
            .collect();
        for m in &plan.merges {
            for a in &m.adds {
                if let Some(hash) = hash_at(&format!("{}{SEP}{}", m.from, a.rel)) {
                    surviving.insert(hash);
                }
            }
        }
        for r in rows
            .iter()
            .filter(|r| is_content(r) && !junk_dirs.iter().any(|j| is_under(&r.path, j)))
        {
            assert!(surviving.contains(r.hash.as_str()), "{} would be lost", r.path);
        }
    }

    fn rows_from(items: &[(&str, &str)]) -> Vec<FileRow> {
        let borrowed: Vec<(&str, &str, u64)> = items.iter().map(|&(a, b)| (a, b, 10)).collect();
        rows(&borrowed)
    }

    const PHOTO: u64 = 5_000_000;

    fn photo_rows(items: &[(&str, &str)]) -> Vec<FileRow> {
        let borrowed: Vec<(&str, &str, u64)> = items.iter().map(|&(a, b)| (a, b, PHOTO)).collect();
        rows(&borrowed)
    }

    #[test]
    fn with_a_canon_photo_folders_are_sorted_into_canon_photos_not_deleted() {
        let data = photo_rows(&[
            ("a/Maine Vacation/IMG_1.jpg", "h1"),
            ("a/Maine Vacation/IMG_2.jpg", "h2"),
            ("a/Maine Vacation/IMG_3.jpg", "h3"),
            ("a/readme.bin", "r"),
            // an identical copy elsewhere, and one of the photos already in canon's tree
            ("b/trip/IMG_1.jpg", "h1"),
            ("b/trip/IMG_2.jpg", "h2"),
            ("b/trip/IMG_3.jpg", "h3"),
            ("b/readme.bin", "r2"),
            ("canon/photos/2010/2010-07/2010-07-14/IMG_1.jpg", "h1"),
            ("canon/notes.txt", "n"),
        ]);

        let plan = build_plan(data.clone(), &root(), Some(&p("canon")));

        assert!(plan.deletes.is_empty() && plan.merges.is_empty(), "{:?}", plan.deletes);
        let mut froms: Vec<&str> = plan.sorts.iter().map(|s| s.from.as_str()).collect();
        froms.sort();
        assert_eq!(froms, vec![p("a/Maine Vacation"), p("b/trip")]);
        let maine = plan.sorts.iter().find(|s| s.from.ends_with("Maine Vacation")).unwrap();
        assert_eq!(maine.into, p("canon/photos"));
        assert_eq!(maine.canon, p("canon"));
        assert_eq!((maine.files, maine.already_in_canon), (3, 1));
        assert_eq!(maine.labels, vec![("maine_vacation".to_string(), 3)]);
        // the planner never touches what is under canon
        assert!(plan.sorts.iter().all(|s| !s.from.starts_with(&p("canon"))));
        assert_plan_is_safe(&data, &plan);
    }

    #[test]
    fn the_event_folder_itself_supplies_the_label() {
        let plan = build_plan(
            photo_rows(&[
                ("old/Megan's birthday/IMG_1.jpg", "h1"),
                ("old/Megan's birthday/IMG_2.jpg", "h2"),
                ("old/Megan's birthday/IMG_3.jpg", "h3"),
                ("old/other.bin", "o"),
                ("canon/x.txt", "x"),
            ]),
            &root(),
            Some(&p("canon")),
        );
        assert_eq!(plan.sorts.len(), 1);
        assert_eq!(plan.sorts[0].labels, vec![("megans_birthday".to_string(), 3)]);
    }

    #[test]
    fn without_a_canon_nothing_is_sorted_and_photo_folders_are_deleted_as_before() {
        let plan = build_plan(
            photo_rows(&[
                ("a/trip/IMG_1.jpg", "h1"),
                ("a/trip/IMG_2.jpg", "h2"),
                ("a/trip/IMG_3.jpg", "h3"),
                ("b/trip/IMG_1.jpg", "h1"),
                ("b/trip/IMG_2.jpg", "h2"),
                ("b/trip/IMG_3.jpg", "h3"),
            ]),
            &root(),
            None,
        );
        assert!(plan.sorts.is_empty());
        assert_eq!(plan.deletes.len(), 1);
    }

    #[test]
    fn only_folders_that_look_like_camera_photos_are_sorted() {
        let small: Vec<(&str, &str, u64)> = vec![
            // web graphics: tiny
            ("site/icons/a.png", "i1", 4_000),
            ("site/icons/b.png", "i2", 4_000),
            ("site/icons/c.png", "i3", 4_000),
            ("site/readme.bin", "r", 10),
        ];
        let mut data = rows(&small);
        // music with a cover: not photos
        data.extend(photo_rows(&[
            ("music/album/01.mp3", "m1"),
            ("music/album/02.mp3", "m2"),
            ("music/album/03.mp3", "m3"),
            ("music/album/cover.jpg", "c"),
            // too few files
            ("few/IMG_1.jpg", "f1"),
            ("few/IMG_2.jpg", "f2"),
            ("few/x.bin", "x"),
            ("canon/x.txt", "x2"),
            // film extras: all video
            ("movies/Frozen/videos/a.m4v", "v1"),
            ("movies/Frozen/videos/b.m4v", "v2"),
            ("movies/Frozen/videos/c.m4v", "v3"),
        ]));

        let plan = build_plan(data, &root(), Some(&p("canon")));

        assert!(plan.sorts.is_empty(), "{:?}", plan.sorts);
    }

    #[test]
    fn photos_inside_a_source_project_are_not_sorted_out_of_it() {
        let plan = build_plan(
            photo_rows(&[
                ("work/app/Gemfile", "g"),
                ("work/app/assets/IMG_1.jpg", "h1"),
                ("work/app/assets/IMG_2.jpg", "h2"),
                ("work/app/assets/IMG_3.jpg", "h3"),
                ("canon/x.txt", "x"),
            ]),
            &root(),
            Some(&p("canon")),
        );
        assert!(plan.sorts.is_empty(), "{:?}", plan.sorts);
    }

    #[test]
    fn junk_inside_a_sorted_folder_is_still_listed_and_the_sort_is_rendered() {
        let data = photo_rows(&[
            ("a/trip/IMG_1.jpg", "h1"),
            ("a/trip/IMG_2.jpg", "h2"),
            ("a/trip/IMG_3.jpg", "h3"),
            ("a/trip/.Trashes/gone.jpg", "h9"),
            ("a/other.bin", "o"),
            ("canon/x.txt", "x"),
        ]);

        let plan = build_plan(data.clone(), &root(), Some(&p("canon")));

        assert_eq!(plan.sorts.len(), 1);
        assert_eq!(plan.junk.len(), 1);
        assert!(plan.junk[0].path.starts_with(&plan.sorts[0].from));
        let text = render(&plan, &root());
        assert!(text.contains("\nSORT\n  from:  "), "{text}");
        assert!(text.contains(&format!("  into:  {}", p("canon/photos"))));
        assert!(text.contains(&format!("  canon: {}", p("canon"))));
        assert_plan_is_safe(&data, &plan);
    }

    #[test]
    fn junk_is_proposed_but_never_serves_as_the_surviving_copy() {
        let data = rows_from(&[
            // an ordinary exact-copy pair, with a third copy sitting in the recycle bin
            ("a/pics/1.jpg", "p1"),
            ("b/pics/1.jpg", "p1"),
            ("disk/$RECYCLE.BIN/S-1/1.jpg", "p1"),
            // a photo whose only other copy is in the recycle bin must stay
            ("c/solo.jpg", "solo"),
            ("disk/$RECYCLE.BIN/S-1/solo.jpg", "solo"),
            // something that exists only in the recycle bin
            ("disk/$RECYCLE.BIN/S-1/only.jpg", "only"),
            ("apps/iMovie.app/Contents/MacOS/iMovie", "app1"),
            ("apps/iMovie.app/Contents/Resources/a.nib", "app2"),
        ]);
        let plan = build_plan(data.clone(), &root(), None);

        assert_eq!(plan.deletes.len(), 1, "{:?}", plan.deletes);
        assert!(plan.deletes[0].src == p("a") || plan.deletes[0].src == p("b"));
        assert!(!plan.deletes.iter().any(|d| d.src.contains("solo") || d.keep.contains("RECYCLE")));

        let junk: Vec<(&str, u64)> = plan.junk.iter().map(|j| (j.kind.name(), j.unique_bytes)).collect();
        assert!(junk.contains(&("application bundle (.app)", 20)), "{junk:?}");
        // 1.jpg and solo.jpg exist elsewhere; only.jpg does not
        assert!(junk.contains(&("recycle bin, trash or system folder", 10)), "{junk:?}");
        assert_plan_is_safe(&data, &plan);
    }

    #[test]
    fn only_the_derived_folders_of_an_iphoto_library_are_junk() {
        let plan = build_plan(
            rows_from(&[
                ("lib/iPhoto Library/Originals/o.jpg", "o"),
                ("lib/iPhoto Library/Modified/m.jpg", "m"),
                ("lib/iPhoto Library/Previews/p.jpg", "p"),
                ("lib/iPhoto Library/Data.noindex/2010/d.jpg", "d"),
                ("lib/Reports/Data/report.txt", "r"),
            ]),
            &root(),
            None,
        );
        let mut junk: Vec<String> = plan.junk.iter().map(|j| j.path.clone()).collect();
        junk.sort();
        assert_eq!(
            junk,
            vec![p("lib/iPhoto Library/Data.noindex"), p("lib/iPhoto Library/Previews")]
        );
    }

    #[test]
    fn junk_inside_a_removed_tree_or_under_canon_is_not_listed() {
        let data = rows_from(&[
            ("a/proj/1.txt", "t1"),
            ("a/proj/.Trashes/x", "junk1"),
            ("b/proj/1.txt", "t1"),
            ("b/proj/.Trashes/x", "junk2"),
            ("canon/.Trashes/y", "junk3"),
            ("canon/keep.txt", "k"),
        ]);
        let plan = build_plan(data.clone(), &root(), Some(&p("canon")));
        assert_eq!(plan.deletes.len(), 1);
        // the removed copy's junk goes with it; only the surviving copy's junk is listed
        assert_eq!(plan.junk.len(), 1, "{:?}", plan.junk);
        assert!(plan.junk[0].path.starts_with(&plan.deletes[0].keep));
        assert_plan_is_safe(&data, &plan);
    }

    #[test]
    fn folders_inside_a_project_are_never_removed_on_their_own() {
        let mut items: Vec<(String, String)> = Vec::new();
        let mut add = |path: &str, hash: &str| items.push((path.to_string(), hash.to_string()));
        for project in ["proj_a", "proj_b"] {
            add(&format!("work/{project}/Gemfile"), &format!("gemfile-{project}"));
            add(&format!("work/{project}/app.rb"), &format!("app-{project}"));
            for i in 1..=4 {
                add(&format!("work/{project}/vendor/gems/g{i}.rb"), &format!("gem{i}"));
            }
        }
        // a plain backup of proj_a as a whole is fine to remove
        add("zbackup/proj_a/Gemfile", "gemfile-proj_a");
        add("zbackup/proj_a/app.rb", "app-proj_a");
        for i in 1..=4 {
            add(&format!("zbackup/proj_a/vendor/gems/g{i}.rb"), &format!("gem{i}"));
        }
        let borrowed: Vec<(&str, &str)> = items.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect();
        let data = rows_from(&borrowed);

        let plan = build_plan(data.clone(), &root(), None);

        assert_eq!(deleted(&plan), vec![p("zbackup/proj_a")]);
        assert!(!plan.deletes.iter().any(|d| d.src.contains("vendor")));
        assert_plan_is_safe(&data, &plan);
    }

    #[test]
    fn a_git_folder_marks_a_project_too() {
        let plan = build_plan(
            rows_from(&[
                ("x/proj/.git/HEAD", "head"),
                ("x/proj/src/lib/a.txt", "a"),
                ("x/proj/src/lib/b.txt", "b"),
                ("y/other/lib/a.txt", "a"),
                ("y/other/lib/b.txt", "b"),
            ]),
            &root(),
            None,
        );
        assert!(plan.deletes.iter().all(|d| !d.src.contains("proj")), "{:?}", plan.deletes);
    }

    #[test]
    fn a_mixed_tree_produces_a_plan_that_loses_nothing() {
        let mut items: Vec<(String, String)> = Vec::new();
        let mut add = |path: &str, hash: &str| items.push((path.to_string(), hash.to_string()));
        // photos: an exact copy, a scattered copy, and a partial overlap
        for i in 1..=8 {
            add(&format!("canon/2006/p{i}.jpg"), &format!("ph{i}"));
            add(&format!("backup1/2006/p{i}.jpg"), &format!("ph{i}"));
            add(&format!("backup2/flat/q{i}.jpg"), &format!("ph{i}"));
        }
        add("backup2/flat/Thumbs.db", "thumbs-a");
        add("backup1/2006/Thumbs.db", "thumbs-b");
        // documents contained in a bigger folder
        for i in 1..=6 {
            add(&format!("canon/taxes/d{i}.xls"), &format!("dc{i}"));
            add(&format!("old/taxes/d{i}.xls"), &format!("dc{i}"));
        }
        add("canon/taxes/extra.doc", "dc-extra");
        add("old/readme.bin", "bin1");
        // a project in versions, plus a backup copy of one version
        for v in ["proj01", "proj02", "proj03"] {
            for f in 0..6 {
                add(&format!("work/{v}/f{f}.rs"), &format!("src{f}"));
            }
            add(&format!("work/{v}/g.rs"), &format!("g-{v}"));
        }
        for f in 0..6 {
            add(&format!("zbackup/proj01/f{f}.rs"), &format!("src{f}"));
        }
        add("zbackup/proj01/g.rs", "g-proj01");
        // a merge: keep/ vs zdump/
        for i in 1..=6 {
            add(&format!("keep/2005a/f{i}.jpg"), &format!("m{i}"));
        }
        for i in 1..=5 {
            add(&format!("zdump/2005a/f{i}.jpg"), &format!("m{i}"));
        }
        add("zdump/2005a/f6.jpg", "m6-edited");
        add("zdump/2005a/only.jpg", "m-only");
        add("zdump/setup.bin", "bin2");

        let borrowed: Vec<(&str, &str, u64)> = items.iter().map(|(a, b)| (a.as_str(), b.as_str(), 10)).collect();
        let data = rows(&borrowed);
        for canon in [None, Some(p("canon"))] {
            let plan = build_plan(data.clone(), &root(), canon.as_deref());
            assert!(!plan.deletes.is_empty() && !plan.merges.is_empty() && !plan.families.is_empty());
            assert_plan_is_safe(&data, &plan);
        }
    }

    fn merge_fixture(ext: &str) -> Vec<FileRow> {
        let mut items: Vec<(String, String, u64)> = Vec::new();
        for i in 1..=6 {
            items.push((format!("keep/2005a/f{i}.{ext}"), format!("h{i}"), 10));
        }
        items.push((format!("keep/2005a/extra.{ext}"), "hx".to_string(), 10));
        for i in 1..=5 {
            items.push((format!("zdump/2005a/f{i}.{ext}"), format!("h{i}"), 10));
        }
        // same name as keep/2005a/f6 but different content, and one file keep lacks
        items.push((format!("zdump/2005a/f6.{ext}"), "h6-edited".to_string(), 10));
        items.push((format!("zdump/2005a/only.{ext}"), "h-only".to_string(), 10));
        // keeps the zdump folder itself from being a candidate
        items.push(("zdump/setup.dll".to_string(), "hb".to_string(), 10));
        let borrowed: Vec<(&str, &str, u64)> = items
            .iter()
            .map(|(a, b, c)| (a.as_str(), b.as_str(), *c))
            .collect();
        rows(&borrowed)
    }

    #[test]
    fn merge_copies_only_missing_files_and_never_overwrites() {
        let plan = build_plan(merge_fixture("jpg"), &root(), None);
        assert!(plan.deletes.is_empty());
        assert_eq!(plan.merges.len(), 1);
        let m = &plan.merges[0];
        assert_eq!(m.from, p("zdump/2005a"));
        assert_eq!(m.into, p("keep/2005a"));
        assert!(m.delete_source);
        let adds: Vec<(&str, &str)> = m
            .adds
            .iter()
            .map(|a| (a.rel.as_str(), a.dest_rel.as_str()))
            .collect();
        assert_eq!(
            adds,
            vec![
                ("f6.jpg", "f6 (from 2005a).jpg"),
                ("only.jpg", "only.jpg"),
            ]
        );
        assert_eq!(m.already_present, 5);
    }

    #[test]
    fn folders_of_unrecognised_file_types_are_merged_like_any_other_independent_files() {
        // an iTunes library: artwork-cache files of a type nobody recognises
        let plan = build_plan(merge_fixture("itc"), &root(), None);
        assert_eq!(plan.merges.len(), 1, "{:?}", plan.merges.len());
        assert_eq!(plan.merges[0].from, p("zdump/2005a"));
        assert_eq!(plan.merges[0].into, p("keep/2005a"));
        assert_eq!(plan.merges[0].adds.len(), 2);
    }

    #[test]
    fn similar_folders_that_are_not_bags_are_left_as_a_protected_family() {
        // the same shape of data, but the folders are installer packages
        let mut items: Vec<(String, String, u64)> = Vec::new();
        for i in 1..=6 {
            items.push((format!("keep/App.pkg/f{i}.itc"), format!("h{i}"), 10));
        }
        for i in 1..=5 {
            items.push((format!("zdump/App.pkg/f{i}.itc"), format!("h{i}"), 10));
        }
        items.push(("zdump/App.pkg/only.itc".to_string(), "h-only".to_string(), 10));
        items.push(("zdump/setup.dll".to_string(), "hb".to_string(), 10));
        let borrowed: Vec<(&str, &str, u64)> = items.iter().map(|(a, b, c)| (a.as_str(), b.as_str(), *c)).collect();
        let plan = build_plan(rows(&borrowed), &root(), None);
        assert!(plan.merges.is_empty() && plan.deletes.is_empty(), "{:?}", plan.merges.len());
    }

    #[test]
    fn a_folder_of_albums_is_not_merged_away_when_the_albums_can_be_sorted() {
        let data = photo_rows(&[
            ("a/albums/Maine/IMG_1.jpg", "m1"),
            ("a/albums/Maine/IMG_2.jpg", "m2"),
            ("a/albums/Maine/IMG_3.jpg", "m3"),
            ("a/albums/Beach/IMG_4.jpg", "b4"),
            ("a/albums/Beach/IMG_5.jpg", "b5"),
            ("a/albums/Beach/IMG_6.jpg", "b6"),
            ("keep/albums/Maine/IMG_1.jpg", "m1"),
            ("keep/albums/Maine/IMG_2.jpg", "m2"),
            ("keep/albums/Maine/IMG_3.jpg", "m3"),
            ("keep/albums/Maine/IMG_9.jpg", "m9"),
            ("keep/albums/Beach/IMG_4.jpg", "b4"),
            ("keep/albums/Beach/IMG_5.jpg", "b5"),
            ("keep/albums/Beach/IMG_6.jpg", "b6"),
            // not all photos, so neither folder of albums is itself a photo folder
            ("a/albums/readme.txt", "r"),
            ("keep/albums/readme.txt", "r"),
            ("canon/notes.txt", "n"),
        ]);

        let with_canon = build_plan(data.clone(), &root(), Some(&p("canon")));
        assert!(with_canon.merges.is_empty() && with_canon.deletes.is_empty(), "{:?}", with_canon.deletes);
        let mut froms: Vec<&str> = with_canon.sorts.iter().map(|s| s.from.as_str()).collect();
        froms.sort();
        assert_eq!(
            froms,
            vec![p("a/albums/Beach"), p("a/albums/Maine"), p("keep/albums/Beach"), p("keep/albums/Maine")]
        );
        assert_plan_is_safe(&data, &with_canon);

        // without a canon nothing is sorted: the better-placed folder takes the other's extra photo
        let without = build_plan(data.clone(), &root(), None);
        assert!(without.sorts.is_empty());
        assert_eq!(without.merges.len(), 1);
        assert_eq!(without.merges[0].from, p("keep"));
        assert_eq!(without.merges[0].into, p("a"));
    }

    #[test]
    fn a_merge_does_not_drop_unrelated_files_into_a_tree_of_photos() {
        let mut items: Vec<(String, String, u64)> = Vec::new();
        for i in 0..60 {
            items.push((format!("keep/pics/Scans/IMG_{i}.jpg"), format!("h{i}"), 10));
            items.push((format!("zdump/Kemmey/Scans/IMG_{i}.jpg"), format!("h{i}"), 10));
        }
        // things that happen to sit in the same folder: scripts and a spreadsheet
        items.push(("zdump/Kemmey/ruby/a.rb".to_string(), "ra".to_string(), 10));
        items.push(("zdump/Kemmey/ruby/b.rb".to_string(), "rb".to_string(), 10));
        items.push(("zdump/Kemmey/Refi.xls".to_string(), "x".to_string(), 10));
        items.push(("zdump/setup.dll".to_string(), "d".to_string(), 10));
        let borrowed: Vec<(&str, &str, u64)> = items.iter().map(|(a, b, c)| (a.as_str(), b.as_str(), *c)).collect();
        let data = rows(&borrowed);

        let plan = build_plan(data.clone(), &root(), None);

        // not merged as a whole (that would put ruby/ and the .xls inside keep/pics) ...
        assert!(plan.merges.is_empty(), "{:?}", plan.merges.iter().map(|m| &m.from).collect::<Vec<_>>());
        // ... the scans, which are what matches, are handled on their own
        assert_eq!(deleted(&plan), vec![p("zdump/Kemmey/Scans")]);
        assert_eq!(plan.deletes[0].keep, p("keep/pics/Scans"));
        assert_plan_is_safe(&data, &plan);
    }

    #[test]
    fn source_code_folders_are_never_merged() {
        let plan = build_plan(merge_fixture("rs"), &root(), None);
        assert!(plan.merges.is_empty());
        assert!(plan.deletes.is_empty());
    }

    #[test]
    fn documents_fully_contained_at_the_same_paths_are_deleted_as_a_subset() {
        let mut items: Vec<(String, String, u64)> = Vec::new();
        for i in 1..=6 {
            items.push((format!("keep/taxes/d{i}.xls"), format!("h{i}"), 10));
            items.push((format!("zold/taxes/d{i}.xls"), format!("h{i}"), 10));
        }
        items.push(("keep/taxes/more.doc".to_string(), "hm".to_string(), 10));
        items.push(("zold/readme.dll".to_string(), "hb".to_string(), 10));
        let borrowed: Vec<(&str, &str, u64)> = items
            .iter()
            .map(|(a, b, c)| (a.as_str(), b.as_str(), *c))
            .collect();
        let plan = build_plan(rows(&borrowed), &root(), None);
        assert_eq!(plan.deletes.len(), 1);
        assert_eq!(plan.deletes[0].src, p("zold/taxes"));
        assert_eq!(plan.deletes[0].kind, DeleteKind::Subset);
    }

    #[test]
    fn merges_go_into_canon_even_when_the_source_is_better_placed() {
        let mut items: Vec<(String, String, u64)> = Vec::new();
        for i in 1..=6 {
            items.push((format!("a/pics/f{i}.jpg"), format!("h{i}"), 10));
            items.push((format!("deep/er/canon/pics/f{i}.jpg"), format!("h{i}"), 10));
        }
        items.push(("a/pics/new.jpg".to_string(), "hn".to_string(), 10));
        items.push(("a/other.dll".to_string(), "hb".to_string(), 10));
        let borrowed: Vec<(&str, &str, u64)> = items
            .iter()
            .map(|(a, b, c)| (a.as_str(), b.as_str(), *c))
            .collect();
        let plan = build_plan(rows(&borrowed), &root(), Some(&p("deep/er/canon")));
        assert_eq!(plan.merges.len(), 1);
        assert_eq!(plan.merges[0].from, p("a/pics"));
        assert_eq!(plan.merges[0].into, p("deep/er/canon/pics"));
        assert!(plan.merges[0].into_under_canon);
    }

    #[test]
    fn summary_reports_extra_copies_and_lists_large_unhandled_duplicates() {
        let plan = build_plan(
            rows(&[
                ("a/one.zip", "hz", 60_000_000),
                ("b/two.zip", "hz", 60_000_000),
                ("c/x/1.txt", "h1", 10),
                ("d/x/1.txt", "h1", 10),
            ]),
            &root(),
            None,
        );
        let opaque = plan.classes.iter().find(|c| c.class == FileClass::Opaque).unwrap();
        assert_eq!(opaque.extra_bytes, 60_000_000);
        assert_eq!(opaque.removed_bytes, 0);
        let docs = plan.classes.iter().find(|c| c.class == FileClass::Document).unwrap();
        assert_eq!(docs.extra_bytes, 10);
        assert_eq!(docs.removed_bytes, 10);
        assert_eq!(plan.reviews.len(), 1);
        assert_eq!(plan.reviews[0].files.len(), 2);
    }

    #[test]
    fn a_folder_name_lost_to_a_delete_is_noted() {
        let plan = build_plan(
            rows(&[
                ("aa/1.jpg", "h1", 10),
                ("maine vacation/1.jpg", "h1", 10),
            ]),
            &root(),
            None,
        );
        assert_eq!(plan.deletes.len(), 1);
        assert_eq!(plan.deletes[0].src, p("maine vacation"));
        assert_eq!(plan.deletes[0].dropped_label.as_deref(), Some("maine_vacation"));
        assert!(render(&plan, &root()).contains("\"maine_vacation\" is not carried by keep"));
    }

    #[test]
    fn housekeeping_files_are_never_copied_or_renamed_in_a_merge() {
        let mut items = merge_fixture("jpg");
        let mk = |path: &str, hash: &str| FileRow {
            path: p(path),
            hash: hash.to_string(),
            size: 10,
        };
        items.push(mk("zdump/2005a/Thumbs.db", "t1"));
        items.push(mk("zdump/2005a/Picasa.ini", "pi-from"));
        items.push(mk("keep/2005a/Picasa.ini", "pi-keep"));
        let plan = build_plan(items, &root(), None);
        assert_eq!(plan.merges.len(), 1);
        let adds: Vec<&str> = plan.merges[0].adds.iter().map(|a| a.dest_rel.as_str()).collect();
        assert_eq!(adds, vec!["f6 (from 2005a).jpg", "only.jpg"]);
    }

    #[test]
    fn plan_names_get_the_plan_extension_exactly_once() {
        let name = |n: &str| plan_file_name(n).unwrap().display().to_string();
        assert_eq!(name("cleanup"), "cleanup.plan");
        assert_eq!(name("cleanup.plan"), "cleanup.plan");
        assert_eq!(name("backups/2026.cleanup"), "backups/2026.cleanup.plan");
        assert!(plan_file_name("").is_err());
    }

    #[test]
    fn quarantined_files_never_count_as_copies() {
        let plan = build_plan(
            rows(&[
                ("a/x/1.txt", "h1", 10),
                ("a/x/2.txt", "h2", 10),
                // the only other copy is sitting in quarantine
                ("a/dedup_quarantine/00000_x/1.txt", "h1", 10),
                ("a/dedup_quarantine/00000_x/2.txt", "h2", 10),
            ]),
            &root(),
            None,
        );
        assert!(plan.deletes.is_empty() && plan.merges.is_empty(), "{:?}", plan.deletes);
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
