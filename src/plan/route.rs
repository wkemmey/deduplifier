//! `--plan-move`: suggest where the folders outside canon belong.
//!
//! The duplicate planner (`--plan`) removes what canon already has. What is left outside canon
//! is unique, so the question is only where it should go. This module proposes, for each folder
//! outside canon, the canon folder it most likely belongs in, as `MERGE` blocks that apply
//! carries out like any other, and lists what it cannot place as `UNPLACED` for you to decide.
//!
//! The evidence, strongest first:
//! 1. **Content**: at least half of the folder's files are already in a canon folder at the
//!    same relative paths (the folder was renamed, or is a copy of it).
//! 2. **Structure**: the folder's name matches a canon folder's, and so do its parents' names
//!    (up to three levels) or at least half of its subfolder names.
//! 3. **A rare name**: a descriptive name that exactly one canon folder has.
//!
//! A generic name (`Pictures`, `Documents`, a date) is never enough on its own, and a tie
//! between canon folders is reported rather than guessed.

use super::*;

/// How many trailing path components are compared.
const MAX_CONTEXT: usize = 3;
/// A folder needs this share of its subfolder names in common with a canon folder's.
const MIN_CHILD_OVERLAP: f64 = 0.5;
/// Fewest identical files that make a content match.
const MIN_IDENTICAL: usize = 3;
/// Names too common to identify a folder by themselves.
const GENERIC_NAMES: &[&str] = &[
    "documents", "my_documents", "pictures", "my_pictures", "photos", "backup", "backups",
    "desktop", "downloads", "files", "stuff", "misc", "temp", "tmp", "new_folder", "old", "data",
    "music", "my_music", "videos", "my_videos", "copy", "archive", "archives", "other", "work",
    "personal", "family", "projects", "programs", "software", "docs",
];

#[derive(Debug, Clone)]
pub struct MoveProposal {
    pub from: String,
    pub into: String,
    pub files: usize,
    pub bytes: u64,
    pub into_files: usize,
    pub why: String,
}

#[derive(Debug, Clone)]
pub struct Unplaced {
    pub dir: String,
    pub files: usize,
    pub bytes: u64,
    pub kind: String,
    pub note: Option<String>,
    pub candidates: Vec<String>,
}

#[derive(Debug, Default)]
pub struct MovePlan {
    pub moves: Vec<MoveProposal>,
    pub unplaced: Vec<Unplaced>,
}

/// How good a candidate is; smaller sorts first.
type Key = (
    u8,
    std::cmp::Reverse<usize>,
    std::cmp::Reverse<u32>,
    std::cmp::Reverse<usize>,
    usize,
);

#[derive(Debug, Clone)]
struct Candidate {
    into: String,
    /// 0 content, 1 structure, 2 rare name, 3 only the same name (not enough)
    tier: u8,
    context: usize,
    overlap: f64,
    identical: usize,
    why: String,
}

impl Candidate {
    fn key(&self) -> Key {
        (
            self.tier,
            std::cmp::Reverse(self.context),
            std::cmp::Reverse((self.overlap * 100.0) as u32),
            std::cmp::Reverse(self.identical),
            self.into.matches(SEP).count(),
        )
    }

    /// The same evidence, so no way to choose between them.
    fn ties_with(&self, other: &Candidate) -> bool {
        self.key().0 == other.key().0
            && self.key().1 == other.key().1
            && self.key().2 == other.key().2
            && self.key().3 == other.key().3
    }
}

enum Verdict {
    Place(Candidate),
    Ambiguous(Vec<Candidate>),
    Blocked(Candidate, String),
    Nothing(Vec<Candidate>),
}

struct Canon<'a> {
    root: &'a str,
    by_name: HashMap<String, Vec<&'a str>>,
    /// normalized subfolder names of every folder
    kids: HashMap<&'a str, HashSet<String>>,
}

fn last_component(path: &str) -> &str {
    path.rsplit(SEP).next().unwrap_or(path)
}

/// Inside the dated photo tree (`YYYY-MM`, `YYYY-MM-DD` folders), which `--sort-photos`
/// owns: folders are not moved into it by name.
fn in_dated_tree(path: &str) -> bool {
    path.split(SEP).any(|part| {
        let pieces: Vec<&str> = part.split('-').collect();
        let digits = |s: &str, n: usize| s.len() == n && s.bytes().all(|b| b.is_ascii_digit());
        match pieces.as_slice() {
            [y, m] => digits(y, 4) && digits(m, 2),
            [y, m, d] => digits(y, 4) && digits(m, 2) && digits(d, 2),
            _ => false,
        }
    })
}

fn is_generic(name: &str) -> bool {
    GENERIC_NAMES.contains(&labels::normalize(name).as_str())
        || labels::label_from_dir_name(name).is_none()
}

/// How many trailing components of the two paths are the same name (at most `MAX_CONTEXT`).
fn context_match(a: &str, b: &str) -> usize {
    a.rsplit(SEP)
        .zip(b.rsplit(SEP))
        .take(MAX_CONTEXT)
        .take_while(|(x, y)| {
            let (x, y) = (labels::normalize(x), labels::normalize(y));
            !x.is_empty() && x == y
        })
        .count()
}

fn child_overlap(a: &HashSet<String>, b: &HashSet<String>) -> Option<f64> {
    if a.len() < 2 || b.len() < 2 {
        return None;
    }
    Some(a.intersection(b).count() as f64 / a.len().min(b.len()) as f64)
}

pub fn build_move_plan(rows: Vec<FileRow>, roots: &[String], canon: &str) -> MovePlan {
    let canon = canon.trim_end_matches(SEP);
    let rows: Vec<FileRow> = rows
        .into_iter()
        .filter(|r| !crate::file_system::in_quarantine(Path::new(&r.path)))
        .collect();
    let (rows, _junk) = split_junk(rows, roots);
    let index = Index::new(rows, roots);
    let projects = find_project_roots(&index);

    let mut kids: HashMap<&str, HashSet<String>> = HashMap::new();
    for dir in &index.dirs {
        if let Some(p) = parent(dir) {
            kids.entry(p)
                .or_default()
                .insert(labels::normalize(last_component(dir)));
        }
    }
    let mut by_name: HashMap<String, Vec<&str>> = HashMap::new();
    for d in std::iter::once(canon).chain(
        index
            .dirs
            .iter()
            .map(String::as_str)
            .filter(|d| is_under(d, canon)),
    ) {
        by_name
            .entry(labels::normalize(last_component(d)))
            .or_default()
            .push(d);
    }
    let canon_info = Canon { root: canon, by_name, kids };

    // folders outside canon worth a decision: they hold files and are not inside a project
    let eligible: Vec<&str> = index
        .dirs
        .iter()
        .map(String::as_str)
        .filter(|d| !is_under(d, canon) && *d != canon)
        .filter(|d| !projects.has_ancestor_or_self(parent(d).unwrap_or("")))
        .filter(|d| !classify::in_bundle(d))
        .filter(|d| !index.range(d).is_empty())
        .collect();

    let verdicts: HashMap<&str, Verdict> = eligible
        .iter()
        .map(|&d| (d, decide(&index, &canon_info, d)))
        .collect();
    let mut decided = PathSet::default();
    for (&d, v) in &verdicts {
        if matches!(v, Verdict::Place(_)) {
            decided.insert(d);
        }
    }

    // top-down: the highest folder with a destination moves whole; one with no destination
    // anywhere below it is reported as a unit
    let mut plan = MovePlan::default();
    let mut handled = PathSet::default();
    for &dir in &eligible {
        if handled.has_ancestor_or_self(dir) {
            continue;
        }
        let files = substantive(&index.files[index.range(dir)]);
        let bytes: u64 = files.iter().map(|f| f.size).sum();
        match &verdicts[dir] {
            Verdict::Place(c) => {
                handled.insert(dir);
                plan.moves.push(MoveProposal {
                    from: dir.to_string(),
                    into: c.into.clone(),
                    files: files.len(),
                    bytes,
                    into_files: substantive(&index.files[index.range(&c.into)]).len(),
                    why: c.why.clone(),
                });
            }
            other if !decided.has_descendant(dir) => {
                handled.insert(dir);
                let (note, candidates) = match other {
                    Verdict::Ambiguous(cs) => (
                        Some("more than one folder fits equally well".to_string()),
                        cs.as_slice(),
                    ),
                    Verdict::Blocked(c, why) => (Some(why.clone()), std::slice::from_ref(c)),
                    Verdict::Nothing(cs) => (None, cs.as_slice()),
                    Verdict::Place(_) => unreachable!(),
                };
                plan.unplaced.push(Unplaced {
                    dir: dir.to_string(),
                    files: files.len(),
                    bytes,
                    kind: kind_summary(&files),
                    note,
                    candidates: candidates
                        .iter()
                        .take(3)
                        .map(|c| format!("{}  ({})", c.into, c.why))
                        .collect(),
                });
            }
            _ => {}
        }
    }
    plan.moves.sort_by(|a, b| a.from.cmp(&b.from));
    plan.unplaced
        .sort_by(|a, b| b.bytes.cmp(&a.bytes).then_with(|| a.dir.cmp(&b.dir)));
    plan
}

fn kind_summary(files: &[&File]) -> String {
    let mut counts: HashMap<FileClass, usize> = HashMap::new();
    for f in files {
        *counts.entry(classify::classify(&f.path)).or_default() += 1;
    }
    let total = files.len().max(1);
    match counts.into_iter().max_by_key(|&(c, n)| (n, std::cmp::Reverse(c))) {
        Some((class, n)) => format!("mostly {} ({}%)", class.name(), n * 100 / total),
        None => String::new(),
    }
}

fn decide(index: &Index, canon: &Canon, dir: &str) -> Verdict {
    let files = substantive(&index.files[index.range(dir)]);
    if files.is_empty() {
        return Verdict::Nothing(Vec::new());
    }
    let name = last_component(dir);
    let norm = labels::normalize(name);
    let generic = is_generic(name);
    let empty = HashSet::new();
    let my_kids = canon.kids.get(dir).unwrap_or(&empty);

    let mut found: HashMap<String, Candidate> = HashMap::new();
    let mut consider = |c: Candidate| {
        if found.get(&c.into).is_none_or(|old| c.key() < old.key()) {
            found.insert(c.into.clone(), c);
        }
    };

    for (into, identical) in content_matches(index, canon, dir, &files) {
        if in_dated_tree(&into) {
            continue;
        }
        if identical >= MIN_IDENTICAL && identical as f64 >= MIN_MERGE_IDENTICAL * files.len() as f64 {
            consider(Candidate {
                tier: 0,
                context: context_match(dir, &into),
                overlap: 0.0,
                identical,
                why: format!(
                    "{identical} of {} files are already there at the same paths",
                    files.len()
                ),
                into,
            });
        }
    }

    let same_name: &[&str] = canon.by_name.get(&norm).map(Vec::as_slice).unwrap_or(&[]);
    for &c in same_name {
        if overlaps(c, dir) || in_dated_tree(c) {
            continue;
        }
        let context = context_match(dir, c);
        let overlap = canon
            .kids
            .get(c)
            .and_then(|theirs| child_overlap(my_kids, theirs));
        let structural = context >= 2 || overlap.is_some_and(|o| o >= MIN_CHILD_OVERLAP);
        let rare = !generic && same_name.len() == 1;
        let mut why = format!("same name \"{name}\"");
        let tier = if structural || rare {
            if context >= 2 {
                why.push_str(&format!(" and {} matching folder name(s) above it", context - 1));
            }
            if let Some(o) = overlap {
                why.push_str(&format!(", {:.0}% of subfolder names match", o * 100.0));
            }
            if !structural {
                why.push_str("; the only folder in canon with that name");
            }
            if structural { 1 } else { 2 }
        } else {
            why.push_str(", but the name is not distinctive");
            3
        };
        consider(Candidate {
            into: c.to_string(),
            tier,
            context,
            overlap: overlap.unwrap_or(0.0),
            identical: 0,
            why,
        });
    }

    let mut ranked: Vec<Candidate> = found.into_values().collect();
    ranked.sort_by(|a, b| a.key().cmp(&b.key()).then_with(|| a.into.cmp(&b.into)));
    let Some(best) = ranked.first().cloned() else {
        return Verdict::Nothing(Vec::new());
    };
    if best.tier >= 3 {
        return Verdict::Nothing(ranked);
    }
    if ranked.get(1).is_some_and(|second| best.ties_with(second)) {
        let tied = ranked.into_iter().filter(|c| best.ties_with(c)).collect();
        return Verdict::Ambiguous(tied);
    }

    // an existing destination is merged into file by file, which only suits independent files
    let theirs = &index.files[index.range(&best.into)];
    let plain = classify::is_bag(paths_of(&index.files[index.range(dir)]))
        && classify::is_bag(paths_of(theirs))
        && !classify::in_bundle(&best.into);
    if !theirs.is_empty() && !plain {
        return Verdict::Blocked(
            best,
            "the destination exists, but one side holds a project, program or bundle and cannot be merged file by file".to_string(),
        );
    }
    Verdict::Place(best)
}

/// The canon folders that line up with `dir` by relative path, with how many of its files are
/// there with identical content. A sample of files votes, then the leaders are counted fully.
fn content_matches(index: &Index, canon: &Canon, dir: &str, files: &[&File]) -> Vec<(String, usize)> {
    let prefix_len = dir.len() + SEP.len_utf8();
    let mut votes: HashMap<&str, usize> = HashMap::new();
    for f in files.iter().step_by((files.len() / MERGE_SAMPLE).max(1)).take(MERGE_SAMPLE) {
        let rel = &f.path[prefix_len..];
        for &li in index.locations[f.hash as usize].iter().take(MAX_LOCATIONS) {
            let loc = index.files[li as usize].path.as_str();
            let Some(candidate) = loc.strip_suffix(rel).and_then(|b| b.strip_suffix(SEP)) else {
                continue;
            };
            if (candidate == canon.root || is_under(candidate, canon.root))
                && !overlaps(candidate, dir)
            {
                *votes.entry(candidate).or_default() += 1;
            }
        }
    }
    let mut leaders: Vec<(&str, usize)> = votes.into_iter().collect();
    leaders.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
    leaders
        .into_iter()
        .take(3)
        .map(|(into, _)| {
            let identical = files
                .iter()
                .filter(|f| {
                    index
                        .find(&format!("{into}{SEP}{}", &f.path[prefix_len..]))
                        .is_some_and(|other| other.hash == f.hash)
                })
                .count();
            (into.to_string(), identical)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------------

pub fn render(plan: &MovePlan, roots: &[String], canon: &str) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# deduplifier move plan");
    let _ = writeln!(out, "#");
    let _ = writeln!(out, "# Suggestions for where the folders outside canon belong. Review each block: change into:");
    let _ = writeln!(out, "# to put a folder elsewhere, delete a block to leave a folder alone. Apply with --apply");
    let _ = writeln!(out, "# like any plan (--dry-run first). Canon: {canon}");
    let _ = writeln!(out, "#");
    let _ = writeln!(out, "#   MERGE     from: is moved into into: (a folder canon does not have yet is simply renamed into place).");
    let _ = writeln!(out, "#             conflicts: newest keeps whichever file is modified later at a clashing path and quarantines");
    let _ = writeln!(out, "#             the other; conflicts: keep-both keeps both. Files already in into: are not copied again.");
    let _ = writeln!(out, "#   UNPLACED  nothing fit well enough to suggest. To place one, write a MERGE block for it.");
    let _ = writeln!(out, "#   ROOT      a scanned folder; things set aside are quarantined inside the ROOT they are under.");
    let moved: u64 = plan.moves.iter().map(|m| m.bytes).sum();
    let left: u64 = plan.unplaced.iter().map(|u| u.bytes).sum();
    let _ = writeln!(
        out,
        "# Summary: {} MERGE suggestions covering {}; {} UNPLACED folders ({}).",
        plan.moves.len(),
        fmt_bytes(moved),
        plan.unplaced.len(),
        fmt_bytes(left)
    );

    let _ = writeln!(out, "\n# ===================== ROOT =====================");
    for root in roots {
        let _ = writeln!(out, "\nROOT");
        let _ = writeln!(out, "  path: {}", root.trim_end_matches(SEP));
    }

    let _ = writeln!(out, "\n# ===================== MERGE =====================");
    for m in &plan.moves {
        let _ = writeln!(out, "\nMERGE");
        let _ = writeln!(out, "  from: {}", m.from);
        let _ = writeln!(out, "  into: {}", m.into);
        let _ = writeln!(out, "  delete-source: yes");
        let _ = writeln!(out, "  conflicts: {}", ConflictMode::Newest.name());
        let _ = writeln!(
            out,
            "  # {} files, {}; the destination holds {} files",
            m.files,
            fmt_bytes(m.bytes),
            m.into_files
        );
        let _ = writeln!(out, "  # why: {}", m.why);
    }

    let _ = writeln!(out, "\n# ===================== UNPLACED =====================");
    for u in &plan.unplaced {
        let _ = writeln!(out, "\nUNPLACED");
        let _ = writeln!(out, "  dir: {}", u.dir);
        let _ = writeln!(out, "  # {} files, {}; {}", u.files, fmt_bytes(u.bytes), u.kind);
        if let Some(note) = &u.note {
            let _ = writeln!(out, "  # {note}");
        }
        for c in &u.candidates {
            let _ = writeln!(out, "  # candidate: {c}");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(path: &str) -> String {
        format!("{SEP}r{SEP}{}", path.replace('/', &SEP.to_string()))
    }

    fn roots() -> Vec<String> {
        vec![p("canon"), p("other")]
    }

    fn plan_for(items: &[(&str, &str)]) -> MovePlan {
        let rows = items
            .iter()
            .map(|(path, hash)| FileRow {
                path: p(path),
                hash: hash.to_string(),
                size: 10,
            })
            .collect();
        build_move_plan(rows, &roots(), &p("canon"))
    }

    #[test]
    fn a_folder_with_the_same_name_and_subfolders_goes_into_the_matching_canon_folder() {
        let plan = plan_for(&[
            ("canon/taxes/2001/a.pdf", "a1"),
            ("canon/taxes/2002/a.pdf", "a2"),
            ("canon/taxes/2003/a.pdf", "a3"),
            ("other/backup/taxes/2002/b.pdf", "b2"),
            ("other/backup/taxes/2003/b.pdf", "b3"),
            ("other/backup/taxes/2004/b.pdf", "b4"),
        ]);
        assert_eq!(plan.moves.len(), 1, "{plan:?}");
        assert_eq!(plan.moves[0].from, p("other/backup/taxes"));
        assert_eq!(plan.moves[0].into, p("canon/taxes"));
        assert!(plan.moves[0].why.contains("subfolder names match"), "{}", plan.moves[0].why);
        assert!(plan.unplaced.is_empty(), "{:?}", plan.unplaced);
    }

    #[test]
    fn a_distinctive_name_that_only_one_canon_folder_has_is_enough() {
        let plan = plan_for(&[
            ("canon/projects/VerticalFalls/a.mdb", "a"),
            ("canon/other stuff/x.txt", "x"),
            ("other/old/VerticalFalls/b.mdb", "b"),
        ]);
        assert_eq!(plan.moves.len(), 1, "{plan:?}");
        assert_eq!(plan.moves[0].into, p("canon/projects/VerticalFalls"));
        assert!(plan.moves[0].why.contains("only folder in canon"));
    }

    #[test]
    fn parent_names_tell_apart_folders_whose_own_name_is_generic() {
        let plan = plan_for(&[
            ("canon/heather/pictures/a.txt", "a"),
            ("canon/gray/pictures/b.txt", "b"),
            ("other/backups/2010/gray/pictures/c.txt", "c"),
        ]);
        assert_eq!(plan.moves.len(), 1, "{plan:?}");
        assert_eq!(plan.moves[0].into, p("canon/gray"));
    }

    #[test]
    fn a_generic_name_with_no_other_evidence_is_left_unplaced_with_the_candidates() {
        let plan = plan_for(&[
            ("canon/heather/pictures/a.txt", "a"),
            ("canon/gray/pictures/b.txt", "b"),
            ("other/pictures/c.txt", "c"),
        ]);
        assert!(plan.moves.is_empty(), "{plan:?}");
        assert_eq!(plan.unplaced.len(), 1);
        assert_eq!(plan.unplaced[0].dir, p("other/pictures"));
        assert_eq!(plan.unplaced[0].candidates.len(), 2);
    }

    #[test]
    fn a_tie_between_canon_folders_is_reported_not_guessed() {
        let plan = plan_for(&[
            ("canon/a/taxes/2001/x.pdf", "x1"),
            ("canon/a/taxes/2002/x.pdf", "x2"),
            ("canon/b/taxes/2001/y.pdf", "y1"),
            ("canon/b/taxes/2002/y.pdf", "y2"),
            ("other/taxes/2001/z.pdf", "z1"),
            ("other/taxes/2002/z.pdf", "z2"),
        ]);
        assert!(plan.moves.is_empty(), "{plan:?}");
        assert_eq!(plan.unplaced.len(), 1);
        assert!(plan.unplaced[0].note.as_deref().unwrap().contains("equally well"));
    }

    #[test]
    fn mostly_identical_files_at_the_same_paths_place_a_renamed_folder() {
        let mut items: Vec<(String, String)> = Vec::new();
        for i in 0..6 {
            items.push((format!("canon/music/rock/s{i}.mp3"), format!("h{i}")));
            items.push((format!("other/zzz/s{i}.mp3"), format!("h{i}")));
        }
        items.push(("other/zzz/extra.mp3".to_string(), "hx".to_string()));
        let borrowed: Vec<(&str, &str)> =
            items.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect();
        let plan = plan_for(&borrowed);
        assert_eq!(plan.moves.len(), 1, "{plan:?}");
        assert_eq!(plan.moves[0].into, p("canon/music/rock"));
        assert!(plan.moves[0].why.contains("already there"));
    }

    #[test]
    fn folders_in_the_dated_photo_tree_are_never_suggested_by_name() {
        let plan = plan_for(&[
            ("canon/photos/2015/2015-06/2015-06-02/rachel/a.jpg", "a"),
            ("other/docs/Rachel/b.txt", "b"),
        ]);
        assert!(plan.moves.is_empty(), "{plan:?}");
    }

    #[test]
    fn a_project_is_never_merged_file_by_file_into_a_folder_that_exists() {
        let plan = plan_for(&[
            ("canon/projects/Widget/readme.txt", "a"),
            ("other/Widget/Makefile", "m"),
            ("other/Widget/main.c", "c"),
        ]);
        assert!(plan.moves.is_empty(), "{plan:?}");
        assert_eq!(plan.unplaced.len(), 1);
        assert!(plan.unplaced[0].note.as_deref().unwrap().contains("project"));
    }

    #[test]
    fn an_unplaced_tree_is_reported_once_at_its_top_not_folder_by_folder() {
        let plan = plan_for(&[
            ("other/misc stuff/a/1.txt", "1"),
            ("other/misc stuff/a/deep/2.txt", "2"),
            ("other/misc stuff/b/3.txt", "3"),
        ]);
        assert_eq!(plan.unplaced.len(), 1, "{:?}", plan.unplaced);
        assert_eq!(plan.unplaced[0].dir, p("other/misc stuff"));
    }

    #[test]
    fn the_plan_file_reads_back_as_merge_entries_that_settle_conflicts_by_date() {
        let plan = plan_for(&[
            ("canon/taxes/2001/a.pdf", "a1"),
            ("canon/taxes/2002/a.pdf", "a2"),
            ("other/old/taxes/2002/b.pdf", "b2"),
            ("other/old/taxes/2001/b.pdf", "b1"),
            ("other/pictures/c.txt", "c"),
        ]);
        let text = render(&plan, &roots(), &p("canon"));
        assert!(text.contains("\nUNPLACED\n  dir: "), "{text}");

        let parsed = crate::apply::parse_plan_file(&text).unwrap();
        assert_eq!(parsed.entries.len(), 1);
        match &parsed.entries[0] {
            crate::apply::Entry::Merge { conflicts, delete_source, .. } => {
                assert_eq!(*conflicts, ConflictMode::Newest);
                assert!(*delete_source);
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(parsed.roots.len(), 2);
    }
}
