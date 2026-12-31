mod apply;
mod classify;
mod db;
mod duplicates;
mod file_system;
mod hashing;
mod labels;
mod merge;
mod photos;
mod plan;
mod scan;
mod similar;
mod ui;
mod utils;

use std::path::{Path, PathBuf};

use anyhow::Result;
use clap::Parser;

#[derive(Parser, Debug)]
#[command(name = "deduplifier")]
#[command(about = "Scan directories, compute hashes, and find duplicates", long_about = None)]
struct Args {
    /// directories to scan
    #[arg(required_unless_present = "apply", long_help = "\
Directories to scan. All provided directories are walked recursively, \
every file is hashed (SHA-256), and the results are stored in the database. \
On subsequent runs only files whose modification time has changed are re-hashed, \
so rescans of large trees are fast. You may list as many directories as you like; \
they are scanned in the order given (with --canon, if provided, always scanned first). \
Not needed with --apply.")]
    directories: Vec<PathBuf>,

    // ── Main operation (exactly one required) ────────────────────────────────
    /// find duplicate directories and optionally delete them (see --delete)
    #[arg(long, long_help = "\
Find duplicate directories and optionally delete them (see --delete). \
Two directories are considered duplicates when their combined file hashes are \
identical — meaning they contain exactly the same set of files with the same \
content, regardless of filenames inside. Only top-level duplicate groups are \
reported; subdirectories that are already covered by a parent duplicate are \
suppressed. Use --delete to enter an interactive deletion session, and --canon \
to automatically designate one copy as the keeper.")]
    dup_dirs: bool,

    /// find duplicate files
    #[arg(long, long_help = "\
Find duplicate files across all scanned directories. Files are grouped by \
content hash; any hash that appears more than once is reported along with every \
path that holds that content and the total wasted space. This operation does not \
delete anything — it is read-only and safe to run at any time.")]
    dup_files: bool,

    /// find and interactively merge similar (but non-identical) directories;
    /// optionally specify a similarity threshold (0.0–1.0, default 0.85)
    #[arg(long, value_name = "THRESHOLD", long_help = "\
Find and interactively merge similar but non-identical directories. Similarity \
is measured as the fraction of files (by hash) that two directories share. The \
optional threshold (0.0–1.0, default 0.85) sets the minimum similarity required \
to flag a pair. For each flagged pair you are shown the overlap and can choose \
to merge them: unique files from the source are copied into the destination, and \
true duplicates in the source are deleted. After a merge you should re-run \
without --similarity to detect any new exact duplicates that were created.")]
    similarity: Option<Option<f64>>,

    /// merge two directory trees together
    #[arg(long, long_help = "\
Merge two or more directory trees into --canon. Every file found under the \
source directories (any directory that is not --canon) is moved into the \
matching subdirectory path under --canon; a folder --canon does not have yet is \
renamed into place whole (instant, and every date is kept). If a file with identical \
content already exists in --canon it is a true duplicate, and the source's copy is set aside. \
If a file with the same relative path but different content exists in both places, \
the conflict is resolved by mtime: the newer file ends up in --canon (moved there, so \
it keeps its dates) and the older one is set aside. Set-aside files go into \
dedup_quarantine inside --canon or the source, whichever they were in; --purge deletes \
them instead. --dry-run reports what would happen without changing anything. Without \
--no-confirmation you are prompted for each conflict and can choose to keep canon, keep \
source, or skip. The database is updated to reflect every move and removal.")]
    merge: bool,

    /// sort photos into a date-based folder hierarchy
    #[arg(long, long_help = "\
Sort media files into a date-based folder hierarchy under --canon. Each file \
is placed into YYYY/YYYY-MM/YYYY-MM-DD/ subdirectories derived first from its \
EXIF DateTimeOriginal tag (falling back to DateTimeDigitized, then DateTime), \
and finally from the file's modification time if no valid EXIF date is found. \
Files that are already in the correct destination are skipped. True duplicates \
(identical content already present at the destination) are deleted. Name \
collisions between files with different content are resolved by appending a \
numeric suffix. Thumbnail and settings leftovers that photo programs leave behind \
(Thumbs.db, desktop.ini, Picasa.ini, ZbThumbnail.info, .DS_Store, HP's hpothb*.dat/.tif \
and iPod Photo Cache .ithmb files) are deleted too. Requires --delete and --no-confirmation because it moves and \
deletes files without prompting.")]
    sort_photos: bool,

    /// with --sort-photos: keep each photo's descriptive source folder name as a subfolder of its date folder
    #[arg(long, long_help = "\
With --sort-photos, keep the descriptive name of the folder a photo came from as a \
subfolder of its date folder: YYYY/YYYY-MM/YYYY-MM-DD/maine_vacation/IMG_1234.jpg. \
The label is the nearest informative folder name (generic names such as Pictures, \
Originals, Modified, to_be_edited, camera folders and dates are skipped), lowercased \
with underscores. Identical content anywhere under canon counts as a duplicate: only \
one copy is kept, in the more informative folder and with the more informative file \
name (IMG_1234 loses to megan_blowing_candles). Every original folder name is recorded \
in albums_catalog.txt at the root of canon so a name is never lost when photos merge.")]
    labels: bool,

    /// with --labels: words that must never become a label (comma-separated)
    #[arg(long, value_name = "WORDS", value_delimiter = ',', long_help = "\
Comma-separated words that never become a folder label, such as owner, machine and \
backup names that only you recognise as meaningless (e.g. --label-ignore whit,heather,laptop). \
Folders made up only of such words are skipped when looking for a label. Also used by \
--plan when noting folder names that would be lost.")]
    label_ignore: Vec<String>,

    /// write a reviewable consolidation plan to NAME.plan (read-only analysis)
    #[arg(long, value_name = "NAME", value_parser = plan::plan_file_name, long_help = "\
Analyse everything in the database under the given directories and write a plan \
file NAME.plan (give the name without the extension; '.plan' is added, and is \
git-ignored so a plan is never committed by accident) proposing what could be \
deleted or merged, without changing anything. Each \
DELETE block names the directory to remove (src) and the directory that still holds \
all of its content (keep): src is an exact copy of keep (same relative paths, \
identical content), or contains only photos/music/video whose content already \
exists under keep, or contains only independent files all at the same relative paths \
in keep. A MERGE block copies the files only 'from' has into a better-placed 'into' \
folder (never overwriting; clashes get a '(from <folder>)' suffix) and then removes \
'from'; only folders of independent files are merged (media, documents, archives, \
unrecognised types), never projects, programs or bundles. \
FAMILY blocks list sibling directories that look like versions of one project; \
nothing inside a family is deleted or merged, and folders inside a source project \
(one with a Makefile, Gemfile, .sln, .git …) are never proposed on their own. JUNK \
blocks list regenerable or system folders to remove outright (.app bundles, \
Lightroom previews, iPhoto previews/thumbnails, recycle bins, macOS metadata); they \
never serve as the surviving copy of anything, and each says how much of it exists \
nowhere else. REVIEW blocks list large duplicates the plan does not handle. With \
--canon, nothing under canon is removed and canon is preferred as the keeper. Delete \
any block you disagree with; anything not listed is left alone. Lines starting with \
'#' are comments. An existing NAME.plan is never overwritten.")]
    plan: Option<PathBuf>,

    /// carry out the plan file NAME.plan written by --plan (verifies everything first)
    #[arg(long, value_name = "NAME", value_parser = plan::plan_file_name, long_help = "\
Carry out the plan file NAME.plan written by --plan (give the name without the \
extension), after you have reviewed and edited it. \
Nothing in the file is trusted: every entry is re-verified against the files on disk \
as they are right now (files whose size or mtime changed since the last scan are \
re-hashed). A DELETE is carried out only if every file in src is in keep with identical \
content at the same relative path (for folders that are almost all photos/music/video, \
anywhere under keep). A MERGE copies the files only 'from' has into 'into' without ever \
overwriting, re-hashes every copy, and removes 'from' only once all of its content is \
confirmed in 'into'. A JUNK folder must be one the junk rules recognise by name. If any \
entry fails verification, nothing is changed. A plan can be applied again after an \
interruption: entries whose source is already gone are skipped. Unless \
--no-confirmation is given you are asked to type 'apply' before anything changes. \
Directory hashes in the database are refreshed by the next scan.")]
    apply: Option<PathBuf>,

    /// with --apply or --merge: verify and report only; change nothing
    #[arg(long, long_help = "\
With --apply, verify every entry and report what would happen, but change nothing. \
With --merge, report what would be moved and which file would win each conflict \
(by modification time, without asking), but change nothing.")]
    dry_run: bool,

    /// with --apply or --merge: delete removed items outright instead of quarantining them
    #[arg(long, long_help = "\
By default --apply and --merge move everything they remove into a folder named \
dedup_quarantine inside the scanned root the item was under (each root is on its own \
disk or folder, so the move is a fast rename), numbered 00000_<name>, 00001_<name>, … with where each came from \
recorded in dedup_quarantine/manifest.txt. Scans and plans ignore those folders. Delete \
them yourself once you are happy. With --purge, items are deleted immediately instead \
and no space is held back.")]
    purge: bool,
    // ── Common options ────────────────────────────────────────────────────────
    /// database file path
    #[arg(long, default_value = "deduplifier.db", long_help = "\
Path to the SQLite database file used to cache file hashes and directory \
metadata between runs. Defaults to deduplifier.db in the current working \
directory. Specify a custom path to maintain separate databases for different \
sets of directories, or to keep the database next to the files being managed.")]
    database: PathBuf,

    /// canonical directory: auto-selects the keeper for duplicates; required by --sort-photos as the root for date-based dirs
    #[arg(long, long_help = "\
Designates one directory as the canonical copy. With --dup-dirs and --delete, \
when a duplicate group contains a directory under --canon, that copy is \
automatically kept and the others are deleted without prompting (unless the \
group has no canon member, in which case you are still asked). With --merge, \
all other directories are merged into --canon. With --sort-photos, date-based \
subdirectories are created inside --canon and all media files are moved there. \
Canon is always scanned first so its hashes are in the database before any \
other directory is processed.")]
    canon: Option<PathBuf>,

    /// interactively delete duplicate directories (used with --dup-dirs)
    #[arg(long, long_help = "\
Enable interactive deletion when used with --dup-dirs. For each duplicate \
group you are shown the directories involved and asked which one to keep; the \
rest are deleted along with their contents. If --canon is provided and one of \
the duplicates lives under it, that copy is selected automatically and you are \
only prompted to confirm (unless --no-confirmation is also given).")]
    delete: bool,

    /// skip per-deletion confirmation prompts when --canon has auto-selected the keeper
    #[arg(long, long_help = "\
Skip the per-deletion confirmation prompt in cases where --canon has \
unambiguously identified the keeper. Without this flag you are still asked to \
confirm each auto-selected deletion. With this flag those deletions proceed \
silently. You are still prompted for groups where no canon member exists. \
Required by --sort-photos, which always operates non-interactively.")]
    no_confirmation: bool,

    /// skip processing the canon directory, trusting the database is already up to date for it
    #[arg(long, long_help = "\
Skip all processing of the canon directory — both rescanning/hashing and \
sorting photos within it — trusting that its database entries are already \
current. Use this when canon is large and stable: nothing under it has changed \
since the last full scan, and all its photos are already in their correct \
date-based locations. Requires --canon. \n\
\n\
Warning: if files under canon have been added, moved, or changed since the \
last scan, duplicate detection may miss matches or flag false positives, and \
--sort-photos will not reorganize any unsorted files that exist in canon.")]
    skip_canon: bool,
}

/// An absolute, lexically normalised version of `path` (symlinks are not resolved, so the
/// paths stored in the database stay as the user wrote them).
fn absolute(path: &Path) -> PathBuf {
    let path = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::ParentDir => {
                out.pop();
            }
            std::path::Component::CurDir => {}
            other => out.push(other),
        }
    }
    out
}

/// Scanning a folder and one of its subfolders separately only makes the same files count
/// twice, so nested directories are refused. The exception is `--canon`, which may live
/// inside a scanned directory (scan the whole disk, treat one folder as the keeper); a
/// directory inside canon, though, is already covered by it.
fn check_not_nested(directories: &[PathBuf], canon: Option<&Path>) -> std::result::Result<(), String> {
    for (i, a) in directories.iter().enumerate() {
        for b in &directories[i + 1..] {
            if a != b && (a.starts_with(b) || b.starts_with(a)) {
                let (outer, inner) = if a.starts_with(b) { (b, a) } else { (a, b) };
                return Err(format!(
                    "{} is inside {}; give only the outer folder (scanning both counts the same files twice).",
                    inner.display(),
                    outer.display()
                ));
            }
        }
        if let Some(canon) = canon {
            if a != canon && a.starts_with(canon) {
                return Err(format!(
                    "{} is inside --canon {}, which is already covered; remove it from the list.",
                    a.display(),
                    canon.display()
                ));
            }
        }
    }
    Ok(())
}

/// Build the ordered list of directories to scan: canon first (if provided and not already
/// present), then the rest. Canon is first so its hashes are in the DB before we scan others.
pub fn build_scan_list<'a>(
    directories: &'a [PathBuf],
    canon: Option<&'a PathBuf>,
) -> Vec<&'a PathBuf> {
    let mut list: Vec<&PathBuf> = Vec::new();
    if let Some(c) = canon {
        list.push(c);
    }
    for dir in directories {
        if !list.contains(&dir) {
            list.push(dir);
        }
    }
    list
}

fn main() -> Result<()> {
    let args = Args::parse();

    // Exactly one main operation must be specified.
    let op_count = [
        args.dup_dirs,
        args.dup_files,
        args.similarity.is_some(),
        args.merge,
        args.sort_photos,
        args.plan.is_some(),
        args.apply.is_some(),
    ]
    .iter()
    .filter(|&&b| b)
    .count();
    if op_count == 0 {
        eprintln!(
            "Error: specify one of --dup-dirs, --dup-files, --similarity, --merge, --sort-photos, --plan, or --apply."
        );
        std::process::exit(1);
    }
    if op_count > 1 {
        eprintln!(
            "Error: --dup-dirs, --dup-files, --similarity, --merge, --sort-photos, --plan, and --apply are mutually exclusive."
        );
        std::process::exit(1);
    }
    if (args.dry_run || args.purge) && args.apply.is_none() && !args.merge {
        eprintln!("Error: --dry-run and --purge only apply to --apply and --merge.");
        std::process::exit(1);
    }
    if let Some(out) = args.plan.as_deref().filter(|p| p.exists()) {
        eprintln!(
            "Error: {} already exists; remove it or choose another name (plans are never overwritten).",
            out.display()
        );
        std::process::exit(1);
    }

    if args.labels && !args.sort_photos {
        eprintln!("Error: --labels only applies to --sort-photos.");
        std::process::exit(1);
    }
    labels::set_extra_generic_words(&args.label_ignore);

    let conn = db::init_database(&args.database)?;

    // Applying a plan verifies against the files themselves, so it needs no scan first.
    if let Some(plan_file) = args.apply.as_deref() {
        return ui::run_apply(&conn, plan_file, args.dry_run, args.purge, args.no_confirmation);
    }

    let directories: Vec<PathBuf> = args.directories.iter().map(|d| absolute(d)).collect();
    let canon = args.canon.as_ref().map(|c| absolute(c));
    let scan_list = build_scan_list(&directories, canon.as_ref());
    if let Err(message) = check_not_nested(&directories, canon.as_deref()) {
        eprintln!("Error: {message}");
        std::process::exit(1);
    }
    let all_directories: Vec<&Path> = scan_list.into_iter().map(|p| p.as_path()).collect();

    let skip_canon: Option<&Path> = if args.skip_canon {
        canon.as_deref().unwrap_or_else(|| {
            eprintln!("Error: --skip-canon requires --canon.");
            std::process::exit(1);
        })
        .into()
    } else {
        None
    };
    if skip_canon.is_some() {
        eprintln!(
            "Warning: --skip-canon is set. Canon will not be scanned or sorted. \
             Only use this if you are confident the database is fully up to date for canon."
        );
    }
    ui::run_scan(&conn, &all_directories, skip_canon)?;

    enum Op<'a> {
        DupDirs,
        DupFiles,
        Similarity(f64),
        Merge { canon: &'a Path },
        SortPhotos { canon: &'a Path },
        Plan { out: &'a Path },
    }

    let op = if args.dup_dirs {
        Op::DupDirs
    } else if args.dup_files {
        Op::DupFiles
    } else if let Some(out) = args.plan.as_deref() {
        Op::Plan { out }
    } else if let Some(threshold_opt) = args.similarity {
        Op::Similarity(threshold_opt.unwrap_or(0.85))
    } else if args.merge {
        if !args.delete {
            eprintln!(
                "Error: --merge requires --delete, because it will delete files without prompting."
            );
            std::process::exit(1);
        }
        let canon = canon.as_deref().unwrap_or_else(|| {
            eprintln!("Error: --merge requires --canon to specify the merge target.");
            std::process::exit(1);
        });
        Op::Merge { canon }
    } else {
        // sort_photos (op_count check above guarantees exactly one op)
        if !args.delete || !args.no_confirmation {
            eprintln!(
                "Error: --sort-photos requires both --delete and --no-confirmation, \
                 because it will move and delete files without prompting."
            );
            std::process::exit(1);
        }
        let canon = canon.as_deref().unwrap_or_else(|| {
            eprintln!("Error: --sort-photos requires --canon to specify where date-based directories will be created.");
            std::process::exit(1);
        });
        Op::SortPhotos { canon }
    };

    match op {
        Op::DupDirs => {
            ui::show_section("Finding duplicate directories");
            ui::run_dup_dirs(
                &conn,
                args.delete,
                canon.as_deref(),
                args.no_confirmation,
                &all_directories,
            )?;
        }
        Op::DupFiles => {
            ui::show_section("Finding duplicate files");
            ui::run_dup_files(&conn)?;
        }
        Op::Plan { out } => {
            ui::show_section("Building consolidation plan");
            ui::run_plan(&conn, &all_directories, canon.as_deref(), out)?;
        }
        Op::Similarity(threshold) => {
            ui::show_similarity_section(threshold);
            ui::run_similar(&conn, threshold, &all_directories, true)?;
        }
        Op::Merge { canon } => {
            let sources: Vec<&Path> = all_directories
                .iter()
                .copied()
                .filter(|&p| p != canon)
                .collect();
            ui::show_section("Merging directories into canon");
            ui::run_merge(
                &conn,
                canon,
                &sources,
                args.no_confirmation,
                &merge::MergeOptions { dry_run: args.dry_run, purge: args.purge },
            )?;
        }
        Op::SortPhotos { canon } => {
            ui::show_section("Sorting photos into date-based directories");
            ui::run_sort_photos(
                &conn,
                &all_directories,
                canon,
                skip_canon,
                &photos::SortOptions {
                    labels: args.labels,
                    ..Default::default()
                },
            )?;
        }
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

    fn p(s: &str) -> PathBuf {
        PathBuf::from(s)
    }

    #[test]
    fn nested_directories_are_refused_but_canon_may_sit_inside_one() {
        assert!(check_not_nested(&[p("/a"), p("/b")], None).is_ok());
        assert!(check_not_nested(&[p("/a"), p("/a")], None).is_ok());
        assert!(check_not_nested(&[p("/a"), p("/a/b")], None).is_err());
        assert!(check_not_nested(&[p("/a/b"), p("/a")], None).is_err());
        // sibling with a shared name prefix is not nested
        assert!(check_not_nested(&[p("/a"), p("/ab")], None).is_ok());
        // canon inside a scanned disk is the intended use; a directory inside canon is not
        assert!(check_not_nested(&[p("/disk")], Some(&p("/disk/canon"))).is_ok());
        assert!(check_not_nested(&[p("/disk/canon")], Some(&p("/disk/canon"))).is_ok());
        assert!(check_not_nested(&[p("/canon/sub")], Some(&p("/canon"))).is_err());
    }

    #[test]
    fn paths_are_made_absolute_and_tidied() {
        let cwd = std::env::current_dir().unwrap();
        assert_eq!(absolute(Path::new("x/./y/../z")), cwd.join("x/z"));
        assert_eq!(absolute(&cwd), cwd);
    }

    #[test]
    fn test_build_scan_list_empty_dirs_no_canon() {
        let dirs: Vec<PathBuf> = vec![];
        let list = build_scan_list(&dirs, None);
        assert!(list.is_empty());
    }

    #[test]
    fn test_build_scan_list_no_canon() {
        let dirs = vec![p("/a"), p("/b")];
        let list = build_scan_list(&dirs, None);
        assert_eq!(list, vec![&p("/a"), &p("/b")]);
    }

    #[test]
    fn test_build_scan_list_canon_prepended() {
        // Canon not in directories list — should appear first
        let dirs = vec![p("/other")];
        let canon = p("/canon");
        let list = build_scan_list(&dirs, Some(&canon));
        assert_eq!(list, vec![&p("/canon"), &p("/other")]);
    }

    #[test]
    fn test_build_scan_list_canon_already_in_dirs() {
        // Canon already listed in directories — should not be duplicated
        let dirs = vec![p("/canon"), p("/other")];
        let canon = p("/canon");
        let list = build_scan_list(&dirs, Some(&canon));
        assert_eq!(list, vec![&p("/canon"), &p("/other")]);
    }

    #[test]
    fn test_build_scan_list_canon_is_first() {
        // Even if canon appears last in directories, it should be first in the scan list
        let dirs = vec![p("/other"), p("/canon")];
        let canon = p("/canon");
        let list = build_scan_list(&dirs, Some(&canon));
        assert_eq!(list[0], &p("/canon"));
    }
}
