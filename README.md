# Deduplifier

A Rust command-line application that scans directories, computes hashes for files and directories, stores them in a SQLite database, and finds duplicates.

## Features

- **File Hashing**: Computes SHA-256 hashes for all files in specified directories
- **Directory Hashing**: Computes hashes for directories based on their immediate children (files and subdirectories), enabling whole-tree duplicate detection
- **Incremental Updates**: Avoids recalculation by checking each file's size and modification time — only rehashes files that have changed. A rescan of an unchanged tree costs about one `stat` per file (1.4 million files in under four minutes on a spinning disk, essentially the disk's own metadata speed)
- **SQLite Storage**: Stores all hash data with full paths and modification times in a SQLite database
- **Stale Entry Cleanup**: Detects files in the database that no longer exist on disk and offers to remove them
- **Duplicate Detection**:
  - Finds duplicate directories (default, sorted by size largest-first)
  - Finds duplicate files (with `--files`)
- **Interactive Deletion**: With `--delete`, walks through each duplicate group and asks which copy to keep; requires typing the full path to confirm deletion
- **Canonical Directory**: With `--canon`, automatically keeps whichever copy lives under the specified path, making bulk cleanup scriptable
- **Consolidation Plan**: With `--plan NAME`, writes a reviewable text plan (`NAME.plan`) of safe deletions and protected version families, without changing anything
- **Move Suggestions**: With `--plan-move NAME --canon DIR`, suggests which canon folder each folder outside canon belongs in, as a plan you review and `--apply`

## Installation

### Build from source

```bash
cargo build --release
```

The binary will be available at `target/release/deduplifier`.

### Build for Windows

```bash
cargo build --release --target x86_64-pc-windows-gnu
```

The binary will e available at `target/x86_64-pc-windows-gnu/release/deduplifier.exe`.

## Usage

```bash
deduplifier [OPTIONS] <DIRECTORIES>...
```

### Arguments

- `<DIRECTORIES>...`: One or more directories to scan (required). Relative paths are made absolute. A directory may not be inside another one in the list (they would count the same files twice) and may not be inside `--canon`; `--canon` itself may be inside a scanned directory, e.g. scan a whole disk and make one folder on it canon.

### Options

- `-d, --database <DATABASE>`: Database file path (default: `deduplifier.db`)
- `--files`: Also report duplicate files (in addition to duplicate directories)
- `--delete`: Interactively delete duplicate directories
- `--canon <PATH>`: Canonical directory — when a duplicate exists under this path, auto-select it as the copy to keep
- `-h, --help`: Print help information

### Examples

Scan a single directory:
```bash
deduplifier /path/to/directory
```

Scan multiple directories:
```bash
deduplifier /path/to/dir1 /path/to/dir2
```

Also report duplicate files:
```bash
deduplifier --files /path/to/directory
```

Interactively delete duplicates, keeping whichever copy is under `/my/canon`:
```bash
deduplifier --delete --canon /my/canon /path/to/other
```

Use a custom database file:
```bash
deduplifier -d my_hashes.db /path/to/directory
```

Write a consolidation plan to `cleanup.plan` (read-only; never overwrites an existing file). Give the name without the extension: `.plan` is added, and `*.plan` is git-ignored so a plan is never committed by accident:
```bash
deduplifier --plan cleanup --canon /my/canon /path/to/other
```

## Moving folders into canon

`--plan-move NAME` (requires `--canon`) looks at every folder outside canon and suggests where it belongs, writing `NAME.plan` without changing anything. Run `--plan` first to remove what canon already has; what is left is unique, and the question is only where it goes. You review the plan, add your own blocks where the suggestions fall short, and `--apply` it.

```bash
deduplifier --plan-move moves --canon "/disk/kemmey2016" "/disk/backup_shiny_wd"
deduplifier --apply moves --dry-run
```

Each suggestion is a `MERGE` block with `delete-source: yes` and `conflicts: newest`. A folder is placed using the strongest evidence available:

1. **Content**: at least half of its files (and at least 3) are already in one canon folder at the same relative paths.
2. **Structure**: it has the same name as a canon folder *and* the same parent names (up to three levels: `taxes/2003` against `taxes/2003`, `heather/*/*` against `heather/*/*`), or at least half of its subfolder names match (so `taxes/2002..2004` belongs in `taxes/2001..2003`).
3. **A rare name**: a descriptive name that exactly one canon folder has.

Generic names (`Pictures`, `Documents`, dates …) are never enough on their own, and a tie between canon folders is never guessed. The highest folder that has a destination is moved whole, so its subfolders are not suggested separately. Where an existing destination holds a project, program or bundle, the plan says so instead of merging file by file. The dated photo tree (`YYYY-MM-DD` folders) is never a destination; `--sort-photos` owns it. Folders inside a project are never suggested.

What it cannot place is listed as `UNPLACED`, with the best candidates and what the folder mostly holds. It is informational only: to place one, write a `MERGE` block for it. When several `MERGE` blocks share one `into`, a clash between them is found only when the second is applied; that entry stops without overwriting anything, and applying the plan again settles it.

## Plan files

`--plan NAME` analyses the database and writes `NAME.plan`, proposing what could be removed or merged, without touching any file. Blocks are separated by blank lines; `key: value` lines are data and lines starting with `#` are comments (evidence for you to read). The header shows, per file type, how much is duplicated and how much the plan removes.

```
DELETE
  src:  /backups/old/photos/2006
  keep: /canon/photos/2006
  # 1225 files, 3.0 GB
  # exact copy: keep has every file at the same relative path with identical content

MERGE
  from: /backups/new/photos/2005a
  into: /canon/photos/2005a
  delete-source: yes
  conflicts: keep-both
  # 1261 files (3.1 GB) in from; 1180 already in into, 81 to copy (240 MB), 3 of those renamed because a different file has the same name
  # add: IMG_2001.jpg
  # add: IMG_2002.jpg  ->  IMG_2002 (from 2005a).jpg

FAMILY
  dir: /work/proj01
  dir: /work/proj02
  # proj01 vs proj02: 270 shared files identical, 11 differ

JUNK
  path: /mac_backup/Applications/iMovie.app
  # application bundle (.app): 37007 files, 2.8 GB
  # 2.8 GB of this exists nowhere else outside junk folders

SORT
  from:  /backups/old/Maine Vacation
  into:  /canon/photos
  canon: /canon
  # 412 photos/videos, 3.1 GB
  # 12 (80 MB) already exist under canon and are removed from here; the other 400 are moved into dated folders
  # labels: maine_vacation (412)

REVIEW
  # 2 copies of a 3.6 GB file remain; the extra copies waste 3.6 GB
  file: /vms/a/WindowsXP.vhd
  file: /vms/b/WindowsXP.vhd
```

- `DELETE` is proposed when `src` is an exact copy of `keep` (same relative paths, identical content — safe for any file type); when `src` is (almost, ≥ 99%) all photos/music/video and every file's content already exists under `keep`; or when `src` is a folder of independent files (see below) and every file is at the same relative path in `keep`.
- `MERGE` copies the files only `from` has into `into` (a better-placed folder that already holds most of it at the same relative paths), then removes `from`. Existing files are never overwritten: a file with the same name but different content is copied as `name (from <folder>).ext`. Set `delete-source: no` to keep `from`. `conflicts: newest` instead keeps whichever file is modified later when both folders have a different file at the same path (the other is quarantined); `--plan-move` writes it. If `into` does not exist, `from` is simply renamed there whole (`delete-source: yes` only; instant, and every date is kept). Only folders of **independent files** are merged: media, documents, archives and files of unrecognised types (an iTunes library's artwork cache, say). A folder with a project marker (`Makefile`, `.sln`, `.git` …), any source code (one script is enough to make a game profile or a project one thing; `.xml`/`.json`/`.yml` data files and iTunes LP packages don't count), program components (`.dll`, `.so`, `.dylib` …) or anything inside a bundle (`.pkg`, `.mpkg`, `.rcproject`, `.framework` …) is treated as one thing and is never merged.
- `JUNK` lists regenerable or system folders to remove outright: `.app` bundles, Lightroom previews (`.lrdata`), iPhoto `Previews`/`Thumbnails`/`Data` folders, recycle bins and trash, and macOS metadata folders. Junk takes no part in any comparison, so it is never the surviving copy of anything. Unlike every other entry no copy is kept, so the evidence says how much of it exists nowhere else; delete the block if you want to keep it.
- `SORT` (only with `--canon`) files the photos of a photo folder into `<canon>/photos/YYYY/YYYY-MM/YYYY-MM-DD/<label>/`, exactly as `--sort-photos --labels` does, so the folder's name survives as a label. A photo folder is at least 3 files, ≥ 99% photos/video (mostly stills), averaging ≥ 100 KB (so web graphics, album art and music are left alone), and not inside a source project. A photo whose content already exists anywhere under canon is removed rather than filed again (the copy in canon gets the better label or name, if the incoming one has it), junk folders inside are left alone, and the emptied folder is removed. With `--canon`, `SORT` replaces `DELETE`/`MERGE` for photo folders outside canon, because deleting or merging them would lose their names; without `--canon` no `SORT` is proposed.
- `FAMILY` lists sibling directories that look like versions of one project or package (same relative paths, mostly identical content, some files differ). Nothing inside a family is ever proposed for deletion or merged. Folders of independent files (see `MERGE`) are not protected, since their files can be consolidated without breaking anything; with `--canon`, a folder that holds photo albums is never merged or covered as a whole, so the albums can be sorted.
- Folders inside a source project (one holding a `Makefile`, `Gemfile`, `.sln`, `package.json`, a `.git` folder …) are never proposed on their own, so a copy of `vendor/gems` elsewhere never lets it be taken out of a project. A whole project that is an exact copy of another can still be removed.
- `REVIEW` lists the largest duplicates the plan does not handle (disk images, installers, archives …), so nothing is silently skipped. It is informational only.
- Housekeeping files (`Thumbs.db`, `desktop.ini`, `.DS_Store`, album-art thumbnails …) are never copied and are ignored when comparing folders.
- A directory chosen as a keeper or merge destination is never removed by another entry, and with `--canon` nothing under canon is ever proposed for removal (canon is preferred as the keeper).
- When a removed folder had a descriptive name (`maine vacation`) that the surviving folder does not carry, the entry says so.
- Anything not listed is left alone, so removing a block from the file is always safe.

## Keeping folder names when sorting photos

`--sort-photos` files photos under `YYYY/YYYY-MM/YYYY-MM-DD/`. Add `--labels` to also keep the descriptive name of the folder a photo came from:

```
canon/2010/2010-07/2010-07-14/maine_vacation/IMG_1234.jpg
```

- The label is the nearest informative folder name (the photo's folder and up to two above it). Generic names — `Pictures`, `Originals`, `Modified`, `to_be_edited`, camera folders, dates, month names — are skipped, and the label is lowercased with underscores. Use `--label-ignore whit,laptop,…` for owner, machine and backup names that only you know are meaningless.
- With `--labels`, identical content anywhere under canon counts as a duplicate: one copy is kept, in the more informative folder and with the more informative file name (`megan_blowing_candles.jpg` beats `IMG_1234.jpg`). An existing copy is moved or renamed if the incoming duplicate is better named.
- Every original folder name is appended to `albums_catalog.txt` at the root of canon, so a name is never lost when photos merge into a folder with a different label.
- Leftovers that photo programs and cameras scatter next to photos are removed once the photos are filed (and quarantined, in a plan's `SORT`): `Thumbs.db`, `ehthumbs.db`, `desktop.ini`, `.DS_Store`, `Picasa.ini`, `.picasa.ini`, `ZbThumbnail.info`, HP's `hpothb*.dat`/`.tif` thumbnail index, and `.ithmb` files inside an `iPod Photo Cache` folder. Only these exact names count; a real `.tif` or an `.ithmb` anywhere else is left alone, and so is anything inside a junk folder when `SORT` skips those.
- Photos already in a plain date folder stay valid; labeled and unlabeled photos can share a date.

## Applying a plan

After you have reviewed (and edited) a plan file, `--apply NAME` carries out `NAME.plan` (again, without the extension). No directories are needed and no scan is run first:

```bash
deduplifier --apply cleanup --dry-run                      # verify everything, change nothing
deduplifier --apply cleanup                                # asks you to type 'apply'; removals are quarantined
deduplifier --apply cleanup --purge                        # delete outright instead of quarantining
```

Nothing in the file is trusted. Every entry is re-verified against the files on disk as they are right now (the database is only a cache of hashes; a file whose size or mtime no longer matches is re-hashed):

- `DELETE` is carried out only if every file in `src` is in `keep` with identical content at the same relative path; for folders that are (almost) all photos/music/video, anywhere under `keep` is enough. A `keep` that is a symlink, or contains symlinks back into `src`, does not count.
- `MERGE` needs both folders to hold only independent files (no project, program or bundle; see above) when `into` exists; if it does not, `from` is renamed into place whole. The files only `from` has are put into `into` without ever overwriting (with `conflicts: keep-both` a clash becomes `name (from <folder>).ext`; with `conflicts: newest` the newer file wins and the older one is quarantined, and `--dry-run` lists each conflict with sizes and dates). On the same disk they are **moved** (a rename: instant, no extra space, and every date, creation date included, is kept); across disks, or with `delete-source: no`, they are copied (modification time kept, every copy re-hashed; Linux cannot set a creation date). What is left of `from` is then quarantined, but only after all of its content is confirmed in `into`. With `delete-source: no` it is kept.
- `JUNK` must be a folder the junk rules recognise by name; anything else is refused.
- `SORT` needs `from` to still be (almost) all photos/video, and `into` to be inside `canon`, outside `from`. It runs the same code as `--sort-photos --labels` (dedupe against everything under canon, never overwriting), then removes housekeeping files and the emptied folder. Anything else left in `from` stays and is reported. Duplicates it removes are quarantined like everything else; `--dry-run` reports how many photos would be filed and how many removed. Moving between drives copies the file, re-checks it, then removes the original.
- If **any** entry fails verification, or entries conflict (one removes a folder another relies on), nothing is changed and every problem is listed. A typo in the file (`DELTE`, a missing `keep:`, a relative path) is an error, never a silent skip.
- A plan can be applied again after an interruption: entries whose source is already gone count as done.
- Unless you pass `--purge`, nothing is deleted: every removed folder, and every duplicate photo a `SORT` removes, is moved into a `dedup_quarantine` folder directly inside the scanned root it was under (the plan lists the roots in `ROOT` blocks; with nested roots the innermost wins). That keeps each move on one disk, so it is a fast rename even when the plan spans several disks. Items are numbered `00000_<name>`, and `dedup_quarantine/manifest.txt` records where each came from. Scans, plans and `--sort-photos` ignore these folders, so a quarantined copy is never mistaken for a surviving one. Disk space is not freed until you delete them yourself. An entry that is not under any `ROOT` is refused, and `--dry-run` checks each quarantine location up front.
- Directory hashes in the database are refreshed by the next scan.
- Windows marks special folders (`Pictures`, folders with a `desktop.ini` or Picasa settings) read-only, which NTFS shows on Linux as `r-x`; Linux then refuses to move them or to add or remove anything in them. Apply clears that flag on just the folders an operation needs, retries, and puts it back.

## How It Works

1. **File Scanning**: Walks each specified directory once, computing SHA-256 hashes for new or changed files. Progress is shown as a single overwriting line (`N/~total`, the total being the number of files the database already knew). On Linux, entries are visited in inode order, which is much faster on spinning disks.
2. **Change Detection**: The records already in the database under the directory are loaded in one query and compared in memory; a file whose size and modification time match keeps its stored hash.
3. **Stale Cleanup**: Whatever is left over in the database was not seen on disk. Files are reported and you are offered their removal (along with their directory records); directories that vanished without leaving any recorded file are cleaned up silently.
4. **Directory Hashing**: For each directory, computes a hash based on the names and hashes of its immediate children (files and subdirectories), sorted alphabetically for repeatability. This is done bottom-up in memory so parent hashes incorporate subtree changes, and only rows that actually changed are written, in batched transactions.
5. **Duplicate Detection**: Groups files or directories by hash; reports groups with more than one member, sorted by size.
6. **Interactive Deletion**: With `--delete`, presents each duplicate group and prompts for which copy to keep. Requires typing the full directory path to confirm — no accidental deletions. Removes deleted paths from the database immediately.

## Code Structure

The codebase is split into modules primarily to keep each piece independently testable. Functions that interact with the database, filesystem, and user all have different testing needs, so separating them means tests can be focused and avoid side effects.

- **`main.rs`**: CLI argument parsing (`clap`) and top-level orchestration only. Also contains `build_scan_list`, which determines scan order (canon directory always first).
- **`db.rs`**: Database setup (`setup_schema`, `init_database`), bulk subtree queries (`files_under`, `directories_under`, which use the primary-key index rather than `LIKE`) and batched writes. Isolated here so tests can use an in-memory SQLite connection without touching the filesystem.
- **`hashing.rs`**: `compute_file_hash` and `directory_hash`, a pure function of a directory's children, so directory hashes can be computed in memory and tested without a database.
- **`scan.rs`**: `scan_directory` ties `db` and `hashing` together — it walks the tree once, hashes new/changed files, compares everything against the database in memory, computes directory hashes bottom-up, and writes only what changed in batched transactions. Tested with temp directories and in-memory databases.
- **`duplicates.rs`**: `find_duplicate_files` and `find_duplicate_directories` query the database for hash collisions and handle interactive deletion. Tested by seeding an in-memory database directly, so no filesystem scanning is needed.
- **`plan.rs`**: The `--plan` analysis. Works on in-memory file rows (no database or filesystem), so it is tested with synthetic trees, including an independent replay that checks nothing in a plan can lose content. Its submodule `plan/route.rs` is the `--plan-move` matcher.
- **`apply.rs`**: The `--apply` step. Parses a plan file strictly, re-verifies every entry against the files on disk (never trusting the plan), then carries it out. Tested with temporary directories, including a full plan → apply round trip.
- **`classify.rs`**: File-type classes (media, documents, source, opaque) and the "bag" test that decides whether a folder's files are independent of each other.
- **`labels.rs`**: Turns folder names into photo labels and judges whether a file name is informative; shared by `plan.rs` and `photos.rs`.

## Database Schema

### `files` table
- `path` (TEXT, PRIMARY KEY): Full path to the file
- `hash` (TEXT): SHA-256 hash of the file content
- `size` (INTEGER): File size in bytes
- `modified` (INTEGER): Unix timestamp of last modification

### `directories` table
- `path` (TEXT, PRIMARY KEY): Full path to the directory
- `hash` (TEXT): Computed hash based on immediate children (relative names + content hashes)
- `size` (INTEGER): Total size of all immediate children

## License

MIT