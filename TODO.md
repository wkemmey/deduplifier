update according to style guide

do i want to allow interactive deletion of duplicate files in the same manner as directories?

compile for windows

cargo run -- --delete --similarity 0.85 --canon /home/whit/Dropbox/photos/pictures2016 /home/whit/Dropbox/photos/20100617_backup/

ls -a **/{ZbThumbnail.info,Picasa.ini,Thumbs.db,desktop.ini,.DS_Store}

rm -rf **/{ZbThumbnail.info,Picasa.ini,Thumbs.db,desktop.ini,.DS_Store}

ls -a **/{hpothb*.tif,hpothb*.dat}

rm -rf **/{hpothb*.tif,hpothb*.dat}



Options:
      --dup-dirs                  find duplicate directories and optionally delete them (see --delete)
      --dup-files                 find duplicate files
      --similarity [<THRESHOLD>]  find and interactively merge similar (but non-identical) directories; optionally specify a similarity threshold (0.0–1.0, default 0.85)
      --merge                     merge two directory trees together
      --sort-photos               sort photos into a date-based folder hierarchy
      --database <DATABASE>       database file path [default: deduplifier.db]
      --canon <CANON>             canonical directory: when a duplicate exists under this path, auto-select it as the one to keep
      --delete                    interactively delete duplicate directories (used with --dup-dirs)
      --no-confirmation           skip per-deletion confirmation prompts when --canon has auto-selected the keeper
  -h, --help                      Print help




  add --prune, which deletes all files in a directory tree that have duplicates elsewhere -- just thinking about this, not sure yet




remember to put updated direnv.nix in nixos config project

do i want to rename should_update_file to something that makes more sense and is more readable?

run tests on windows

should count_files be moved to main, or wherever the gui code is?


## Interactive TUI (future idea)

Two options for adding an interactive shell UI (directory picker, operation selector, progress display, conflict prompts):

1. **`inquire` (wizard/prompt style):** Easiest. Provides fuzzy multi-select, confirms, and prompts out of the box. Directory picking would be a fuzzy-filtered multi-select over a walked directory tree. ~1 day of work. No full-screen UI, just guided prompts in sequence.

2. **`ratatui` + `crossterm` (full TUI):** Full-screen terminal UI with layout, widgets, and keyboard navigation. Directory picker would need to be hand-rolled (no built-in widget). Logic callbacks (`on_progress`, `on_event`, etc.) map cleanly to TUI updates. Long-running operations would need a background thread + `mpsc` channel to keep the UI responsive. ~3–5 days of work.





similar.rs currently has no DB awareness in its merge — it copies files but doesn't update the DB. This is noted in the printed message ("re-run without --similarity to detect exact duplicates"), so it's a known limitation, not a bug. But it's worth calling out as a gap.




UI mixed with logic in similar.rs and duplicates.rs — you have this in your TODO already. find_similar_directories interleaves computation with println!, stdin.lock(), and prompting. This is the most substantive remaining architectural issue.


photos.rs has similar UI/logic mixing — sort_photos both does DB operations and prints progress.



The build-windows script in devenv will now work too since it runs the same command. The one caveat: the nix store path in config.toml is hardcoded — if you garbage collect and it disappears, you'd need to re-run nix build nixpkgs#pkgsCross.mingwW64.windows.pthreads to restore it. We could make this more robust, but it works for now.






The one thing to be aware of: any tests that use hardcoded Unix paths like /a/b/c will fail on Windows. We discussed this before — the DB-only tests in db.rs and duplicates.rs are safe (paths are just strings in SQLite), but any test that does actual filesystem operations with Unix paths would fail. You'd want to look at those before running on Windows for the first time.





cargo run -- "/home/whit/Dropbox/kemmey2016/family/Family/Pictures to Send/" --sort-photos --canon /home/whit/Dropbox/photos/ --delete --no-confirmation




sort_photos should not resort photos every time, it's too slow.  maybe assume canon is already sorted?  if you want to sort it, you can specify it both places?  but probably have to at least scan it every time, or do i need to?  not sure that sorting depends on what's in the database




--merge leaves shortcuts behind--why doesn't it delete them, and how can we fix



consider: 
What I'd try first (cheap, safe, makes the flag less necessary)

Time one rescan of a subtree to see where the time goes. Compare walking only with find against a full run.
Merge the three walks into one. Reuse walkdir's entry.metadata() instead of extra stats, and collect the directory list during the first walk.
Drop or cache the count_files pre-walk. It only feeds the progress bar, so an estimate from the last scan would do.
Wrap the scan in one SQLite transaction. Load the root's file records into a HashMap once instead of two queries per file.
Check the page cache. If RAM is limited, a second walk of 8TB of metadata can't stay cached, which is why the walk count matters.
After those, a rescan is one metadata pass. It may still take a while on 8TB of spinning disk, so --skip-scan would still be worth having.







What a no-change rescan does in the directory-hash pass

child_directories does a full table scan per directory. It uses path LIKE 'dir/%' AND path NOT LIKE 'dir/%/%'. EXPLAIN QUERY PLAN shows SCAN directories, because SQLite's case-insensitive LIKE can't use the primary-key index. One call takes about 40 ms with the file in cache. Times 282,802 directories, that is roughly 3 hours of pure CPU per rescan. It grows quadratically with the number of directories.
upsert_directory runs for every directory on every rescan. It is an autocommit INSERT OR REPLACE with no transaction around the pass. Each of the 282,802 writes costs its own fsync, even when nothing changed.
Neither cost is related to the spinning disks. This pass runs after the file walk, so the rescan time is the walks plus this overhead.

Fixes, in order of payoff

Fix the child-directory lookup. Use an index-friendly range query (path >= 'dir/' AND path < 'dir0', then filter out grandchildren). Better, keep the directory hashes in memory during the pass, since the loop is already bottom-up, and skip the DB read entirely.
Wrap the directory pass in one transaction. Also skip the upsert when the hash and size are unchanged.
Do the earlier items from before. That means merging the three walks, dropping the count_files pre-walk, and batching the file lookups.
These changes alone might take rescans from many hours to the cost of one metadata walk. That would make --skip-scan much less necessary.

Do you want me to implement fixes 1 and 2 first? I'd add a test that checks the directory hashes are identical before and after.










Right, with one correction: it only happens for MERGE, not SORT.

MERGE: every file that exists only in from is copied into into, and then the whole from folder is quarantined. On the same disk, those files exist twice until you empty dedup_quarantine. Across disks, the copy lands on the destination disk and the original stays in the source disk's quarantine.
SORT: photos are moved, not copied. On one disk that is a rename. Across disks the copy is deleted from the source once it checks out, so the extra space is only momentary. The duplicates it removes were already duplicates, so quarantining them adds nothing.
Space freed: nothing is freed until you empty dedup_quarantine. After that, a MERGE frees the space of the files that were already in into, which is the point of merging.
Disk nearly full: a MERGE into a disk with little free space can run out of room partway through. The failed copy leaves the source untouched, and you can re-run the plan after freeing some space. I could add a check at dry-run time that totals the unique files to be copied per destination disk and compares that with the free space there. Tell me if you want it.
Same-disk MERGE: I could make it move the unique files with a rename instead of copying them and then quarantining the source. That would avoid the extra copy and make big merges much faster. The cost is that from would be partly emptied, and the plan would have to prove the move is safe before touching it. I haven't built that, so say if you want it.



turn family into git repo



cargo run -- --sort-photos --labels --delete --no-confirmation --canon "/run/media/whit/Seagate Backup Plus Drive/kemmey2016/photos" "/run/media/whit/Seagate Backup Plus Drive/kemmey2016/pictures"

cargo run -- --sort-photos --labels --delete --no-confirmation --canon "/run/media/whit/Seagate Backup Plus Drive/kemmey2016/photos" "/run/media/whit/Seagate Backup Plus Drive/kemmey2016/family/Family/Photos--editable"

