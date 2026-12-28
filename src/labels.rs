//! Turning folder and file names into reusable meaning.
//!
//! Photos often sit in folders such as `Megan's birthday` or `maine vacation`; the folder
//! name is information worth keeping when files are reorganised by date. This module
//! decides which ancestor folder (if any) is the label for a file, normalises it, and
//! judges whether a file name is informative or just a camera counter (`IMG_1234`).

const SEP: char = std::path::MAIN_SEPARATOR;
use std::sync::OnceLock;

/// A label is searched for in the file's folder and at most this many levels in total.
const MAX_ANCESTORS: usize = 3;
const MAX_LABEL_LEN: usize = 60;

/// Words that say nothing about the content of a folder.
const GENERIC_WORDS: &[&str] = &[
    "pictures", "picture", "photos", "photo", "pics", "pic", "images", "image", "my", "originals",
    "original", "masters", "master", "modified", "edited", "edit", "to", "be", "camera", "dcim",
    "canon", "nikon", "apple", "media", "hpaio", "new", "folder", "misc", "unsorted", "data",
    "previews", "thumbnails", "import", "imports", "imported", "upload", "uploads", "download",
    "downloads", "backup", "backups", "iphoto", "library", "export", "exported", "from", "copy",
    "temp", "tmp", "untitled", "album", "albums", "documents", "document", "more", "icloud",
    "video", "videos", "movies", "a", "b", "c", "d", "editable", "noindex", "laptop", "desktop",
    "pc", "computer", "phone", "iphone", "android", "scans", "scan", "frombackup",
];

static EXTRA_GENERIC_WORDS: OnceLock<Vec<String>> = OnceLock::new();

/// Add words (owner, machine and backup names that only this user knows) that should never
/// become a label. Call once at startup; later calls are ignored.
pub fn set_extra_generic_words(words: &[String]) {
    let _ = EXTRA_GENERIC_WORDS.set(
        words
            .iter()
            .map(|w| normalize(w))
            .filter(|w| !w.is_empty())
            .collect(),
    );
}

const MONTHS: &[&str] = &[
    "jan", "january", "feb", "february", "mar", "march", "apr", "april", "may", "jun", "june",
    "jul", "july", "aug", "august", "sep", "sept", "september", "oct", "october", "nov",
    "november", "dec", "december",
];

/// Prefixes cameras and phones put in front of a counter.
const CAMERA_PREFIXES: &[&str] = &[
    "img", "dsc", "dscn", "dscf", "dsci", "pict", "pic", "p", "mov", "mvi", "vid", "image",
    "photo", "picture", "dji", "gopr", "gp", "cimg", "imag", "wp", "pxl", "sdc", "copy", "of",
];

/// Lowercase, drop apostrophes, turn every other run of punctuation or spaces into `_`.
pub fn normalize(name: &str) -> String {
    let mut out = String::new();
    let mut last_underscore = true;
    for c in name.chars() {
        if matches!(c, '\'' | '\u{2019}' | '`') {
            continue;
        }
        if c.is_alphanumeric() {
            out.extend(c.to_lowercase());
            last_underscore = false;
        } else if !last_underscore {
            out.push('_');
            last_underscore = true;
        }
    }
    out.trim_end_matches('_').to_string()
}

/// Dates, counters and things like `5k` or `2005a`: digits followed by at most one letter.
fn is_number_like(token: &str) -> bool {
    let digits = token.chars().take_while(|c| c.is_ascii_digit()).count();
    digits > 0 && token.chars().skip(digits).count() <= 1
}

fn is_generic_word(token: &str) -> bool {
    let word = token.trim_start_matches(|c: char| c.is_ascii_digit());
    GENERIC_WORDS.contains(&word)
        || MONTHS.contains(&word)
        || (word.len() > 4 && word.starts_with("from"))
        || EXTRA_GENERIC_WORDS
            .get()
            .is_some_and(|extra| extra.iter().any(|w| w == word))
}

/// Words a label should not end on.
const DANGLING_WORDS: &[&str] = &["of", "the", "and", "at", "in", "on", "for", "to", "with", "a"];

/// Throwaway names like `ooo`, `bbb` or `fd` are not descriptions.
fn is_junk_label(label: &str) -> bool {
    let mut chars = label.chars();
    label.chars().count() <= 2
        || chars
            .next()
            .is_some_and(|first| label.chars().all(|c| c == first))
}

/// The label a single folder name contributes, or `None` if it carries no information
/// (`Pictures`, `Originals`, `to_be_edited`, `2006_11_13`, `Dec 11, 2005_8`, …).
pub fn label_from_dir_name(name: &str) -> Option<String> {
    let normalized = normalize(name);
    let tokens: Vec<&str> = normalized
        .split('_')
        .filter(|t| !t.is_empty() && !is_number_like(t))
        .collect();
    let first = tokens.iter().position(|t| !is_generic_word(t))?;
    let mut last = tokens.iter().rposition(|t| !is_generic_word(t))?;
    // "Fourth of July" must not become "fourth_of": keep the month it ends on, or drop the dangling word
    while last > first && DANGLING_WORDS.contains(&tokens[last]) {
        if tokens.get(last + 1).is_some_and(|t| MONTHS.contains(t)) {
            last += 1;
            break;
        }
        last -= 1;
    }

    let mut label = String::new();
    for token in &tokens[first..=last] {
        if !label.is_empty() {
            if label.len() + 1 + token.len() > MAX_LABEL_LEN {
                break;
            }
            label.push('_');
        }
        label.push_str(token);
    }
    if is_junk_label(&label) {
        return None;
    }
    Some(label)
}

fn parent(path: &str) -> Option<&str> {
    path.rfind(SEP).map(|i| &path[..i])
}

/// The label for content held in `dir`: the nearest informative folder name among `dir`
/// and its next two ancestors, never looking at or above any of `roots`.
pub fn label_for_dir(dir: &str, roots: &[String]) -> Option<String> {
    let mut current = dir;
    for _ in 0..MAX_ANCESTORS {
        if roots.iter().any(|r| r.trim_end_matches(SEP) == current) {
            return None;
        }
        let name = current.rsplit(SEP).next().unwrap_or(current);
        if let Some(label) = label_from_dir_name(name) {
            return Some(label);
        }
        current = parent(current)?;
    }
    None
}

pub fn label_for_file(path: &str, roots: &[String]) -> Option<String> {
    label_for_dir(parent(path)?, roots)
}

fn label_rank(label: &str) -> (usize, usize) {
    (label.split('_').count(), label.len())
}

/// Pick the more informative of two optional labels; the existing one wins ties.
pub fn prefer_label(existing: Option<String>, candidate: Option<String>) -> Option<String> {
    match (existing, candidate) {
        (None, c) => c,
        (e, None) => e,
        (Some(e), Some(c)) => Some(if label_rank(&c) > label_rank(&e) { c } else { e }),
    }
}

/// True for names that are only a camera counter (`IMG_1234`, `DSC01234 (2)`, `20100717_123456`).
pub fn is_generic_file_stem(stem: &str) -> bool {
    normalize(stem)
        .split('_')
        .filter(|t| !t.is_empty())
        .all(|t| {
            if t.chars().all(|c| c.is_ascii_digit()) || CAMERA_PREFIXES.contains(&t) {
                return true;
            }
            let letters = t.trim_end_matches(|c: char| c.is_ascii_digit());
            !letters.is_empty() && letters.len() < t.len() && CAMERA_PREFIXES.contains(&letters)
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roots() -> Vec<String> {
        vec![format!("{SEP}src")]
    }

    fn path(p: &str) -> String {
        format!("{SEP}src{SEP}{}", p.replace('/', &SEP.to_string()))
    }

    #[test]
    fn a_label_does_not_end_on_a_dangling_word() {
        assert_eq!(label_from_dir_name("Fourth of July").as_deref(), Some("fourth_of_july"));
        assert_eq!(label_from_dir_name("Trip to 2006").as_deref(), Some("trip"));
        assert_eq!(label_from_dir_name("Day at the Beach").as_deref(), Some("day_at_the_beach"));
    }

    #[test]
    fn normalize_lowercases_drops_apostrophes_and_joins_with_underscores() {
        assert_eq!(normalize("Megan's Birthday!"), "megans_birthday");
        assert_eq!(normalize("  a -- b  "), "a_b");
    }

    #[test]
    fn descriptive_names_become_labels() {
        assert_eq!(label_from_dir_name("Megan's birthday").as_deref(), Some("megans_birthday"));
        assert_eq!(label_from_dir_name("maine vacation").as_deref(), Some("maine_vacation"));
        assert_eq!(
            label_from_dir_name("2015_09_19_megan_wedding_from_uncle_jere").as_deref(),
            Some("megan_wedding_from_uncle_jere")
        );
        assert_eq!(label_from_dir_name("20010829--Megan's birthday party").as_deref(), Some("megans_birthday_party"));
        assert_eq!(label_from_dir_name("5k, women's conference").as_deref(), Some("womens_conference"));
    }

    #[test]
    fn generic_date_and_housekeeping_names_carry_no_label() {
        for name in [
            "Pictures", "Originals", "Modified", "to_be_edited", "My Pictures", "2006_11_13",
            "Dec 11, 2005_8", "2005a", "100CANON", "103hpaio", "iphoto_export", "photos_canon_20120421",
            "New Folder",
        ] {
            assert_eq!(label_from_dir_name(name), None, "{name}");
        }
    }

    #[test]
    fn label_search_skips_generic_levels_but_not_beyond_three() {
        assert_eq!(
            label_for_file(&path("maine vacation/edited/IMG_1.jpg"), &roots()).as_deref(),
            Some("maine_vacation")
        );
        // label four levels up is too far away to be trusted
        assert_eq!(
            label_for_file(&path("maine vacation/a/b/c/IMG_1.jpg"), &roots()),
            None
        );
    }

    #[test]
    fn label_search_never_uses_the_root_itself() {
        let roots = vec![format!("{SEP}src{SEP}maine vacation")];
        let file = path("maine vacation/IMG_1.jpg");
        assert_eq!(label_for_file(&file, &roots), None);
    }

    #[test]
    fn more_informative_label_wins_and_ties_keep_the_existing_one() {
        let pick = |a: Option<&str>, b: Option<&str>| prefer_label(a.map(String::from), b.map(String::from));
        assert_eq!(pick(None, Some("x")).as_deref(), Some("x"));
        assert_eq!(pick(Some("x"), None).as_deref(), Some("x"));
        assert_eq!(pick(Some("maine"), Some("maine_vacation")).as_deref(), Some("maine_vacation"));
        assert_eq!(pick(Some("aaaa_bbbb"), Some("cccc_dddd")).as_deref(), Some("aaaa_bbbb"));
    }

    #[test]
    fn camera_counters_are_generic_names() {
        for stem in ["IMG_1234", "DSC01234", "img0234 (2)", "20100717_123456", "P1000123", "IMG_1234 copy"] {
            assert!(is_generic_file_stem(stem), "{stem}");
        }
        for stem in ["megan_blowing_candles", "IMG_1234_cake", "Altofer wedding 12"] {
            assert!(!is_generic_file_stem(stem), "{stem}");
        }
    }
}
