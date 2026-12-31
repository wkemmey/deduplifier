//! File-type classification shared by the planner.
//!
//! What matters for consolidation is not the type itself but whether files in a folder
//! are independent of each other (photos, music, most documents: adding a file can't break
//! the others) or coupled (a source project: the folder is one unit).

use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FileClass {
    Media,
    Document,
    Source,
    /// Large or self-contained blobs: disk images, archives, installers, mail stores.
    Opaque,
    Other,
}

impl FileClass {
    pub const ALL: [FileClass; 5] = [
        FileClass::Media,
        FileClass::Document,
        FileClass::Source,
        FileClass::Opaque,
        FileClass::Other,
    ];

    pub fn name(self) -> &'static str {
        match self {
            FileClass::Media => "media",
            FileClass::Document => "documents",
            FileClass::Source => "source/build",
            FileClass::Opaque => "disk images, archives, installers",
            FileClass::Other => "other",
        }
    }
}

const MEDIA_EXTENSIONS: &[&str] = &[
    "jpg", "jpeg", "jpe", "png", "gif", "bmp", "tif", "tiff", "heic", "heif", "webp", "cr2", "cr3",
    "nef", "arw", "dng", "orf", "rw2", "srf", "thm", "mov", "mp4", "m4v", "avi", "wmv", "mpg",
    "mpeg", "3gp", "mts", "m2ts", "mkv", "mod", "mp3", "m4a", "aac", "flac", "wav", "ogg", "wma",
];

/// Photos and video: what `--sort-photos` files by date. Narrower than `MEDIA_EXTENSIONS`,
/// which also holds music.
const PHOTO_VIDEO_EXTENSIONS: &[&str] = &[
    // images
    "jpg", "jpeg", "png", "gif", "heic", "heif", "tiff", "tif", "bmp", "webp", "cr2", "cr3", "nef",
    "arw", "dng", "orf", "rw2", // video
    "mp4", "mov", "avi", "mkv", "m4v", "3gp", "mts", "m2ts",
    // camera thumbnails (accompany .avi on Canon cameras)
    "thm",
];

/// Files that photo programs and cameras leave next to photos, which nobody wants and which
/// are rebuilt on demand: thumbnail databases, folder settings, HP and Picasa thumbnail
/// indexes, and an iPod's photo cache. Only names this specific count.
const PHOTO_JUNK_NAMES: &[&str] = &[
    "thumbs.db",
    "ehthumbs.db",
    "ehthumbs_vista.db",
    "desktop.ini",
    ".ds_store",
    "picasa.ini",
    ".picasa.ini",
    "zbthumbnail.info",
];

pub fn is_photo_junk(path: &str) -> bool {
    let Some(name) = Path::new(path)
        .file_name()
        .and_then(|n| n.to_str())
        .map(|n| n.to_ascii_lowercase())
    else {
        return false;
    };
    if PHOTO_JUNK_NAMES.contains(&name.as_str()) {
        return true;
    }
    // HP's thumbnail index: hpothb07.dat with a matching hpothb07.tif
    if name.starts_with("hpothb") && (name.ends_with(".dat") || name.ends_with(".tif")) {
        return true;
    }
    // an iPod's photo cache, but not a stray .ithmb elsewhere
    name.ends_with(".ithmb")
        && Path::new(path).components().any(|c| {
            c.as_os_str()
                .to_str()
                .is_some_and(|n| n.eq_ignore_ascii_case("iPod Photo Cache"))
        })
}

pub fn is_photo_or_video(path: &str) -> bool {
    extension_lower(path).is_some_and(|e| PHOTO_VIDEO_EXTENSIONS.contains(&e.as_str()))
}

const VIDEO_EXTENSIONS: &[&str] = &["mp4", "mov", "avi", "mkv", "m4v", "3gp", "mts", "m2ts"];

/// A photo rather than a video (camera thumbnails count as photos).
pub fn is_still_image(path: &str) -> bool {
    is_photo_or_video(path) && !extension_lower(path).is_some_and(|e| VIDEO_EXTENSIONS.contains(&e.as_str()))
}

const DOCUMENT_EXTENSIONS: &[&str] = &[
    "doc", "docx", "xls", "xlsx", "ppt", "pptx", "pdf", "txt", "rtf", "odt", "ods", "odp", "csv",
    "pub", "vsd", "vsdx", "md",
];

const SOURCE_EXTENSIONS: &[&str] = &[
    "rb", "py", "js", "ts", "java", "c", "cpp", "cc", "h", "hpp", "cs", "vb", "php", "pl", "sh",
    "sql", "html", "htm", "css", "xml", "erb", "asp", "aspx", "ascx", "sln", "csproj", "vbproj",
    "yml", "yaml", "json", "class", "jar", "pdb", "gem", "rs", "go", "lua",
    // older Windows/Mac development tools
    "pas", "dfm", "dpr", "frm", "bas", "cls", "vbp", "vbg", "ctl", "asm", "swift", "kt", "scala",
    "groovy", "bat", "cmd", "ps1", "rc", "resx", "cshtml",
];

const OPAQUE_EXTENSIONS: &[&str] = &[
    "vhd", "vdi", "vmdk", "vmem", "iso", "img", "pst", "ost", "gho", "ghs", "zip", "gz", "tar",
    "tgz", "7z", "rar", "ipa", "exe", "msi", "dmg", "bak",
];

/// Housekeeping files that may sit in any folder without changing what the folder is.
const NEUTRAL_FILE_NAMES: &[&str] = &[
    "thumbs.db",
    "desktop.ini",
    ".ds_store",
    "picasa.ini",
    ".picasa.ini",
    "zbthumbnail.info",
    "albumartsmall.jpg",
    "albumart.jpg",
];

fn extension_lower(path: &str) -> Option<String> {
    Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.to_ascii_lowercase())
}

// ---------------------------------------------------------------------------
// Projects and junk
// ---------------------------------------------------------------------------

/// File names (lowercase) that mark the folder holding them as the root of a source project.
const PROJECT_MARKER_NAMES: &[&str] = &[
    "makefile", "gemfile", "rakefile", "package.json", "pom.xml", "build.xml", "build.gradle",
    "cmakelists.txt", "web.config", "global.asax", "manage.py", "setup.py", "cargo.toml",
    "go.mod", "composer.json", ".project",
];

const PROJECT_MARKER_EXTENSIONS: &[&str] = &["sln", "csproj", "vbproj", "vcproj", "dsp", "dsw"];

/// True if a file with this name marks its folder as the root of a source project.
/// (A `.git` folder also does; the planner looks for that in the path.)
pub fn is_project_marker(path: &str) -> bool {
    let name = Path::new(path)
        .file_name()
        .and_then(|n| n.to_str())
        .map(|n| n.to_ascii_lowercase());
    name.is_some_and(|n| PROJECT_MARKER_NAMES.contains(&n.as_str()))
        || extension_lower(path).is_some_and(|e| PROJECT_MARKER_EXTENSIONS.contains(&e.as_str()))
}

/// Folders that are regenerable or system clutter rather than content you made.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum JunkKind {
    AppBundle,
    LightroomPreviews,
    IphotoDerived,
    Trash,
    MacMetadata,
}

impl JunkKind {
    pub fn name(self) -> &'static str {
        match self {
            JunkKind::AppBundle => "application bundle (.app)",
            JunkKind::LightroomPreviews => "Lightroom previews (.lrdata)",
            JunkKind::IphotoDerived => "iPhoto previews/thumbnails/data",
            JunkKind::Trash => "recycle bin, trash or system folder",
            JunkKind::MacMetadata => "macOS metadata folder",
        }
    }
}

/// What kind of junk, if any, a folder is, judged from its name and its parent's name.
pub fn junk_kind(name: &str, parent_name: Option<&str>) -> Option<JunkKind> {
    let name = name.to_ascii_lowercase();
    let parent = parent_name.map(|p| p.to_ascii_lowercase());
    if name.ends_with(".app") {
        return Some(JunkKind::AppBundle);
    }
    if name.ends_with(".lrdata") {
        return Some(JunkKind::LightroomPreviews);
    }
    if matches!(
        name.as_str(),
        "previews" | "thumbnails" | "data" | "data.noindex"
    ) && parent
        .as_deref()
        .is_some_and(|p| p.contains("iphoto library") || p.ends_with(".photolibrary"))
    {
        return Some(JunkKind::IphotoDerived);
    }
    let found_n = name
        .strip_prefix("found.")
        .is_some_and(|rest| !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit()));
    if matches!(
        name.as_str(),
        "$recycle.bin" | "recycler" | ".trashes" | "system volume information"
    ) || name.starts_with(".trash-")
        || found_n
    {
        return Some(JunkKind::Trash);
    }
    if matches!(
        name.as_str(),
        "__macosx" | ".appledouble" | ".spotlight-v100" | ".fseventsd" | ".temporaryitems"
            | ".documentrevisions-v100"
    ) {
        return Some(JunkKind::MacMetadata);
    }
    None
}

pub fn is_neutral(path: &str) -> bool {
    let Some(name) = Path::new(path)
        .file_name()
        .and_then(|n| n.to_str())
        .map(|n| n.to_ascii_lowercase())
    else {
        return false;
    };
    NEUTRAL_FILE_NAMES.contains(&name.as_str())
        // thumbnails Windows Media Player writes next to every album
        || (name.starts_with("albumart_")
            && (name.ends_with("_large.jpg") || name.ends_with("_small.jpg")))
}

pub fn classify(path: &str) -> FileClass {
    let Some(ext) = extension_lower(path) else {
        return FileClass::Other;
    };
    let ext = ext.as_str();
    if MEDIA_EXTENSIONS.contains(&ext) {
        FileClass::Media
    } else if DOCUMENT_EXTENSIONS.contains(&ext) {
        FileClass::Document
    } else if SOURCE_EXTENSIONS.contains(&ext) {
        FileClass::Source
    } else if OPAQUE_EXTENSIONS.contains(&ext) {
        FileClass::Opaque
    } else {
        FileClass::Other
    }
}

/// A folder counts as media if at least this fraction of its files are media.
const MEDIA_FRACTION: f64 = 0.99;

/// True if (almost) every file is media, housekeeping files ignored. A few files with
/// unrecognised names (say, photos that lost their extension) don't change what the folder
/// is; the caller must still make sure those files' content is covered before relying on
/// this, because only the content matters for such folders, not where each file sits.
pub fn is_mostly_media<'a>(paths: impl IntoIterator<Item = &'a str>) -> bool {
    let (mut media, mut total) = (0usize, 0usize);
    for path in paths {
        if is_neutral(path) {
            continue;
        }
        total += 1;
        if classify(path) == FileClass::Media {
            media += 1;
        }
    }
    media > 0 && media as f64 >= MEDIA_FRACTION * total as f64
}

/// Folder-name endings of macOS bundles and project packages: each is one thing whose parts
/// belong together (an installer, an iMovie project, a framework), even though it is a folder.
const BUNDLE_SUFFIXES: &[&str] = &[
    ".pkg", ".mpkg", ".rcproject", ".bundle", ".framework", ".plugin", ".kext", ".prefpane",
    ".wdgt", ".xcodeproj", ".xcworkspace",
];

/// True if `path` is inside (or is) a bundle folder.
pub fn in_bundle(path: &str) -> bool {
    Path::new(path).components().any(|c| {
        c.as_os_str().to_str().is_some_and(|name| {
            let name = name.to_ascii_lowercase();
            BUNDLE_SUFFIXES.iter().any(|s| name.ends_with(s))
        })
    })
}

/// Almost all of a folder must be one kind of file for it to have a dominant kind.
const DOMINANT_FRACTION: f64 = 0.95;

/// The one kind of file (media or documents) that almost all of a folder consists of, if any.
/// Housekeeping files are ignored.
pub fn dominant_class<'a>(paths: impl IntoIterator<Item = &'a str>) -> Option<FileClass> {
    let (mut media, mut documents, mut total) = (0usize, 0usize, 0usize);
    for path in paths {
        if is_neutral(path) {
            continue;
        }
        total += 1;
        match classify(path) {
            FileClass::Media => media += 1,
            FileClass::Document => documents += 1,
            _ => {}
        }
    }
    let enough = |n: usize| total > 0 && n as f64 >= DOMINANT_FRACTION * total as f64;
    if enough(media) {
        Some(FileClass::Media)
    } else if enough(documents) {
        Some(FileClass::Document)
    } else {
        None
    }
}

/// Formats that count as source by extension but turn up as plain data everywhere (an iTunes
/// library's `.xml`, a settings `.json`), so they do not make a folder a project. Real
/// projects are caught by their marker files.
const DATA_FORMAT_EXTENSIONS: &[&str] = &["xml", "json", "yml", "yaml"];

/// Folders full of web code that are really media content (an iTunes LP): their contents
/// are ignored when deciding whether a folder is a project.
const DATA_BUNDLE_SUFFIXES: &[&str] = &[".itlp"];

fn in_data_bundle(path: &str) -> bool {
    Path::new(path).components().any(|c| {
        c.as_os_str().to_str().is_some_and(|name| {
            let name = name.to_ascii_lowercase();
            DATA_BUNDLE_SUFFIXES.iter().any(|s| name.ends_with(s))
        })
    })
}

/// Files that only work next to the other files of the program they belong to.
const PROGRAM_EXTENSIONS: &[&str] = &["dll", "ocx", "sys", "so", "dylib"];

/// True if the folder's files are independent of each other, so adding files to it, or
/// taking some away once they are safe elsewhere, can't break the rest: it has at least one
/// file (housekeeping files ignored), no project marker (`Makefile`, `.sln`, a `.git`
/// folder …), nothing inside a bundle (`.pkg`, `.rcproject` …), no program components
/// (`.dll` …) and no source code (a single script is enough to make a folder one thing).
/// Media, documents, archives and files of unrecognised types (an iTunes library's artwork
/// cache, say) all count.
pub fn is_bag<'a>(paths: impl IntoIterator<Item = &'a str>) -> bool {
    let mut total = 0usize;
    for path in paths {
        if is_neutral(path) {
            continue;
        }
        if is_project_marker(path)
            || in_bundle(path)
            || Path::new(path).components().any(|c| c.as_os_str() == ".git")
            || extension_lower(path).is_some_and(|e| PROGRAM_EXTENSIONS.contains(&e.as_str()))
        {
            return false;
        }
        if in_data_bundle(path) {
            continue;
        }
        let data_format = extension_lower(path).is_some_and(|e| DATA_FORMAT_EXTENSIONS.contains(&e.as_str()));
        if classify(path) == FileClass::Source && !data_format {
            return false;
        }
        total += 1;
    }
    total > 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_by_extension_case_insensitively() {
        assert_eq!(classify("/a/IMG_1.JPG"), FileClass::Media);
        assert_eq!(classify("/a/Budget.XLS"), FileClass::Document);
        assert_eq!(classify("/a/main.rs"), FileClass::Source);
        assert_eq!(classify("/a/disk.vmdk"), FileClass::Opaque);
        assert_eq!(classify("/a/Makefile"), FileClass::Other);
    }

    #[test]
    fn housekeeping_files_do_not_spoil_a_media_or_bag_folder() {
        assert!(is_mostly_media(["/a/1.jpg", "/a/Thumbs.db"]));
        assert!(is_mostly_media(["/a/1.jpg", "/a/AlbumArt_{ABC-1}_Large.jpg", "/a/AlbumArtSmall.jpg"]));
        assert!(!is_mostly_media(["/a/Thumbs.db"]));
        assert!(is_bag(["/a/1.jpg", "/a/notes.doc"]));
        assert!(!is_mostly_media(["/a/1.jpg", "/a/notes.doc"]));
    }

    #[test]
    fn a_handful_of_unrecognised_files_in_a_big_photo_folder_is_still_media() {
        let mut files: Vec<String> = (0..200).map(|i| format!("/a/IMG_{i}.jpg")).collect();
        files.push("/a/DSCN3891[1].".to_string());
        assert!(is_mostly_media(files.iter().map(String::as_str)));
        files.extend((0..10).map(|i| format!("/a/mystery{i}")));
        assert!(!is_mostly_media(files.iter().map(String::as_str)));
        // such a folder is no longer "mostly media", but its files are still independent
        assert!(is_bag(files.iter().map(String::as_str)));
    }

    #[test]
    fn a_bag_is_any_folder_of_independent_files() {
        // an iTunes library: artwork cache files of a type nobody recognises
        assert!(is_bag(["/a/1.mp3", "/a/x.itc2", "/a/y.itc", "/a/iTunes Library.itl", "/a/readme"]));
        assert!(is_bag(["/a/setup.exe", "/a/disk.iso", "/a/notes.doc"]));
        // an iTunes library's data formats and its iTunes LP packages are not source code
        assert!(is_bag(["/a/iTunes Music Library.xml", "/a/x.itc", "/a/settings.json"]));
        assert!(is_bag([
            "/a/Album.itlp/src/main.js",
            "/a/Album.itlp/css/style.css",
            "/a/song.m4a",
        ]));
    }

    #[test]
    fn source_projects_and_programs_are_not_bags() {
        assert!(!is_bag(["/a/1.jpg", "/a/main.rs"]));
        // a single script is enough: the folder is then one thing (a game profile, a project)
        let mut files: Vec<String> = (0..60).map(|i| format!("/a/d{i}.sav")).collect();
        files.push("/a/profile.lua".to_string());
        assert!(!is_bag(files.iter().map(String::as_str)));
        assert!(!is_bag(["/a/1.jpg", "/a/Makefile"]));
        assert!(!is_bag(["/a/app.exe", "/a/lib.dll", "/a/data.bin"]));
        assert!(!is_bag(["/a/.git/config", "/a/notes.txt"]));
        assert!(!is_bag(["/a/Form1.frm", "/a/Module1.bas", "/a/readme.txt"]));
        assert!(!is_bag(["/a/Thumbs.db"]));
        // installers and project packages are folders that belong together
        assert!(!is_bag(["/a/Setup.pkg/Contents/Archive.pax.gz", "/a/Setup.pkg/Contents/Info.plist"]));
        assert!(!is_bag(["/a/Movies/Trip.rcproject/Project", "/a/Movies/notes.txt"]));
        assert!(in_bundle("/dl/Setup.mpkg/Contents/x"));
        assert!(!in_bundle("/dl/Setup/Contents/x.jpg"));
    }

    #[test]
    fn a_dominant_kind_needs_almost_every_file() {
        assert_eq!(dominant_class(["/a/1.jpg", "/a/2.jpg", "/a/Thumbs.db"]), Some(FileClass::Media));
        assert_eq!(dominant_class(["/a/1.doc", "/a/2.xls"]), Some(FileClass::Document));
        let mut mixed: Vec<String> = (0..10).map(|i| format!("/a/{i}.jpg")).collect();
        mixed.push("/a/notes.doc".to_string());
        assert_eq!(dominant_class(mixed.iter().map(String::as_str)), None);
        assert_eq!(dominant_class(["/a/x.itc2", "/a/y.itc"]), None);
        assert_eq!(dominant_class(["/a/Thumbs.db"]), None);
    }

    #[test]
    fn photo_leftovers_are_recognised_by_exact_name() {
        for path in [
            "/a/Thumbs.db", "/a/THUMBS.DB", "/a/Picasa.ini", "/a/.picasa.ini", "/a/ZbThumbnail.info",
            "/a/hpothb07.dat", "/a/hpothb07.tif", "/a/.DS_Store", "/a/desktop.ini",
            "/a/iPod Photo Cache/F1/F1019.ithmb",
        ] {
            assert!(is_photo_junk(path), "{path}");
        }
        for path in [
            "/a/IMG_1.jpg", "/a/scan.tif", "/a/notes.dat", "/a/F1019.ithmb", "/a/hpothb.jpg", "/a/data.db",
        ] {
            assert!(!is_photo_junk(path), "{path}");
        }
    }

    #[test]
    fn project_markers_are_recognised() {
        for path in ["/p/Gemfile", "/p/MAKEFILE", "/p/app.sln", "/p/x.csproj", "/p/package.json"] {
            assert!(is_project_marker(path), "{path}");
        }
        for path in ["/p/photo.jpg", "/p/notes.txt", "/p/main.rs"] {
            assert!(!is_project_marker(path), "{path}");
        }
    }

    #[test]
    fn junk_folders_are_recognised_by_name() {
        assert_eq!(junk_kind("iMovie.app", None), Some(JunkKind::AppBundle));
        assert_eq!(junk_kind("Catalog Previews.lrdata", None), Some(JunkKind::LightroomPreviews));
        assert_eq!(junk_kind("$RECYCLE.BIN", None), Some(JunkKind::Trash));
        assert_eq!(junk_kind(".Trash-1000", None), Some(JunkKind::Trash));
        assert_eq!(junk_kind("found.000", None), Some(JunkKind::Trash));
        assert_eq!(junk_kind("__MACOSX", None), Some(JunkKind::MacMetadata));
        // "Data" and "Previews" are only junk inside an iPhoto library
        assert_eq!(junk_kind("Previews", Some("iPhoto Library")), Some(JunkKind::IphotoDerived));
        assert_eq!(junk_kind("Data.noindex", Some("iPhoto Library")), Some(JunkKind::IphotoDerived));
        assert_eq!(junk_kind("Data", Some("Reports")), None);
        assert_eq!(junk_kind("Originals", Some("iPhoto Library")), None);
        assert_eq!(junk_kind("Modified", Some("iPhoto Library")), None);
        assert_eq!(junk_kind("found.txt", None), None);
    }
}
