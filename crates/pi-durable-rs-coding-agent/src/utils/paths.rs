//! - Paths are strings. Names that are not valid UTF-8 are converted lossily.
//! - Node's `path` module is below, as far as this file and `shell.rs` use it: `posix` and `win32` `resolve`,
//!   `normalize`, `join`, `relative` and `isAbsolute`. `node:path` itself follows the real platform, as Node's binds at
//!   load; [`platform`] is `process.platform`, which tests replace with `stub_platform`. The stub holds for the
//!   calling thread only, so tests that run in parallel do not see each other's. The stub exists only with the
//!   `test-hooks` feature, which pi-coding-agent's own tests turn on.
//! - `url.fileURLToPath` is [`file_url_to_path`] for the file URLs `normalizePath` accepts. It throws in
//!   Node, so [`normalize_path`] and [`resolve_path`] return a [`FileUrlToPathError`] with Node's message.
//! - `url.pathToFileURL(path).href` is `path_to_file_url`, which the `url` crate encodes as Node does for ordinary paths.
//! - `getFileRevision` reads `dev`, `ino` and the nanosecond times on Unix. Elsewhere `dev` and `ino` are 0 and the
//!   times are the modification time, which std reads.
//! - `os.homedir()` is `std::env::home_dir()`, which reads `HOME` first as Node does.

#[cfg(feature = "test-hooks")]
use std::cell::Cell;
use std::sync::LazyLock;

use regex::Regex;

use super::child_process::{SpawnSyncOptions, StdioOption, spawn_process_sync};

const UNICODE_SPACES: [char; 14] = [
    '\u{00A0}', '\u{2000}', '\u{2001}', '\u{2002}', '\u{2003}', '\u{2004}', '\u{2005}', '\u{2006}',
    '\u{2007}', '\u{2008}', '\u{2009}', '\u{200A}', '\u{202F}', '\u{205F}',
];
const IDEOGRAPHIC_SPACE: char = '\u{3000}';

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PathInputOptions {
    /// Trim leading/trailing whitespace before normalization.
    pub trim: bool,
    /// Expand leading `~` to a home directory. Defaults to true.
    pub expand_tilde: Option<bool>,
    /// Home directory used for `~` expansion. Defaults to `os.homedir()`.
    pub home_dir: Option<String>,
    /// Normalize unicode space variants to regular spaces.
    pub normalize_unicode_spaces: bool,
}

/// Resolve a path to its canonical (real) form, following symlinks.
/// Falls back to the raw path if resolution fails (e.g. the target does
/// not exist yet), so that callers never crash on missing filesystem
/// entries.
pub fn canonicalize_path(path: &str) -> String {
    match std::fs::canonicalize(path) {
        Ok(real) => real.to_string_lossy().into_owned(),
        Err(_) => path.to_owned(),
    }
}

/// Key for comparing filesystem paths: the resolved absolute path, case-folded
/// on Windows because Windows paths are case-insensitive (`c:\Users` and
/// `C:\Users` are the same directory). NTFS can enable per-directory case
/// sensitivity, but it is rarely used outside WSL interop, so it is ignored
/// here (<https://learn.microsoft.com/en-us/windows/wsl/case-sensitivity>).
/// Does not touch the filesystem; call `canonicalize_path` first when symlinks
/// must compare equal. Use only for comparison, never for display or
/// filesystem access.
pub fn get_path_comparison_key(path: &str) -> String {
    let path_api = get_platform_path_api();
    let resolved_path = path_api.resolve(&[path]);
    if path_api == PathApi::Win32 {
        resolved_path.to_lowercase()
    } else {
        resolved_path
    }
}

/// `node:path` rules for the current platform, read at call time so tests can simulate Windows.
fn get_platform_path_api() -> PathApi {
    if platform() == "win32" {
        PathApi::Win32
    } else {
        PathApi::Posix
    }
}

/// True when both paths name the same location (see `get_path_comparison_key`).
pub fn paths_equal(left: &str, right: &str) -> bool {
    get_path_comparison_key(left) == get_path_comparison_key(right)
}

/// True when `child` is `parent` or inside it (see `get_path_comparison_key`).
pub fn is_path_within(parent: &str, child: &str) -> bool {
    let parent_key = get_path_comparison_key(parent);
    let child_key = get_path_comparison_key(child);
    if child_key == parent_key {
        return true;
    }
    // Filesystem roots (`/`, `C:\`) already end with a separator.
    let path_sep = get_platform_path_api().sep();
    if parent_key.ends_with(path_sep) {
        child_key.starts_with(&parent_key)
    } else {
        child_key.starts_with(&format!("{parent_key}{path_sep}"))
    }
}

/// Replace a leading home directory with `~` for display. Relative paths are returned unchanged.
/// `home_dir` defaults to `os.homedir()`.
pub fn shorten_home_path(path: &str, home_dir: Option<&str>) -> String {
    let home_dir = home_dir.map_or_else(homedir, str::to_owned);
    let path_api = get_platform_path_api();
    if home_dir.is_empty() || !path_api.is_absolute(path) || !is_path_within(&home_dir, path) {
        return path.to_owned();
    }
    let relative_path = path_api.relative(&home_dir, path);
    if relative_path.is_empty() {
        "~".to_owned()
    } else {
        format!("~{}{relative_path}", path_api.sep())
    }
}

pub fn get_file_revision(path: &str) -> Option<String> {
    let stats = std::fs::metadata(path).ok()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let mtime_ns = i128::from(stats.mtime()) * 1_000_000_000 + i128::from(stats.mtime_nsec());
        let ctime_ns = i128::from(stats.ctime()) * 1_000_000_000 + i128::from(stats.ctime_nsec());
        Some(format!(
            "{}:{}:{}:{mtime_ns}:{ctime_ns}",
            stats.dev(),
            stats.ino(),
            stats.size()
        ))
    }
    #[cfg(not(unix))]
    {
        let mtime_ns = stats
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |duration| duration.as_nanos());
        Some(format!("0:0:{}:{mtime_ns}:{mtime_ns}", stats.len()))
    }
}

/// Returns true if the value is NOT a package source (npm:, git:, etc.),
/// a built-in extension (builtin:), or a remote URL protocol. Bare names,
/// relative paths, and file: URLs are considered local.
pub fn is_local_path(value: &str) -> bool {
    let trimmed = pi_durable_rs_js::trim(value);
    // Known non-local prefixes. file: URLs are local paths and are intentionally resolved by resolve_path().
    let non_local = trimmed.starts_with("npm:")
        || trimmed.starts_with("git:")
        || trimmed.starts_with("github:")
        || trimmed.starts_with("http:")
        || trimmed.starts_with("https:")
        || trimmed.starts_with("ssh:")
        || trimmed.starts_with("builtin:");
    !non_local
}

/// Convert Git Bash, MSYS, Cygwin, and WSL drive paths to a form native Windows APIs accept.
pub fn normalize_windows_shell_path(file_path: &str) -> String {
    if !file_path.starts_with('/') || file_path.starts_with("//") || file_path.contains('\\') {
        return file_path.to_owned();
    }
    // `/^\/(?:mnt\/|cygdrive\/)?([a-z])(?:\/(.*))?$/i`: the optional prefix is tried first, then without it.
    let rest = &file_path[1..];
    let matched = ["mnt/", "cygdrive/", ""].iter().find_map(|prefix| {
        let after = strip_prefix_ignore_ascii_case(rest, prefix)?;
        match_drive_path(after)
    });
    let Some((drive, suffix)) = matched else {
        return file_path.to_owned();
    };
    let suffix = suffix.map(|suffix| suffix.replace('/', "\\"));
    format!(
        "{}:\\{}",
        drive.to_ascii_uppercase(),
        suffix.unwrap_or_default()
    )
}

fn strip_prefix_ignore_ascii_case<'a>(value: &'a str, prefix: &str) -> Option<&'a str> {
    let head = value.get(..prefix.len())?;
    head.eq_ignore_ascii_case(prefix)
        .then(|| &value[prefix.len()..])
}

/// `([a-z])(?:\/(.*))?$` with the `i` flag: a drive letter, then nothing or `/` and a rest without line terminators.
fn match_drive_path(value: &str) -> Option<(char, Option<&str>)> {
    let mut chars = value.chars();
    let drive = chars.next().filter(char::is_ascii_alphabetic)?;
    let after = chars.as_str();
    if after.is_empty() {
        return Some((drive, None));
    }
    let suffix = after.strip_prefix('/')?;
    if suffix.contains(['\n', '\r', '\u{2028}', '\u{2029}']) {
        return None;
    }
    Some((drive, Some(suffix)))
}

pub fn normalize_path(
    input: &str,
    options: &PathInputOptions,
) -> Result<String, FileUrlToPathError> {
    let mut normalized = if options.trim {
        pi_durable_rs_js::trim(input).to_owned()
    } else {
        input.to_owned()
    };
    if options.normalize_unicode_spaces {
        normalized = normalized.replace(
            |c: char| UNICODE_SPACES.contains(&c) || c == IDEOGRAPHIC_SPACE,
            " ",
        );
    }
    if platform() == "win32" {
        normalized = normalize_windows_shell_path(&normalized);
    }

    if options.expand_tilde.unwrap_or(true) {
        let home = options.home_dir.clone().unwrap_or_else(homedir);
        if normalized == "~" {
            return Ok(home);
        }
        if normalized.starts_with("~/") || (platform() == "win32" && normalized.starts_with("~\\"))
        {
            return Ok(native::join(&[&home, &normalized[2..]]));
        }
    }

    if normalized.starts_with("file://") {
        return file_url_to_path(&normalized);
    }

    Ok(normalized)
}

/// `base_dir` defaults to `process.cwd()`.
pub fn resolve_path(
    input: &str,
    base_dir: Option<&str>,
    options: &PathInputOptions,
) -> Result<String, FileUrlToPathError> {
    let base_dir = base_dir.map_or_else(cwd, str::to_owned);
    let normalized = normalize_path(input, options)?;
    let normalized_base_dir = normalize_path(&base_dir, &PathInputOptions::default())?;
    Ok(if native::is_absolute(&normalized) {
        native::resolve(&[&normalized])
    } else {
        native::resolve(&[&normalized_base_dir, &normalized])
    })
}

pub fn get_cwd_relative_path(
    file_path: &str,
    cwd: &str,
) -> Result<Option<String>, FileUrlToPathError> {
    let resolved_cwd = resolve_path(cwd, None, &PathInputOptions::default())?;
    let resolved_path = resolve_path(file_path, Some(&resolved_cwd), &PathInputOptions::default())?;
    let relative_path = native::relative(&resolved_cwd, &resolved_path);
    let is_inside_cwd = relative_path.is_empty()
        || (relative_path != ".."
            && !relative_path.starts_with(&format!("..{}", native::SEP))
            && !native::is_absolute(&relative_path));

    Ok(is_inside_cwd.then(|| {
        if relative_path.is_empty() {
            ".".to_owned()
        } else {
            relative_path
        }
    }))
}

pub fn format_path_relative_to_cwd_or_absolute(
    file_path: &str,
    cwd: &str,
) -> Result<String, FileUrlToPathError> {
    let absolute_path = resolve_path(file_path, Some(cwd), &PathInputOptions::default())?;
    let shown = get_cwd_relative_path(&absolute_path, cwd)?.unwrap_or(absolute_path);
    Ok(shown.split(native::SEP).collect::<Vec<_>>().join("/"))
}

/// `/(:\d+(:\d+)?|#L\d+(-L?\d+)?)$/`.
static LINE_SUFFIX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(:[0-9]+(:[0-9]+)?|#L[0-9]+(-L?[0-9]+)?)$").expect("a valid regex")
});

/// URL a terminal can open for a Markdown link href, resolving file paths against cwd; `None` when it points nowhere.
pub fn resolve_link_url(href: &str, cwd: &str) -> Result<Option<String>, FileUrlToPathError> {
    if has_openable_scheme(href) {
        return Ok(Some(href.to_owned()));
    }
    // Agents link files with a line suffix (`a.ts:12`, `a.ts#L12`) that terminals cannot open.
    let file_path = LINE_SUFFIX.replace(href, "");
    if file_path.is_empty() {
        return Ok(None);
    }
    let absolute_path = resolve_path(&file_path, Some(cwd), &PathInputOptions::default())?;
    if !std::path::Path::new(&absolute_path).exists() {
        return Ok(None);
    }
    Ok(path_to_file_url(&absolute_path))
}

/// `/^(https?|mailto|file):/i`.
fn has_openable_scheme(href: &str) -> bool {
    ["http:", "https:", "mailto:", "file:"]
        .iter()
        .any(|scheme| {
            href.get(..scheme.len())
                .is_some_and(|head| head.eq_ignore_ascii_case(scheme))
        })
}

pub fn mark_path_ignored_by_cloud_sync(path: &str) {
    let attrs: &[&str] = match platform() {
        "darwin" => &["com.dropbox.ignored", "com.apple.fileprovider.ignore#P"],
        "linux" => &["user.com.dropbox.ignored"],
        _ => &[],
    };

    let options = SpawnSyncOptions {
        stdio: [StdioOption::Ignore; 3],
        ..SpawnSyncOptions::default()
    };
    for attr in attrs {
        if platform() == "darwin" {
            spawn_process_sync("xattr", &["-w", attr, "1", path], &options);
        } else {
            spawn_process_sync("setfattr", &["-n", attr, "-v", "1", path], &options);
        }
    }
}

// =============================================================================
// Node globals: process.platform, os.homedir(), process.cwd(), url.fileURLToPath
// =============================================================================

#[cfg(feature = "test-hooks")]
thread_local! {
    /// A replacement for `process.platform` on this thread, for tests.
    static PLATFORM_STUB: Cell<Option<&'static str>> = const { Cell::new(None) };
}

/// `process.platform`: `darwin`, `linux`, `win32` and so on, or what `stub_platform` set on this thread.
pub fn platform() -> &'static str {
    #[cfg(feature = "test-hooks")]
    if let Some(platform) = PLATFORM_STUB.with(Cell::get) {
        return platform;
    }
    real_platform()
}

fn real_platform() -> &'static str {
    match std::env::consts::OS {
        "macos" => "darwin",
        "windows" => "win32",
        os => os,
    }
}

/// Replaces `process.platform` for the calling thread; `None` restores it. `node:path` and calls into the operating
/// system keep the real platform's rules.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn stub_platform(platform: Option<&'static str>) {
    PLATFORM_STUB.with(|stub| stub.set(platform));
}

/// `os.homedir()`.
pub(crate) fn homedir() -> String {
    std::env::home_dir()
        .map(|home| home.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// `process.cwd()`.
pub(crate) fn cwd() -> String {
    std::env::current_dir()
        .map(|cwd| cwd.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "/".to_owned())
}

/// An error `url.fileURLToPath` throws, with Node's code and message.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FileUrlToPathError {
    /// `TypeError [ERR_INVALID_URL]`.
    #[error("Invalid URL")]
    InvalidUrl,
    /// `TypeError [ERR_INVALID_FILE_URL_HOST]`.
    #[error("File URL host must be \"localhost\" or empty on {platform}")]
    InvalidFileUrlHost { platform: &'static str },
    /// `TypeError [ERR_INVALID_FILE_URL_PATH]`.
    #[error("{message}")]
    InvalidFileUrlPath { message: &'static str },
    /// `URIError` from `decodeURIComponent`.
    #[error("URI malformed")]
    UriMalformed,
}

impl FileUrlToPathError {
    /// Node's `error.code`; `URIError` has none.
    pub fn code(&self) -> Option<&'static str> {
        match self {
            Self::InvalidUrl => Some("ERR_INVALID_URL"),
            Self::InvalidFileUrlHost { .. } => Some("ERR_INVALID_FILE_URL_HOST"),
            Self::InvalidFileUrlPath { .. } => Some("ERR_INVALID_FILE_URL_PATH"),
            Self::UriMalformed => None,
        }
    }
}

/// `url.fileURLToPath(url)` for a string that starts with `file://`, on the real platform as Node's is.
pub fn file_url_to_path(url: &str) -> Result<String, FileUrlToPathError> {
    let (host, pathname) = parse_file_url(url)?;
    if cfg!(windows) {
        file_url_to_windows_path(&host, &pathname)
    } else {
        file_url_to_posix_path(&host, &pathname)
    }
}

/// `url.pathToFileURL(path).href`, on the real platform as Node's is. `None` for a Windows path no file URL can name,
/// where Node throws.
pub(crate) fn path_to_file_url(path: &str) -> Option<String> {
    let resolved = native::resolve(&[path]);
    // `path.resolve` drops a trailing separator, which Node puts back.
    let is_directory = path.ends_with('/') || (cfg!(windows) && path.ends_with('\\'));
    let url = if is_directory {
        url::Url::from_directory_path(&resolved)
    } else {
        url::Url::from_file_path(&resolved)
    };
    url.ok().map(String::from)
}

/// The WHATWG URL parser's host and serialized path of a `file://` URL.
fn parse_file_url(url: &str) -> Result<(String, String), FileUrlToPathError> {
    // The parser drops ASCII tabs and newlines anywhere, and C0 controls and spaces at the end.
    let cleaned: String = url
        .chars()
        .filter(|c| !matches!(c, '\t' | '\n' | '\r'))
        .collect();
    let cleaned = cleaned.trim_end_matches(|c: char| c <= ' ');
    let rest = cleaned
        .strip_prefix("file://")
        .ok_or(FileUrlToPathError::InvalidUrl)?;
    let rest = rest.split(['?', '#']).next().unwrap_or("");
    let (host, path) = match rest.find(['/', '\\']) {
        Some(index) => (&rest[..index], &rest[index..]),
        None => (rest, ""),
    };
    let host = parse_file_host(host)?;

    // Path segments, with `.` and `..` resolved as the URL parser does.
    let mut segments: Vec<&str> = Vec::new();
    let parts: Vec<&str> = if path.is_empty() {
        vec![""]
    } else {
        path[1..].split(['/', '\\']).collect()
    };
    let last = parts.len() - 1;
    for (index, part) in parts.iter().enumerate() {
        let lower = part.to_ascii_lowercase();
        let is_double_dot = matches!(lower.as_str(), ".." | ".%2e" | "%2e." | "%2e%2e");
        let is_single_dot = matches!(lower.as_str(), "." | "%2e");
        if is_double_dot {
            segments.pop();
            if index == last {
                segments.push("");
            }
        } else if is_single_dot {
            if index == last {
                segments.push("");
            }
        } else {
            segments.push(part);
        }
    }
    Ok((host, format!("/{}", segments.join("/"))))
}

fn parse_file_host(host: &str) -> Result<String, FileUrlToPathError> {
    const FORBIDDEN: &[char] = &[
        '\0', ' ', '#', '/', ':', '<', '>', '?', '@', '[', '\\', ']', '^', '|', '%',
    ];
    let decoded = percent_decode(host).ok_or(FileUrlToPathError::InvalidUrl)?;
    let host = decoded.to_lowercase();
    if host.contains(FORBIDDEN) || host.chars().any(|c| c.is_control()) {
        return Err(FileUrlToPathError::InvalidUrl);
    }
    Ok(if host == "localhost" {
        String::new()
    } else {
        host
    })
}

fn file_url_to_posix_path(host: &str, pathname: &str) -> Result<String, FileUrlToPathError> {
    if !host.is_empty() {
        return Err(FileUrlToPathError::InvalidFileUrlHost {
            platform: real_platform(),
        });
    }
    if pathname.to_ascii_lowercase().contains("%2f") {
        return Err(FileUrlToPathError::InvalidFileUrlPath {
            message: "File URL path must not include encoded / characters",
        });
    }
    percent_decode(pathname).ok_or(FileUrlToPathError::UriMalformed)
}

fn file_url_to_windows_path(host: &str, pathname: &str) -> Result<String, FileUrlToPathError> {
    let lower = pathname.to_ascii_lowercase();
    if lower.contains("%2f") || lower.contains("%5c") {
        return Err(FileUrlToPathError::InvalidFileUrlPath {
            message: "File URL path must not include encoded \\ or / characters",
        });
    }
    let decoded =
        percent_decode(&pathname.replace('/', "\\")).ok_or(FileUrlToPathError::UriMalformed)?;
    if !host.is_empty() {
        return Ok(format!("\\\\{host}{decoded}"));
    }
    let bytes = decoded.as_bytes();
    if bytes.len() < 3 || !bytes[1].is_ascii_alphabetic() || bytes[2] != b':' {
        return Err(FileUrlToPathError::InvalidFileUrlPath {
            message: "File URL path must be absolute",
        });
    }
    Ok(decoded[1..].to_owned())
}

/// `decodeURIComponent`: `None` where it throws, for a `%` without two hex digits or bytes that are not UTF-8.
fn percent_decode(value: &str) -> Option<String> {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let hex = value.get(index + 1..index + 3)?;
            decoded.push(u8::from_str_radix(hex, 16).ok()?);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded).ok()
}

// =============================================================================
// node:path
// =============================================================================

/// `path.posix` or `path.win32`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PathApi {
    Posix,
    Win32,
}

impl PathApi {
    fn sep(self) -> char {
        match self {
            Self::Posix => posix::SEP,
            Self::Win32 => win32::SEP,
        }
    }

    fn resolve(self, paths: &[&str]) -> String {
        match self {
            Self::Posix => posix::resolve(paths),
            Self::Win32 => win32::resolve(paths),
        }
    }

    fn is_absolute(self, path: &str) -> bool {
        match self {
            Self::Posix => posix::is_absolute(path),
            Self::Win32 => win32::is_absolute(path),
        }
    }

    fn relative(self, from: &str, to: &str) -> String {
        match self {
            Self::Posix => posix::relative(from, to),
            Self::Win32 => win32::relative(from, to),
        }
    }
}

/// `node:path` as Node binds it: the real platform's rules.
#[cfg(not(windows))]
pub(crate) use posix as native;
#[cfg(windows)]
pub(crate) use win32 as native;

/// Node's `normalizeString`: resolves `.` and `..` segments and drops empty ones.
fn normalize_string(path: &str, allow_above_root: bool, separators: &[char], sep: &str) -> String {
    let mut segments: Vec<&str> = Vec::new();
    for segment in path.split(separators) {
        match segment {
            "" | "." => {}
            ".." => {
                if segments.last().is_some_and(|last| *last != "..") {
                    segments.pop();
                } else if allow_above_root {
                    segments.push("..");
                }
            }
            segment => segments.push(segment),
        }
    }
    segments.join(sep)
}

/// `path.posix`.
pub(crate) mod posix {
    use super::normalize_string;

    pub(crate) const SEP: char = '/';

    /// `path.posix.isAbsolute(path)`.
    pub(crate) fn is_absolute(path: &str) -> bool {
        path.starts_with('/')
    }

    /// `path.posix.resolve(...paths)`.
    pub(crate) fn resolve(paths: &[&str]) -> String {
        let mut resolved = String::new();
        let mut absolute = false;
        for path in paths.iter().rev() {
            if path.is_empty() {
                continue;
            }
            resolved = if resolved.is_empty() {
                (*path).to_owned()
            } else {
                format!("{path}/{resolved}")
            };
            if is_absolute(path) {
                absolute = true;
                break;
            }
        }
        if !absolute {
            let cwd = super::cwd();
            resolved = if resolved.is_empty() {
                cwd
            } else {
                format!("{cwd}/{resolved}")
            };
        }
        let normalized = normalize_string(&resolved, false, &['/'], "/");
        format!("/{normalized}")
    }

    /// `path.posix.normalize(path)`.
    #[cfg_attr(
        all(windows, not(test)),
        expect(
            dead_code,
            reason = "Windows resolves with win32's; the other platforms and the tests use these"
        )
    )]
    pub(crate) fn normalize(path: &str) -> String {
        if path.is_empty() {
            return ".".to_owned();
        }
        let absolute = is_absolute(path);
        let trailing_separator = path.ends_with('/');
        let mut normalized = normalize_string(path, !absolute, &['/'], "/");
        if normalized.is_empty() {
            if absolute {
                return "/".to_owned();
            }
            return if trailing_separator { "./" } else { "." }.to_owned();
        }
        if trailing_separator {
            normalized.push('/');
        }
        if absolute {
            format!("/{normalized}")
        } else {
            normalized
        }
    }

    /// `path.posix.join(...parts)`.
    #[cfg_attr(
        all(windows, not(test)),
        expect(
            dead_code,
            reason = "Windows resolves with win32's; the other platforms and the tests use these"
        )
    )]
    pub(crate) fn join(parts: &[&str]) -> String {
        let joined = parts
            .iter()
            .filter(|part| !part.is_empty())
            .copied()
            .collect::<Vec<_>>()
            .join("/");
        if joined.is_empty() {
            return ".".to_owned();
        }
        normalize(&joined)
    }

    /// `path.posix.relative(from, to)`.
    pub(crate) fn relative(from: &str, to: &str) -> String {
        if from == to {
            return String::new();
        }
        let from = resolve(&[from]);
        let to = resolve(&[to]);
        if from == to {
            return String::new();
        }
        let from_parts: Vec<&str> = from.split('/').filter(|part| !part.is_empty()).collect();
        let to_parts: Vec<&str> = to.split('/').filter(|part| !part.is_empty()).collect();
        let common = from_parts
            .iter()
            .zip(&to_parts)
            .take_while(|(left, right)| left == right)
            .count();
        let mut parts = vec![".."; from_parts.len() - common];
        parts.extend_from_slice(&to_parts[common..]);
        parts.join("/")
    }
}

/// `path.win32`, without per-drive working directories: a drive-relative path resolves against `process.cwd()`.
pub(crate) mod win32 {
    use super::normalize_string;

    pub(crate) const SEP: char = '\\';
    const SEPARATORS: &[char] = &['\\', '/'];

    fn is_sep(byte: u8) -> bool {
        byte == b'\\' || byte == b'/'
    }

    /// The root of a path: its device (`C:` or `\\server\share`), whether it is absolute, and where the rest starts.
    fn parse_root(path: &str) -> (String, bool, usize) {
        let bytes = path.as_bytes();
        if bytes.is_empty() {
            return (String::new(), false, 0);
        }
        if is_sep(bytes[0]) {
            if bytes.len() > 1 && is_sep(bytes[1]) {
                // `\\server\share`: a UNC root.
                let server_start = 2;
                let server_end = (server_start..bytes.len())
                    .find(|&index| is_sep(bytes[index]))
                    .unwrap_or(bytes.len());
                if server_end > server_start && server_end < bytes.len() {
                    let share_start = server_end + 1;
                    let share_end = (share_start..bytes.len())
                        .find(|&index| is_sep(bytes[index]))
                        .unwrap_or(bytes.len());
                    if share_end > share_start {
                        let device = format!(
                            "\\\\{}\\{}",
                            &path[server_start..server_end],
                            &path[share_start..share_end]
                        );
                        return (device, true, share_end);
                    }
                }
            }
            return (String::new(), true, 1);
        }
        if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
            let absolute = bytes.len() > 2 && is_sep(bytes[2]);
            return (path[..2].to_owned(), absolute, if absolute { 3 } else { 2 });
        }
        (String::new(), false, 0)
    }

    /// `path.win32.isAbsolute(path)`.
    pub(crate) fn is_absolute(path: &str) -> bool {
        let bytes = path.as_bytes();
        match bytes {
            [] => false,
            [first, ..] if is_sep(*first) => true,
            [drive, b':', sep, ..] => drive.is_ascii_alphabetic() && is_sep(*sep),
            _ => false,
        }
    }

    /// `path.win32.resolve(...paths)`.
    pub(crate) fn resolve(paths: &[&str]) -> String {
        let mut resolved_device = String::new();
        let mut resolved_tail = String::new();
        let mut resolved_absolute = false;
        let cwd = super::cwd();
        let candidates = paths
            .iter()
            .rev()
            .copied()
            .chain(std::iter::once(cwd.as_str()));
        for path in candidates {
            if path.is_empty() {
                continue;
            }
            let (device, absolute, root_end) = parse_root(path);
            if !device.is_empty() {
                if !resolved_device.is_empty() {
                    if device.to_lowercase() != resolved_device.to_lowercase() {
                        continue;
                    }
                } else {
                    resolved_device = device;
                }
            }
            if resolved_absolute {
                if !resolved_device.is_empty() {
                    break;
                }
            } else {
                resolved_tail = format!("{}\\{resolved_tail}", &path[root_end..]);
                resolved_absolute = absolute;
                if absolute && !resolved_device.is_empty() {
                    break;
                }
            }
        }
        let tail = normalize_string(&resolved_tail, !resolved_absolute, SEPARATORS, "\\");
        if resolved_absolute {
            format!("{resolved_device}\\{tail}")
        } else {
            let resolved = format!("{resolved_device}{tail}");
            if resolved.is_empty() {
                ".".to_owned()
            } else {
                resolved
            }
        }
    }

    /// `path.win32.normalize(path)`.
    pub(crate) fn normalize(path: &str) -> String {
        if path.is_empty() {
            return ".".to_owned();
        }
        let (device, absolute, root_end) = parse_root(path);
        let mut tail = if root_end < path.len() {
            normalize_string(&path[root_end..], !absolute, SEPARATORS, "\\")
        } else {
            String::new()
        };
        if tail.is_empty() && !absolute {
            tail = ".".to_owned();
        }
        if !tail.is_empty() && path.ends_with(SEPARATORS) {
            tail.push('\\');
        }
        if absolute {
            format!("{device}\\{tail}")
        } else {
            format!("{device}{tail}")
        }
    }

    /// `path.win32.join(...parts)`.
    pub(crate) fn join(parts: &[&str]) -> String {
        let joined = parts
            .iter()
            .filter(|part| !part.is_empty())
            .copied()
            .collect::<Vec<_>>()
            .join("\\");
        if joined.is_empty() {
            return ".".to_owned();
        }
        normalize(&joined)
    }

    /// `path.win32.relative(from, to)`: compares case-insensitively and keeps `to`'s casing.
    pub(crate) fn relative(from: &str, to: &str) -> String {
        if from == to {
            return String::new();
        }
        let from = resolve(&[from]);
        let to = resolve(&[to]);
        if from.to_lowercase() == to.to_lowercase() {
            return String::new();
        }
        let from_parts: Vec<&str> = from.split('\\').filter(|part| !part.is_empty()).collect();
        let to_parts: Vec<&str> = to.split('\\').filter(|part| !part.is_empty()).collect();
        let common = from_parts
            .iter()
            .zip(&to_parts)
            .take_while(|(left, right)| left.to_lowercase() == right.to_lowercase())
            .count();
        let same_root = parse_root(&from).0.to_lowercase() == parse_root(&to).0.to_lowercase();
        if common == 0 || !same_root {
            return to;
        }
        let mut parts = vec![".."; from_parts.len() - common];
        parts.extend_from_slice(&to_parts[common..]);
        parts.join("\\")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Restores `process.platform` when a test ends.
    struct SimulatedPlatform;

    fn simulate_platform(platform: &'static str) -> SimulatedPlatform {
        stub_platform(Some(platform));
        SimulatedPlatform
    }

    impl Drop for SimulatedPlatform {
        fn drop(&mut self) {
            stub_platform(None);
        }
    }

    fn defaults() -> PathInputOptions {
        PathInputOptions::default()
    }

    fn resolve(input: &str, base: &str) -> String {
        resolve_path(input, Some(base), &defaults()).unwrap()
    }

    fn tmpdir() -> String {
        std::env::temp_dir().to_string_lossy().into_owned()
    }

    mod path_comparison {
        use super::*;

        #[test]
        fn treats_drive_letters_and_path_components_case_insensitively_on_windows() {
            let _platform = simulate_platform("win32");
            assert_eq!(
                get_path_comparison_key("c:\\Users\\me\\.agents\\skills"),
                get_path_comparison_key("C:\\Users\\Me\\.agents\\skills")
            );
            assert!(paths_equal("c:\\Users\\me", "C:/Users/Me/"));
            assert!(!paths_equal("C:\\Users\\me", "D:\\Users\\me"));
            assert!(is_path_within("C:\\Users\\Me", "c:\\users\\me\\project"));
            assert!(!is_path_within("C:\\Users\\Me", "C:\\Users\\Me2"));
            assert!(is_path_within("C:\\", "c:\\Users"));
            assert!(is_path_within(
                "\\\\server\\share",
                "\\\\SERVER\\Share\\folder"
            ));
        }

        #[test]
        fn keeps_casing_on_case_sensitive_platforms() {
            let _platform = simulate_platform("linux");
            assert!(!paths_equal("/home/me", "/home/Me"));
            assert!(!is_path_within("/home/me", "/home/Me/project"));
        }

        #[test]
        fn is_path_within_matches_whole_path_segments() {
            let _platform = simulate_platform("linux");
            assert!(is_path_within("/home/me", "/home/me"));
            assert!(is_path_within("/home/me", "/home/me/project"));
            assert!(is_path_within("/home/me/", "/home/me/project"));
            assert!(!is_path_within("/home/me", "/home/me2"));
            assert!(is_path_within("/", "/home"));
        }

        #[test]
        fn shorten_home_path_replaces_only_a_leading_home_directory() {
            let _platform = simulate_platform("linux");
            assert_eq!(shorten_home_path("/home/me", Some("/home/me")), "~");
            assert_eq!(
                shorten_home_path("/home/me/project", Some("/home/me")),
                "~/project"
            );
            assert_eq!(
                shorten_home_path("/home/me2/project", Some("/home/me")),
                "/home/me2/project"
            );
            assert_eq!(
                shorten_home_path("/home/Me/project", Some("/home/me")),
                "/home/Me/project"
            );
            assert_eq!(shorten_home_path("/etc/passwd", Some("/")), "~/etc/passwd");
            assert_eq!(
                shorten_home_path("home/me/project", Some("/home/me")),
                "home/me/project"
            );
            assert_eq!(
                shorten_home_path("/home/me/project", Some("")),
                "/home/me/project"
            );
        }

        #[test]
        fn shorten_home_path_ignores_casing_and_keeps_separators_on_windows() {
            let _platform = simulate_platform("win32");
            assert_eq!(
                shorten_home_path("c:\\users\\me\\project", Some("C:\\Users\\Me")),
                "~\\project"
            );
            assert_eq!(
                shorten_home_path("\\\\server\\share\\folder", Some("\\\\server\\share")),
                "~\\folder"
            );
        }
    }

    #[cfg(unix)]
    mod canonicalize_path {
        use super::*;
        use std::os::unix::fs::symlink;

        fn temp_dir() -> (tempfile::TempDir, String) {
            let dir = tempfile::Builder::new()
                .prefix("pi-paths-")
                .tempdir()
                .unwrap();
            let path = dir.path().to_string_lossy().into_owned();
            (dir, path)
        }

        fn realpath(path: &str) -> String {
            std::fs::canonicalize(path)
                .unwrap()
                .to_string_lossy()
                .into_owned()
        }

        #[test]
        fn returns_the_real_path_for_a_regular_file() {
            let (_guard, dir) = temp_dir();
            let file = posix::join(&[&dir, "file.txt"]);
            std::fs::write(&file, "hello").unwrap();
            assert_eq!(canonicalize_path(&file), realpath(&file));
        }

        #[test]
        fn resolves_symlinks_to_their_targets() {
            let (_guard, dir) = temp_dir();
            let target = posix::join(&[&dir, "target.txt"]);
            let link = posix::join(&[&dir, "link.txt"]);
            std::fs::write(&target, "hello").unwrap();
            symlink(&target, &link).unwrap();
            assert_eq!(canonicalize_path(&link), realpath(&target));
        }

        #[test]
        fn resolves_directory_symlinks() {
            let (_guard, dir) = temp_dir();
            let target_dir = posix::join(&[&dir, "target-dir"]);
            let link_dir = posix::join(&[&dir, "link-dir"]);
            std::fs::create_dir(&target_dir).unwrap();
            symlink(&target_dir, &link_dir).unwrap();
            assert_eq!(canonicalize_path(&link_dir), realpath(&target_dir));
        }

        #[test]
        fn falls_back_to_the_raw_path_when_the_target_does_not_exist() {
            let (_guard, dir) = temp_dir();
            let nonexistent = posix::join(&[&dir, "no-such-file"]);
            assert_eq!(canonicalize_path(&nonexistent), nonexistent);
        }

        #[test]
        fn falls_back_to_the_raw_path_for_a_dangling_symlink() {
            let (_guard, dir) = temp_dir();
            let target = posix::join(&[&dir, "target.txt"]);
            let link = posix::join(&[&dir, "link.txt"]);
            symlink(&target, &link).unwrap();
            assert_eq!(canonicalize_path(&link), link);
        }
    }

    mod get_cwd_relative_path {
        use super::*;

        #[test]
        fn keeps_cwd_relative_names_that_start_with_dots() {
            let cwd = native::join(&[&tmpdir(), "pi-paths-cwd"]);
            assert_eq!(
                get_cwd_relative_path(&native::join(&[&cwd, "..config", "AGENTS.md"]), &cwd)
                    .unwrap(),
                Some(native::join(&["..config", "AGENTS.md"]))
            );
        }

        #[test]
        fn rejects_parent_directory_traversals() {
            let cwd = native::join(&[&tmpdir(), "pi-paths-cwd"]);
            assert_eq!(
                get_cwd_relative_path(&native::join(&[&cwd, "..", "AGENTS.md"]), &cwd).unwrap(),
                None
            );
        }

        #[test]
        fn formats_paths_relative_to_cwd_or_absolute() {
            let cwd = native::join(&[&tmpdir(), "pi-paths-cwd"]);
            assert_eq!(
                format_path_relative_to_cwd_or_absolute("src/main.rs", &cwd).unwrap(),
                "src/main.rs"
            );
            assert_eq!(
                format_path_relative_to_cwd_or_absolute(&cwd, &cwd).unwrap(),
                "."
            );
            assert_eq!(
                format_path_relative_to_cwd_or_absolute("../other.md", &cwd).unwrap(),
                native::resolve(&[&cwd, "../other.md"]).replace(native::SEP, "/")
            );
        }
    }

    mod resolve_path {
        use super::*;

        #[test]
        fn expands_only_home_tilde_shortcuts() {
            let cwd = native::join(&[&tmpdir(), "pi-paths-cwd"]);
            assert_eq!(normalize_path("~", &defaults()).unwrap(), homedir());
            assert_eq!(
                normalize_path("~/file.txt", &defaults()).unwrap(),
                native::join(&[&homedir(), "file.txt"])
            );
            assert_eq!(
                resolve("~draft.md", &cwd),
                native::resolve(&[&cwd, "~draft.md"])
            );
            assert_eq!(
                normalize_path("~draft.md", &defaults()).unwrap(),
                "~draft.md"
            );
        }

        #[cfg(unix)]
        #[test]
        fn resolves_relative_paths_against_the_base_directory() {
            let cwd = native::join(&[&tmpdir(), "pi-paths-cwd"]);
            assert_eq!(
                resolve("subdir/file.txt", &cwd),
                native::resolve(&[&cwd, "subdir/file.txt"])
            );
            assert_eq!(
                resolve("subdir/file.txt", &path_to_file_url(&cwd).unwrap()),
                native::resolve(&[&cwd, "subdir/file.txt"])
            );
        }

        #[cfg(unix)]
        #[test]
        fn accepts_file_urls() {
            let dir = tempfile::Builder::new()
                .prefix("pi-paths-")
                .tempdir()
                .unwrap();
            let dir = dir.path().to_string_lossy().into_owned();
            let file_path = native::join(&[&dir, "file with spaces.txt"]);
            assert_eq!(
                resolve(
                    &path_to_file_url(&file_path).unwrap(),
                    &native::join(&[&dir, "base"])
                ),
                native::resolve(&[&file_path])
            );
        }

        #[test]
        fn throws_for_invalid_file_urls() {
            assert!(resolve_path("file:///%E0%A4%A", None, &defaults()).is_err());
        }

        #[cfg(unix)]
        #[test]
        fn preserves_posix_absolute_paths_with_literal_percent_sequences() {
            let dir = tempfile::Builder::new()
                .prefix("pi-paths-")
                .tempdir()
                .unwrap();
            let dir = dir.path().to_string_lossy().into_owned();
            for file_path in [
                native::join(&[&dir, "report%2026.md"]),
                native::join(&[&dir, "foo%2Fbar"]),
                native::join(&[&dir, "malformed%A.md"]),
            ] {
                assert_eq!(
                    resolve(&file_path, &native::join(&[&dir, "base"])),
                    native::resolve(&[&file_path])
                );
            }
        }

        #[cfg(unix)]
        #[test]
        fn file_url_errors_carry_nodes_messages() {
            let error = normalize_path("file://example.com/x", &defaults()).unwrap_err();
            assert_eq!(error.code(), Some("ERR_INVALID_FILE_URL_HOST"));
            assert_eq!(
                error.to_string(),
                format!(
                    "File URL host must be \"localhost\" or empty on {}",
                    real_platform()
                )
            );
            let error = normalize_path("file:///a%2Fb", &defaults()).unwrap_err();
            assert_eq!(
                error.to_string(),
                "File URL path must not include encoded / characters"
            );
            assert_eq!(
                normalize_path("file:///%E0%A4%A", &defaults()).unwrap_err(),
                FileUrlToPathError::UriMalformed
            );
            assert_eq!(
                normalize_path("file://localhost/a/./b/../c%20d?q#h", &defaults()).unwrap(),
                "/a/c d"
            );
            assert_eq!(
                normalize_path("file:///a/b/..", &defaults()).unwrap(),
                "/a/"
            );
        }

        #[test]
        fn keeps_a_leading_at() {
            let options = PathInputOptions {
                normalize_unicode_spaces: true,
                ..defaults()
            };
            assert_eq!(
                normalize_path("@types/global.d.ts", &options).unwrap(),
                "@types/global.d.ts"
            );
        }

        #[test]
        fn applies_the_input_options() {
            let options = PathInputOptions {
                trim: true,
                normalize_unicode_spaces: true,
                home_dir: Some("/home/me".to_owned()),
                ..defaults()
            };
            assert_eq!(
                normalize_path("  file\u{00A0}name\u{3000}x.txt ", &options).unwrap(),
                "file name x.txt"
            );
            #[cfg(unix)]
            assert_eq!(
                normalize_path("~/notes.md", &options).unwrap(),
                "/home/me/notes.md"
            );
            let options = PathInputOptions {
                expand_tilde: Some(false),
                ..defaults()
            };
            assert_eq!(
                normalize_path("~/notes.md", &options).unwrap(),
                "~/notes.md"
            );
        }
    }

    mod resolve_link_url {
        use super::*;

        #[test]
        fn keeps_urls_a_terminal_can_open() {
            assert_eq!(
                resolve_link_url("https://pi.dev/", "/repo").unwrap(),
                Some("https://pi.dev/".to_owned())
            );
            assert_eq!(
                resolve_link_url("mailto:a@b.c", "/repo").unwrap(),
                Some("mailto:a@b.c".to_owned())
            );
        }

        #[test]
        fn resolves_existing_file_paths_against_cwd_and_drops_line_suffixes() {
            let dir = tempfile::Builder::new()
                .prefix("pi-paths-")
                .tempdir()
                .unwrap();
            let dir = dir.path().to_string_lossy().into_owned();
            let file = native::join(&[&dir, "notes.md"]);
            std::fs::write(&file, "").unwrap();
            let url = Some(path_to_file_url(&file).unwrap());
            assert_eq!(resolve_link_url("notes.md", &dir).unwrap(), url);
            assert_eq!(resolve_link_url("notes.md:12", &dir).unwrap(), url);
            assert_eq!(resolve_link_url("notes.md#L3-L5", &dir).unwrap(), url);
            assert_eq!(resolve_link_url(&file, "/elsewhere").unwrap(), url);
        }

        #[test]
        fn returns_none_for_links_that_point_nowhere() {
            let dir = tempfile::Builder::new()
                .prefix("pi-paths-")
                .tempdir()
                .unwrap();
            let dir = dir.path().to_string_lossy().into_owned();
            assert_eq!(resolve_link_url("missing.md", &dir).unwrap(), None);
            assert_eq!(resolve_link_url("\u{2026}", &dir).unwrap(), None);
            assert_eq!(resolve_link_url("#section", &dir).unwrap(), None);
            assert_eq!(resolve_link_url("vscode://file/x", &dir).unwrap(), None);
        }
    }

    mod normalize_windows_shell_path {
        use super::*;

        #[test]
        fn converts_git_bash_msys_cygwin_and_wsl_drive_paths() {
            assert_eq!(
                normalize_windows_shell_path("/c/Users/example/project"),
                "C:\\Users\\example\\project"
            );
            assert_eq!(normalize_windows_shell_path("/cygdrive/d/work"), "D:\\work");
            assert_eq!(normalize_windows_shell_path("/mnt/e/source"), "E:\\source");
            assert_eq!(normalize_windows_shell_path("/c"), "C:\\");
            assert_eq!(normalize_windows_shell_path("/m/x"), "M:\\x");
        }

        #[test]
        fn leaves_other_path_forms_unchanged() {
            for path in [
                "C:/Users/example",
                "C:\\Users\\example",
                "//server/share/file",
                "/c/Users\\example",
                "relative/file",
                "/tmp/file",
                "/mnt",
                "/mnt/cd",
            ] {
                assert_eq!(normalize_windows_shell_path(path), path);
            }
        }

        #[test]
        fn is_applied_by_normal_path_handling_on_windows() {
            let _platform = simulate_platform("win32");
            assert_eq!(
                normalize_path("/c/Users/example", &defaults()).unwrap(),
                "C:\\Users\\example"
            );
        }
    }

    mod is_local_path {
        use super::*;

        #[test]
        fn returns_true_for_bare_names() {
            assert!(is_local_path("my-package"));
        }

        #[test]
        fn returns_true_for_relative_paths() {
            assert!(is_local_path("./foo"));
        }

        #[test]
        fn returns_true_for_file_urls() {
            assert!(is_local_path("file:///tmp/foo"));
        }

        #[test]
        fn returns_false_for_npm_protocol() {
            assert!(!is_local_path("npm:package"));
        }

        #[test]
        fn returns_false_for_git_protocol() {
            assert!(!is_local_path("git://repo"));
        }

        #[test]
        fn returns_false_for_https_protocol() {
            assert!(!is_local_path("https://example.com"));
        }
    }

    #[test]
    fn get_file_revision_changes_with_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file.txt").to_string_lossy().into_owned();
        assert_eq!(get_file_revision(&file), None);
        std::fs::write(&file, "one").unwrap();
        let first = get_file_revision(&file).unwrap();
        assert_eq!(first.split(':').count(), 5);
        assert_eq!(first.split(':').nth(2), Some("3"));
        std::fs::write(&file, "three").unwrap();
        assert_ne!(get_file_revision(&file).unwrap(), first);
    }

    #[test]
    fn node_path_rules() {
        assert_eq!(posix::join(&["/a/b", "../c", "d/"]), "/a/c/d/");
        assert_eq!(posix::join(&["", ""]), ".");
        assert_eq!(posix::relative("/a/b/c", "/a"), "../..");
        assert_eq!(posix::relative("/", "/home"), "home");
        assert_eq!(posix::resolve(&["/a", "b", "/c", "d"]), "/c/d");
        assert_eq!(
            win32::normalize("d:/WINNT/System32/BASH.EXE"),
            "d:\\WINNT\\System32\\BASH.EXE"
        );
        assert_eq!(win32::normalize("C:"), "C:.");
        assert_eq!(win32::join(&["usr", "bin", "sh.exe"]), "usr\\bin\\sh.exe");
        assert_eq!(
            win32::join(&["D:\\WinNT\\", "System32", "bash.exe"]),
            "D:\\WinNT\\System32\\bash.exe"
        );
        assert_eq!(win32::resolve(&["C:\\a", "..\\b"]), "C:\\b");
        assert_eq!(
            win32::resolve(&["\\\\server\\share"]),
            "\\\\server\\share\\"
        );
        assert_eq!(win32::relative("C:\\a\\b", "D:\\a"), "D:\\a");
        assert_eq!(win32::relative("C:\\a\\b", "c:\\a\\C"), "..\\C");
        assert!(win32::is_absolute("C:/x"));
        assert!(!win32::is_absolute("C:x"));
    }

    #[test]
    fn platform_stub_holds_for_the_calling_thread() {
        let _platform = simulate_platform("win32");
        assert_eq!(platform(), "win32");
        let other = std::thread::spawn(platform).join().unwrap();
        assert_eq!(other, real_platform());
    }
}
