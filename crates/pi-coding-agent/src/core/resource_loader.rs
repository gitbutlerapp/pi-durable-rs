//! Port of packages/coding-agent/src/core/resource-loader.ts at upstream 0b251093e.
//!
//! Partly ported: `loadProjectContextFiles` and what it calls (`loadContextFileFromDir`, `findShadowedContextFile`),
//! which the app calls (PLAN.md section 2).
//!
//! Not ported: `ResourceExtensionPaths`, `ResourceLoaderReloadOptions`, `HOST_PROVIDED_EXTENSION_PACKAGES`,
//! `collectExtensionPackageWarnings`, `describePackageInstallFailure`, `formatPackageInstallWarning`,
//! `collectPackageInstallWarnings`, `mergeExtensionWarnings`, `isBuiltinExtension`, `omitReplacedExtensions`,
//! `ResourceLoader`, `resolvePromptInput`, `DefaultResourceLoaderOptions` and `DefaultResourceLoader`: extensions,
//! prompt templates, themes and system prompts are out of scope.
//!
//! Deviations from upstream:
//! - `findGitPaths` comes from footer-data-provider.ts, which has no task (out of scope with the TUI footer). The part
//!   this file needs is ported below as [`find_git_paths`], and a partial row of sync/paths.toml maps it here.
//! - `path.basename` and `path.dirname` are small helpers here for the resolved paths this file passes; the
//!   `node:path` port in utils/paths.rs has neither.
//! - The warning for a context file that cannot be read goes to stderr without chalk's yellow.
//! - `vi.spyOn(console, "error")` is [`take_console_errors`]: the warnings this file wrote on the calling thread. It
//!   exists only with the `test-hooks` feature, which pi-coding-agent's own tests turn on.
//! - `loadProjectContextFiles` returns the error `resolvePath` throws for a file URL Node rejects.

#[cfg(feature = "test-hooks")]
use std::cell::RefCell;
use std::path::Path;

use serde::{Deserialize, Serialize};

use super::auth_storage::ErrnoException;
use crate::utils::paths::{
    FileUrlToPathError, PathInputOptions, canonicalize_path, is_path_within, native, paths_equal,
    resolve_path,
};
use crate::utils::text::strip_bom;

/// A project context file (`AGENTS.md` and its alternatives) and its content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextFile {
    pub path: String,
    pub content: String,
}

fn is_separator(c: char) -> bool {
    c == native::SEP || c == '/'
}

/// Node's `path.basename(path)`: the part after the last separator, without trailing separators.
fn basename(path: &str) -> String {
    let trimmed = path.trim_end_matches(is_separator);
    match trimmed.rfind(is_separator) {
        Some(index) => trimmed[index + 1..].to_owned(),
        None => trimmed.to_owned(),
    }
}

/// Node's `path.dirname(path)`: the part before the last separator, the root for a path directly under it, `.` for
/// a path without one.
fn dirname(path: &str) -> String {
    let trimmed = path.trim_end_matches(is_separator);
    match trimmed.rfind(is_separator) {
        Some(0) => path[..1].to_owned(),
        Some(index) => trimmed[..index].to_owned(),
        None if path.starts_with(is_separator) => path[..1].to_owned(),
        None => ".".to_owned(),
    }
}

#[cfg(feature = "test-hooks")]
thread_local! {
    /// What this file wrote with `console.error` on this thread since the last [`take_console_errors`].
    static CONSOLE_ERRORS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

/// Returns and forgets the messages this file wrote with `console.error` on the calling thread, as upstream's tests
/// read them with `vi.spyOn(console, "error")`.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn take_console_errors() -> Vec<String> {
    CONSOLE_ERRORS.with(|errors| std::mem::take(&mut *errors.borrow_mut()))
}

/// `console.error(message)`.
fn console_error(message: String) {
    eprintln!("{message}");
    #[cfg(feature = "test-hooks")]
    CONSOLE_ERRORS.with(|errors| errors.borrow_mut().push(message));
}

/// `readFileSync(path, "utf-8")`: invalid UTF-8 becomes U+FFFD, as Node's decoder writes it.
fn read_file_utf8(path: &str) -> Result<String, ErrnoException> {
    use std::io::Read;
    let mut file =
        std::fs::File::open(path).map_err(|error| ErrnoException::from_io(&error, "open", path))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|error| ErrnoException::from_io_syscall(&error, "read"))?;
    Ok(match String::from_utf8(bytes) {
        Ok(text) => text,
        Err(error) => String::from_utf8_lossy(error.as_bytes()).into_owned(),
    })
}

/// `GitPaths` from footer-data-provider.ts, without `headPath`, which only the footer reads.
#[derive(Debug, Clone, PartialEq, Eq)]
struct GitPaths {
    repo_dir: String,
    common_git_dir: String,
}

/// `findGitPaths` from footer-data-provider.ts: find git metadata paths by walking up from cwd.
/// Handles both regular git repos (.git is a directory) and worktrees (.git is a file).
fn find_git_paths(cwd: &str) -> Option<GitPaths> {
    let mut dir = cwd.to_owned();
    loop {
        let git_path = native::join(&[&dir, ".git"]);
        if Path::new(&git_path).exists() {
            let stat = std::fs::metadata(&git_path).ok()?;
            if stat.is_file() {
                let content = read_file_utf8(&git_path).ok()?;
                let content = pi_js::trim(&content);
                if let Some(target) = content.strip_prefix("gitdir: ") {
                    let git_dir = native::resolve(&[&dir, pi_js::trim(target)]);
                    let head_path = native::join(&[&git_dir, "HEAD"]);
                    if !Path::new(&head_path).exists() {
                        return None;
                    }
                    let common_dir_path = native::join(&[&git_dir, "commondir"]);
                    let common_git_dir = if Path::new(&common_dir_path).exists() {
                        let common_dir = read_file_utf8(&common_dir_path).ok()?;
                        native::resolve(&[&git_dir, pi_js::trim(&common_dir)])
                    } else {
                        git_dir
                    };
                    return Some(GitPaths {
                        repo_dir: dir,
                        common_git_dir,
                    });
                }
            } else if stat.is_dir() {
                let head_path = native::join(&[&git_path, "HEAD"]);
                if !Path::new(&head_path).exists() {
                    return None;
                }
                return Some(GitPaths {
                    repo_dir: dir,
                    common_git_dir: git_path,
                });
            }
        }
        let parent = dirname(&dir);
        if parent == dir {
            return None;
        }
        dir = parent;
    }
}

fn load_context_file_from_dir(dir: &str) -> Option<ContextFile> {
    let candidates = [
        "AGENTS.override.md",
        "AGENTS.md",
        "AGENTS.MD",
        "CLAUDE.md",
        "CLAUDE.MD",
    ];
    for filename in candidates {
        let file_path = native::join(&[dir, filename]);
        if Path::new(&file_path).exists() {
            let loaded = std::fs::metadata(&file_path)
                .map_err(|error| ErrnoException::from_io(&error, "stat", &file_path))
                .and_then(|stat| {
                    if !stat.is_file() {
                        return Ok(None);
                    }
                    Ok(Some(ContextFile {
                        content: strip_bom(&read_file_utf8(&file_path)?).to_owned(),
                        path: file_path.clone(),
                    }))
                });
            match loaded {
                Ok(Some(context_file)) => return Some(context_file),
                Ok(None) => continue,
                Err(error) => console_error(format!(
                    "Warning: Could not read {file_path}: Error: {error}"
                )),
            }
        }
    }
    None
}

/// The main repo's context file that a nested linked worktree's own copy shadows: both
/// occupy the same logical repository scope, so loading both applies that context twice. Returns
/// `None` when nothing is shadowed, leaving normal ancestor inheritance alone.
///
/// Returned canonicalized (realpath), because `git worktree add` writes the `.git`
/// file's `gitdir:` target in realpath form while cwd may still be symlinked
/// (macOS `/tmp` -> `/private/tmp`).
fn find_shadowed_context_file(cwd: &str) -> Option<String> {
    let git_paths = find_git_paths(cwd)?;
    let common_git_dir = canonicalize_path(&git_paths.common_git_dir);
    let worktree_root = canonicalize_path(&git_paths.repo_dir);
    let main_repo_root = dirname(&common_git_dir);
    // False for an ordinary repo, where the two are the same dir, and for a sibling
    // worktree (`git worktree add ../feat`), whose main repo is not an ancestor.
    if !is_path_within(&main_repo_root, &worktree_root)
        || paths_equal(&worktree_root, &main_repo_root)
    {
        return None;
    }
    // dirname of the common git dir is the main worktree root only when that dir is
    // itself checked out from the same repo. In a bare layout (`proj/.bare` +
    // `proj/main`) it is just the directory holding `.bare`, which tracks nothing; a
    // submodule's gitdir has no `commondir`, so it lands under `.git/modules`.
    if !paths_equal(
        &canonicalize_path(&native::join(&[&main_repo_root, ".git"])),
        &common_git_dir,
    ) {
        return None;
    }
    let worktree_context_file = load_context_file_from_dir(&worktree_root)?;
    Some(native::join(&[
        &main_repo_root,
        &basename(&worktree_context_file.path),
    ]))
}

/// The options of [`load_project_context_files`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadProjectContextFilesOptions {
    pub cwd: String,
    pub agent_dir: String,
}

pub fn load_project_context_files(
    options: &LoadProjectContextFilesOptions,
) -> Result<Vec<ContextFile>, FileUrlToPathError> {
    let resolved_cwd = resolve_path(&options.cwd, None, &PathInputOptions::default())?;
    let resolved_agent_dir = resolve_path(&options.agent_dir, None, &PathInputOptions::default())?;

    let mut context_files: Vec<ContextFile> = Vec::new();
    let mut seen_paths: std::collections::HashSet<String> = std::collections::HashSet::new();

    if let Some(global_context) = load_context_file_from_dir(&resolved_agent_dir) {
        seen_paths.insert(global_context.path.clone());
        context_files.push(global_context);
    }

    let mut ancestor_context_files: Vec<ContextFile> = Vec::new();

    let shadowed_context_file = find_shadowed_context_file(&resolved_cwd);
    let mut current_dir = resolved_cwd;

    loop {
        let context_file = load_context_file_from_dir(&current_dir);
        // Compare the directory's real path, not the file's: a worktree AGENTS.md that
        // symlinks to the main repo's file resolves to the shadowed path itself.
        let is_shadowed = match (&shadowed_context_file, &context_file) {
            (Some(shadowed), Some(context_file)) => paths_equal(
                &native::join(&[
                    &canonicalize_path(&current_dir),
                    &basename(&context_file.path),
                ]),
                shadowed,
            ),
            _ => false,
        };
        if let Some(context_file) = context_file
            && !is_shadowed
            && !seen_paths.contains(&context_file.path)
        {
            seen_paths.insert(context_file.path.clone());
            ancestor_context_files.insert(0, context_file);
        }

        let parent_dir = dirname(&current_dir);
        if parent_dir == current_dir {
            break;
        }
        current_dir = parent_dir;
    }

    context_files.extend(ancestor_context_files);

    Ok(context_files)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dirname_and_basename_follow_node() {
        assert_eq!(dirname("/a/b"), "/a");
        assert_eq!(dirname("/a"), "/");
        assert_eq!(dirname("/"), "/");
        assert_eq!(basename("/a/AGENTS.md"), "AGENTS.md");
    }

    #[cfg(feature = "test-hooks")]
    #[test]
    fn an_unreadable_context_file_is_written_to_console_error() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path().to_str().unwrap();
        // No other candidate differs from AGENTS.override.md only in case, so a case-insensitive file system (macOS)
        // finds it once.
        let file_path = format!("{dir}/AGENTS.override.md");
        std::fs::write(&file_path, "instructions").unwrap();
        std::fs::set_permissions(&file_path, std::fs::Permissions::from_mode(0o000)).unwrap();
        if std::fs::File::open(&file_path).is_ok() {
            // Root reads the file anyway, so there is no warning to see.
            return;
        }
        take_console_errors();

        assert_eq!(load_context_file_from_dir(dir), None);

        let console_errors = take_console_errors();
        assert_eq!(console_errors.len(), 1);
        assert!(console_errors[0].starts_with(&format!("Warning: Could not read {file_path}: ")));
    }
}
