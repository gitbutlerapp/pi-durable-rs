//! Port of packages/durable/src/env/node-watch.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Native watchers are one `notify` watcher per `NodeFileWatcher` with one watched path per upstream `fs.watch`
//!   (FSEvents on macOS, inotify on Linux). Its events carry full paths, not a directory and a file name: an event is
//!   relevant when its path is in scope, and an event for a watched path itself or a rescan notice schedules a rescan,
//!   as upstream's event without a file name does. A `notify` error replaces upstream's watcher `error` event.
//! - `notify` calls back on its own thread; the callback only forwards events over a channel to a task on the tokio
//!   runtime the watcher was opened on, which owns the timers and rescans.
//! - Timers are tokio tasks; `clearTimeout` aborts them. `schedulePoll` aborts a poll timer it replaces, so a
//!   watcher that switched to polling while opening does not poll twice.
//! - A watcher dropped without `stop` stops, as `stop` does without waiting for a running rescan.
//! - `NodeWatchOptions.mode` is the `WatchMode` enum.

use std::collections::{HashMap, HashSet};
use std::fs::Metadata;
use std::path::Path;
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use chord::context::Context;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use indexmap::IndexMap;
use notify::{RecommendedWatcher, RecursiveMode, Watcher};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use tokio::runtime::Handle;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::JoinHandle;

use super::node::{ErrnoException, NodeError, dev_ino, mtime_ms, platform};
use super::{
    FileChange, FileError, FileErrorCode, FileWatcher, OnFileChange, WatchMode, WatchTarget,
};

/// How `NodeExecutionEnv` watches.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct NodeWatchOptions {
    /// Force a mode. By default `polling` is chosen on Windows, where native watchers keep directories open and so
    /// block renaming their parents, and for file systems that do not report remote changes.
    pub mode: Option<WatchMode>,
    /// Interval between snapshots in `polling` mode; default 2000 ms.
    pub poll_interval_ms: Option<f64>,
    /// Most directories one watcher covers; default 10,000.
    pub max_directories: Option<f64>,
}

#[derive(Debug, Clone)]
struct ResolvedTarget {
    path: String,
    recursive: bool,
    hidden: bool,
    names: HashSet<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryKind {
    File,
    Directory,
    Symlink,
    Other,
}

/// What a snapshot remembers of one path. Directories and ancestors are compared by identity only.
#[derive(Debug, Clone, PartialEq)]
struct Entry {
    kind: EntryKind,
    dev: u64,
    ino: u64,
    size: u64,
    mtime_ms: f64,
    hash: Option<String>,
}

type Snapshot = HashMap<String, Entry>;

/// A native watch and the identity of what it was installed on: a path replaced by another file needs a new one.
#[derive(Debug, Clone, Copy)]
struct Installed {
    dev: u64,
    ino: u64,
    /// A target that is a symbolic link to a file: its events report the target.
    linked: bool,
}

/// A scan: the snapshot, and targets that are symbolic links to files, whose files need their own watchers.
struct Scan {
    snapshot: Snapshot,
    linked_files: HashSet<String>,
}

const DEBOUNCE_MS: u64 = 50;
/// On macOS, a native watch starts before its FSEvents stream is live, and changes in between are never reported
/// (about 2% of changes made right after the call, none after 100 ms). A rescan this long after installing watchers
/// catches them.
const FSEVENTS_SETTLE_MS: u64 = 500;
const DEFAULT_POLL_MS: f64 = 2000.0;
const DEFAULT_MAX_DIRECTORIES: f64 = 10_000.0;
/// In polling mode, recently modified small files are also compared by content: a second write within the file
/// system's timestamp granularity can keep size and modification time.
const HASH_MAX_BYTES: u64 = 256 * 1024;
const HASH_RECENT_MS: f64 = 5000.0;

/// Linux `statfs` magic numbers of file systems that accept watches but do not report changes made elsewhere.
#[cfg(any(target_os = "linux", target_os = "android"))]
const UNRELIABLE_FILE_SYSTEMS: [u64; 12] = [
    0x6969,     // NFS
    0x517b,     // SMB
    0xff534d42, // CIFS
    0xfe534d42, // SMB2
    0x65735546, // FUSE (sshfs, Android shared storage)
    0x01021997, // 9P (WSL2 Windows drives)
    0x0bd00bd0, // Lustre
    0x47504653, // GPFS
    0x00c36400, // Ceph
    0x5346414f, // OpenAFS
    0x6b414653, // kAFS
    0x5dca2df5, // sdcardfs
];

/// What a scan throws: upstream's `BudgetExceeded`, or an error of `node:fs`.
#[derive(Debug, Clone)]
enum ScanError {
    BudgetExceeded(String),
    Node(ErrnoException),
}

fn is_denied(error: &ErrnoException) -> bool {
    error.has_code("EACCES") || error.has_code("EPERM")
}

fn entry_of(stats: &Metadata, hash: Option<String>) -> Entry {
    let file_type = stats.file_type();
    let kind = if file_type.is_file() {
        EntryKind::File
    } else if file_type.is_dir() {
        EntryKind::Directory
    } else if file_type.is_symlink() {
        EntryKind::Symlink
    } else {
        EntryKind::Other
    };
    let (dev, ino) = dev_ino(stats);
    Entry {
        kind,
        dev,
        ino,
        size: if kind == EntryKind::Directory {
            0
        } else {
            stats.len()
        },
        mtime_ms: if kind == EntryKind::Directory {
            0.0
        } else {
            mtime_ms(stats)
        },
        hash,
    }
}

fn same_entry(a: &Entry, b: &Entry) -> bool {
    a == b
}

/// `path.dirname(path)` on POSIX.
fn dirname(path: &str) -> String {
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        return if path.starts_with('/') { "/" } else { "." }.to_owned();
    }
    match trimmed.rfind('/') {
        None => ".".to_owned(),
        Some(index) => {
            let parent = trimmed[..index].trim_end_matches('/');
            if parent.is_empty() {
                "/".to_owned()
            } else {
                parent.to_owned()
            }
        }
    }
}

/// Ancestors of `path`, nearest first, up to the root.
fn ancestors_of(path: &str) -> Vec<String> {
    let mut result = Vec::new();
    let mut current = dirname(path);
    loop {
        let parent = dirname(&current);
        let done = parent == current;
        result.push(current);
        if done {
            return result;
        }
        current = parent;
    }
}

/// Whether `path` is `ancestor` or below it.
fn is_within(path: &str, ancestor: &str) -> bool {
    if path == ancestor {
        return true;
    }
    if ancestor.ends_with('/') {
        path.starts_with(ancestor)
    } else {
        path.len() > ancestor.len()
            && path.starts_with(ancestor)
            && path.as_bytes()[ancestor.len()] == b'/'
    }
}

fn excluded(target: &ResolvedTarget, name: &str) -> bool {
    (target.hidden && name.starts_with('.')) || target.names.contains(name)
}

/// `directory` joined with an entry name, as upstream builds child paths.
fn child_path(directory: &str, name: &str) -> String {
    if directory.ends_with('/') {
        format!("{directory}{name}")
    } else {
        format!("{directory}/{name}")
    }
}

fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |duration| duration.as_secs_f64() * 1000.0)
}

struct State {
    watchers: HashMap<String, Installed>,
    /// The native watcher all installed paths share, created with the first one.
    native: Option<RecommendedWatcher>,
    events: HashSet<String>,
    mode: WatchMode,
    snapshot: Snapshot,
    timer: Option<JoinHandle<()>>,
    settle_timer: Option<JoinHandle<()>>,
    running: Option<Shared<BoxFuture<'static, ()>>>,
    dirty: bool,
    stopped: bool,
}

struct Inner {
    targets: Vec<ResolvedTarget>,
    on_change: OnFileChange,
    poll_interval_ms: f64,
    max_directories: f64,
    runtime: Handle,
    state: Mutex<State>,
}

/// What reconciling watchers did.
enum Reconciled {
    /// Whether a watcher was added.
    Added(bool),
    /// Installing a watcher failed, so the watcher compares snapshots from now on.
    SwitchedToPolling,
}

/// Watches by snapshots: native events only trigger a debounced rescan, and changes are the difference between
/// snapshots plus the event paths. A replaced file, a renamed or recreated ancestor, or a directory created with its
/// contents therefore never depends on which events an operating system sends. New directories get their watchers
/// before they are scanned again, so nothing written into them before the watcher existed is missed.
pub struct NodeFileWatcher {
    inner: Arc<Inner>,
}

impl NodeFileWatcher {
    /// Establish coverage: watchers first, then the snapshot later changes are compared with.
    pub(crate) async fn open(
        targets: &[WatchTarget],
        resolve_path: impl Fn(&str) -> String,
        on_change: OnFileChange,
        options: NodeWatchOptions,
    ) -> Result<NodeFileWatcher, NodeError> {
        let resolved: Vec<ResolvedTarget> = targets
            .iter()
            .map(|target| ResolvedTarget {
                path: resolve_path(&target.path),
                recursive: target.recursive == Some(true),
                hidden: target
                    .exclude
                    .as_ref()
                    .is_some_and(|exclude| exclude.hidden == Some(true)),
                names: target
                    .exclude
                    .as_ref()
                    .and_then(|exclude| exclude.names.clone())
                    .unwrap_or_default()
                    .into_iter()
                    .collect(),
            })
            .collect();
        // Windows refuses to rename a directory while another directory below it is open, and a native watcher keeps
        // every watched directory open: watching would break renames of their parents, so Windows polls.
        let mode = match options.mode {
            Some(mode) => mode,
            None => {
                let paths: Vec<&str> = resolved.iter().map(|target| target.path.as_str()).collect();
                if platform() == "win32" || any_unreliable(&paths).await {
                    WatchMode::Polling
                } else {
                    WatchMode::Native
                }
            }
        };
        let watcher = NodeFileWatcher {
            inner: Arc::new(Inner {
                targets: resolved,
                on_change,
                poll_interval_ms: options.poll_interval_ms.unwrap_or(DEFAULT_POLL_MS),
                max_directories: options.max_directories.unwrap_or(DEFAULT_MAX_DIRECTORIES),
                runtime: Handle::current(),
                state: Mutex::new(State {
                    watchers: HashMap::new(),
                    native: None,
                    events: HashSet::new(),
                    mode,
                    snapshot: HashMap::new(),
                    timer: None,
                    settle_timer: None,
                    running: None,
                    dirty: false,
                    stopped: false,
                }),
            }),
        };
        if let Err(error) = watcher.inner.sync(false).await {
            watcher.inner.stop_now();
            return Err(match error {
                ScanError::BudgetExceeded(message) => {
                    FileError::new(FileErrorCode::Invalid, message, None, None).into()
                }
                ScanError::Node(error) => error.into(),
            });
        }
        {
            let mut state = watcher.inner.state.lock();
            watcher.inner.schedule_poll(&mut state);
        }
        Ok(watcher)
    }

    pub fn mode(&self) -> WatchMode {
        self.inner.state.lock().mode
    }

    pub async fn stop(&self, _context: &Context) {
        let running = {
            if self.inner.state.lock().stopped {
                return;
            }
            self.inner.stop_now();
            self.inner.state.lock().running.clone()
        };
        if let Some(running) = running {
            running.await;
        }
    }
}

impl Drop for NodeFileWatcher {
    fn drop(&mut self) {
        self.inner.stop_now();
    }
}

#[async_trait]
impl FileWatcher for NodeFileWatcher {
    fn mode(&self) -> WatchMode {
        NodeFileWatcher::mode(self)
    }

    async fn stop(&self, context: &Context) {
        NodeFileWatcher::stop(self, context).await;
    }
}

impl Inner {
    fn stop_now(&self) {
        let native = {
            let mut state = self.state.lock();
            state.stopped = true;
            if let Some(timer) = state.timer.take() {
                timer.abort();
            }
            if let Some(timer) = state.settle_timer.take() {
                timer.abort();
            }
            state.watchers.clear();
            state.native.take()
        };
        // Dropping the native watcher ends its event stream; outside the lock, as its thread may be delivering.
        drop(native);
    }

    fn deliver(&self, change: FileChange) {
        if self.state.lock().stopped {
            return;
        }
        // A throwing callback must not stop watching.
        let _ = (self.on_change)(change);
    }

    fn schedule_poll(self: &Arc<Self>, state: &mut State) {
        if state.stopped || state.mode != WatchMode::Polling {
            return;
        }
        if let Some(timer) = state.timer.take() {
            timer.abort();
        }
        let weak = Arc::downgrade(self);
        let interval = Duration::from_secs_f64(self.poll_interval_ms.max(0.0) / 1000.0);
        state.timer = Some(self.runtime.spawn(async move {
            tokio::time::sleep(interval).await;
            let Some(inner) = weak.upgrade() else {
                return;
            };
            inner.state.lock().timer = None;
            inner.flush().await;
            let mut state = inner.state.lock();
            inner.schedule_poll(&mut state);
        }));
    }

    fn schedule_flush(self: &Arc<Self>, state: &mut State) {
        if state.stopped || state.timer.is_some() {
            return;
        }
        let weak = Arc::downgrade(self);
        state.timer = Some(self.runtime.spawn(async move {
            tokio::time::sleep(Duration::from_millis(DEBOUNCE_MS)).await;
            let Some(inner) = weak.upgrade() else {
                return;
            };
            inner.state.lock().timer = None;
            drop(inner.flush());
        }));
    }

    fn schedule_settle(self: &Arc<Self>, state: &mut State) {
        if state.stopped {
            return;
        }
        if let Some(timer) = state.settle_timer.take() {
            timer.abort();
        }
        let weak = Arc::downgrade(self);
        state.settle_timer = Some(self.runtime.spawn(async move {
            tokio::time::sleep(Duration::from_millis(FSEVENTS_SETTLE_MS)).await;
            let Some(inner) = weak.upgrade() else {
                return;
            };
            inner.state.lock().settle_timer = None;
            drop(inner.flush());
        }));
    }

    fn flush(self: &Arc<Self>) -> Shared<BoxFuture<'static, ()>> {
        let mut state = self.state.lock();
        if let Some(running) = state.running.clone() {
            state.dirty = true;
            return running;
        }
        let (done, finished) = tokio::sync::oneshot::channel::<()>();
        let running = finished.map(|_| ()).boxed().shared();
        state.running = Some(running.clone());
        drop(state);
        let inner = self.clone();
        self.runtime.spawn(async move {
            inner.run_flush().await;
            inner.state.lock().running = None;
            let _ = done.send(());
        });
        running
    }

    async fn run_flush(self: &Arc<Self>) {
        loop {
            let events = {
                let mut state = self.state.lock();
                state.dirty = false;
                std::mem::take(&mut state.events)
            };
            match self.sync(true).await {
                Ok(mut changed) => {
                    changed.extend(events);
                    if !changed.is_empty() {
                        let mut paths: Vec<String> = changed.into_iter().collect();
                        // JavaScript's default sort compares UTF-16 code units.
                        paths.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
                        self.deliver(FileChange::Paths { paths });
                    }
                }
                Err(error) => {
                    let file_error = match error {
                        ScanError::BudgetExceeded(message) => {
                            FileError::new(FileErrorCode::Invalid, message, None, None)
                        }
                        ScanError::Node(error) => FileError::new(
                            if is_denied(&error) {
                                FileErrorCode::PermissionDenied
                            } else {
                                FileErrorCode::Invalid
                            },
                            error.message,
                            None,
                            None,
                        ),
                    };
                    self.deliver(FileChange::Failed { error: file_error });
                    self.stop_now();
                    return;
                }
            }
            let state = self.state.lock();
            if !(state.dirty && !state.stopped) {
                return;
            }
        }
    }

    /// Rescan, report differences, and install watchers for new directories, rescanning until none are new.
    async fn sync(self: &Arc<Self>, report: bool) -> Result<HashSet<String>, ScanError> {
        let mut report = report;
        let mut changed = HashSet::new();
        for _round in 0..10 {
            if self.state.lock().stopped {
                break;
            }
            let Scan {
                snapshot: next,
                linked_files,
            } = self.scan().await?;
            let mut state = self.state.lock();
            // Closed during the scan: installing watchers now would leak them.
            if state.stopped {
                break;
            }
            if report {
                changed.extend(self.diff(&state.snapshot, &next));
            }
            state.snapshot = next;
            if state.mode == WatchMode::Polling {
                break;
            }
            match self.reconcile_watchers(&mut state, &linked_files) {
                Reconciled::Added(false) => break,
                Reconciled::Added(true) => {}
                Reconciled::SwitchedToPolling => {
                    drop(state);
                    self.finish_switch_to_polling();
                    break;
                }
            }
            if platform() == "darwin" {
                self.schedule_settle(&mut state);
            }
            // Something written into a new directory before its watcher existed shows up in the next round.
            report = true;
        }
        Ok(changed)
    }

    fn diff(&self, previous: &Snapshot, next: &Snapshot) -> Vec<String> {
        let mut changed = Vec::new();
        for (path, entry) in next {
            match previous.get(path) {
                Some(before) if same_entry(before, entry) => {}
                _ => changed.push(self.reported(path)),
            }
        }
        for path in previous.keys() {
            if !next.contains_key(path) {
                changed.push(self.reported(path));
            }
        }
        changed
    }

    /// An ancestor that changed identity moved every target below it; report those targets.
    fn reported(&self, path: &str) -> String {
        if self
            .targets
            .iter()
            .any(|target| is_within(path, &target.path))
        {
            return path.to_owned();
        }
        self.targets
            .iter()
            .find(|target| is_within(&target.path, path))
            .map_or_else(|| path.to_owned(), |target| target.path.clone())
    }

    async fn scan(&self) -> Result<Scan, ScanError> {
        let polling = self.state.lock().mode == WatchMode::Polling;
        let mut scanner = Scanner {
            max_directories: self.max_directories,
            polling,
            snapshot: HashMap::new(),
            linked_files: HashSet::new(),
            counted: HashSet::new(),
            traversed: HashSet::new(),
            listed: HashMap::new(),
        };
        for (index, target) in self.targets.iter().enumerate() {
            for ancestor in ancestors_of(&target.path) {
                if scanner.snapshot.contains_key(&ancestor) {
                    continue;
                }
                // Identity only: an ancestor's own timestamps change with every unrelated sibling.
                if let Ok(stats) = tokio::fs::symlink_metadata(&ancestor).await {
                    let entry = Entry {
                        size: 0,
                        mtime_ms: 0.0,
                        ..entry_of(&stats, None)
                    };
                    scanner.snapshot.insert(ancestor, entry);
                }
            }
            // The target itself may be a symbolic link to what is watched; follow it. A missing target is watched for
            // its creation; one that cannot be reached for lack of permission fails.
            let stats = match tokio::fs::metadata(&target.path).await {
                Ok(stats) => stats,
                Err(error) => {
                    let error = ErrnoException::from_io(&error, "stat", Some(&target.path));
                    if is_denied(&error) {
                        return Err(ScanError::Node(error));
                    }
                    continue;
                }
            };
            scanner.record(&target.path, &stats).await;
            if stats.is_file()
                && tokio::fs::symlink_metadata(&target.path)
                    .await
                    .is_ok_and(|stats| stats.file_type().is_symlink())
            {
                scanner.linked_files.insert(target.path.clone());
            }
            if stats.is_dir() {
                scanner.count_directory(&target.path)?;
                scanner
                    .scan_directory(index, target, target.path.clone())
                    .await?;
            }
        }
        Ok(Scan {
            snapshot: scanner.snapshot,
            linked_files: scanner.linked_files,
        })
    }

    /// Watch every existing ancestor of each target, each target directory, each target that is a symbolic link to a
    /// file (changes to that file are not events of the link's directory), and on Linux each directory below a
    /// recursive target (elsewhere one recursive watcher per target). Returns whether a watcher was added.
    fn reconcile_watchers(
        self: &Arc<Self>,
        state: &mut State,
        linked_files: &HashSet<String>,
    ) -> Reconciled {
        let mut wanted: IndexMap<String, bool> = IndexMap::new();
        for path in linked_files {
            wanted.insert(path.clone(), false);
        }
        let per_directory = matches!(platform(), "linux" | "android");
        for target in &self.targets {
            for ancestor in ancestors_of(&target.path) {
                if state
                    .snapshot
                    .get(&ancestor)
                    .is_some_and(|entry| entry.kind == EntryKind::Directory)
                    && !wanted.contains_key(&ancestor)
                {
                    wanted.insert(ancestor, false);
                }
            }
            if state.snapshot.get(&target.path).map(|entry| entry.kind)
                != Some(EntryKind::Directory)
            {
                continue;
            }
            let recursive_root = target.recursive && !per_directory;
            wanted.insert(target.path.clone(), recursive_root);
            if target.recursive && per_directory {
                for (path, entry) in &state.snapshot {
                    if entry.kind == EntryKind::Directory
                        && *path != target.path
                        && is_within(path, &target.path)
                    {
                        wanted.insert(path.clone(), false);
                    }
                }
            }
        }
        let installed: Vec<(String, Installed)> = state
            .watchers
            .iter()
            .map(|(path, installed)| (path.clone(), *installed))
            .collect();
        for (path, installed) in installed {
            let entry = state.snapshot.get(&path);
            // Gone, or replaced: a watcher follows the directory it was installed on, not the path.
            let replaced =
                entry.is_none_or(|entry| entry.dev != installed.dev || entry.ino != installed.ino);
            if !wanted.contains_key(&path) || replaced {
                if let Some(native) = state.native.as_mut() {
                    let _ = native.unwatch(Path::new(&path));
                }
                state.watchers.remove(&path);
            }
        }
        let mut added = false;
        for (path, recursive) in wanted {
            let Some(entry) = state.snapshot.get(&path) else {
                continue;
            };
            if state.watchers.contains_key(&path) {
                continue;
            }
            let (dev, ino) = (entry.dev, entry.ino);
            let linked = linked_files.contains(&path);
            let watched = match self.native_watcher(state) {
                Ok(native) => native.watch(
                    Path::new(&path),
                    if recursive {
                        RecursiveMode::Recursive
                    } else {
                        RecursiveMode::NonRecursive
                    },
                ),
                Err(error) => Err(error),
            };
            match watched {
                Ok(()) => {
                    state.watchers.insert(path, Installed { dev, ino, linked });
                    added = true;
                }
                // Out of watches or unsupported: compare snapshots from now on, and say coverage was uncertain.
                Err(error) if !is_skipped_watch_error(&error) => {
                    self.switch_to_polling(state);
                    return Reconciled::SwitchedToPolling;
                }
                Err(_) => {}
            }
        }
        Reconciled::Added(added)
    }

    /// The native watcher, created with the task that receives its events.
    fn native_watcher<'s>(
        self: &Arc<Self>,
        state: &'s mut State,
    ) -> Result<&'s mut RecommendedWatcher, notify::Error> {
        if state.native.is_none() {
            let (sender, receiver) = unbounded_channel();
            let native = notify::recommended_watcher(forward_events(sender))?;
            self.runtime
                .spawn(receive_events(Arc::downgrade(self), receiver));
            state.native = Some(native);
        }
        Ok(state
            .native
            .as_mut()
            .expect("native watcher was just created"))
    }

    /// The first half of upstream's `#switchToPolling`, under the lock: the rest delivers and schedules.
    fn switch_to_polling(&self, state: &mut State) {
        if state.mode == WatchMode::Polling {
            return;
        }
        state.mode = WatchMode::Polling;
        state.watchers.clear();
        if let Some(native) = state.native.take() {
            // Its event task ends once the watcher's sender is gone.
            drop(native);
        }
    }

    fn finish_switch_to_polling(self: &Arc<Self>) {
        self.deliver(FileChange::Overflow);
        let mut state = self.state.lock();
        if let Some(timer) = state.timer.take() {
            timer.abort();
        }
        self.schedule_poll(&mut state);
    }

    fn on_native_event(self: &Arc<Self>, event: notify::Result<notify::Event>) {
        let mut state = self.state.lock();
        if state.stopped {
            return;
        }
        match event {
            Ok(event) => {
                // A rescan notice or an event without a path is upstream's event without a file name.
                if event.need_rescan() || event.paths.is_empty() {
                    self.schedule_flush(&mut state);
                }
                for path in &event.paths {
                    let path = path.to_string_lossy();
                    if state
                        .watchers
                        .get(path.as_ref())
                        .is_some_and(|installed| installed.linked)
                    {
                        self.on_linked_file_event(&mut state, &path);
                    } else {
                        self.on_event(&mut state, &path);
                    }
                }
            }
            // A watched directory that disappears or fails: rescan, which also replaces the watcher.
            Err(error) => {
                for path in &error.paths {
                    let path = path.to_string_lossy();
                    if state.watchers.remove(path.as_ref()).is_some()
                        && let Some(native) = state.native.as_mut()
                    {
                        let _ = native.unwatch(Path::new(path.as_ref()));
                    }
                }
                self.schedule_flush(&mut state);
            }
        }
    }

    fn on_event(self: &Arc<Self>, state: &mut State, path: &str) {
        // Events about unrelated siblings of an ancestor, or about excluded entries, are ignored.
        let relevant = self.in_scope(path);
        if relevant {
            state.events.insert(self.reported(path));
        }
        if relevant || state.watchers.contains_key(path) {
            self.schedule_flush(state);
        }
    }

    /// The file a target links to changed: report the target.
    fn on_linked_file_event(self: &Arc<Self>, state: &mut State, target: &str) {
        state.events.insert(target.to_owned());
        self.schedule_flush(state);
    }

    fn in_scope(&self, path: &str) -> bool {
        for target in &self.targets {
            if is_within(&target.path, path) {
                return true;
            }
            if !is_within(path, &target.path) || path == target.path {
                continue;
            }
            let relative = path[target.path.len()..].trim_start_matches('/');
            let components: Vec<&str> = relative.split('/').collect();
            if !target.recursive && components.len() > 1 {
                continue;
            }
            if components.iter().any(|name| excluded(target, name)) {
                continue;
            }
            return true;
        }
        false
    }
}

/// Whether a failed native watch is skipped, as upstream skips `ENOENT`, `EACCES` and `EPERM`.
fn is_skipped_watch_error(error: &notify::Error) -> bool {
    match &error.kind {
        notify::ErrorKind::PathNotFound | notify::ErrorKind::WatchNotFound => true,
        notify::ErrorKind::Io(error) => {
            matches!(
                error.raw_os_error(),
                Some(libc::ENOENT | libc::EACCES | libc::EPERM)
            ) || matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied
            )
        }
        _ => false,
    }
}

/// The native watcher's callback: forwards events to the runtime, never blocking `notify`'s thread.
fn forward_events(
    sender: UnboundedSender<notify::Result<notify::Event>>,
) -> impl FnMut(notify::Result<notify::Event>) + Send + 'static {
    move |event| {
        let _ = sender.send(event);
    }
}

async fn receive_events(
    inner: Weak<Inner>,
    mut receiver: UnboundedReceiver<notify::Result<notify::Event>>,
) {
    while let Some(event) = receiver.recv().await {
        let Some(inner) = inner.upgrade() else {
            return;
        };
        inner.on_native_event(event);
    }
}

/// One scan's working sets: upstream's closure variables of `#scan`.
struct Scanner {
    max_directories: f64,
    polling: bool,
    snapshot: Snapshot,
    linked_files: HashSet<String>,
    // Directories are counted once, but traversed once per target: overlapping targets differ in recursion and
    // exclusions, and an entry recorded for one target must still be descended into for another.
    counted: HashSet<String>,
    traversed: HashSet<(usize, String)>,
    /// Kinds of listed entries, not following links: a target that links to a directory is recorded by `stat`, but
    /// symbolic links below a recursive target are not followed.
    listed: HashMap<String, EntryKind>,
}

impl Scanner {
    fn count_directory(&mut self, path: &str) -> Result<(), ScanError> {
        self.counted.insert(path.to_owned());
        if self.counted.len() as f64 > self.max_directories {
            return Err(ScanError::BudgetExceeded(format!(
                "Watched paths exceed {} directories",
                pi_js::number_to_string(self.max_directories)
            )));
        }
        Ok(())
    }

    async fn record(&mut self, path: &str, stats: &Metadata) {
        let mut hash = None;
        if self.polling
            && stats.is_file()
            && stats.len() <= HASH_MAX_BYTES
            && now_ms() - mtime_ms(stats) < HASH_RECENT_MS
        {
            hash = tokio::fs::read(path)
                .await
                .ok()
                .map(|content| hex::encode(Sha256::digest(&content)));
        }
        self.snapshot.insert(path.to_owned(), entry_of(stats, hash));
    }

    fn scan_directory<'s>(
        &'s mut self,
        index: usize,
        target: &'s ResolvedTarget,
        directory: String,
    ) -> BoxFuture<'s, Result<(), ScanError>> {
        async move {
            let key = (index, directory.clone());
            if self.traversed.contains(&key) {
                return Ok(());
            }
            self.traversed.insert(key);
            let names = match read_names(&directory).await {
                Ok(names) => names,
                Err(error) => {
                    // The watched directory itself must be readable; below it, unreadable directories are skipped.
                    if directory == target.path && is_denied(&error) {
                        return Err(ScanError::Node(error));
                    }
                    if ["ENOENT", "EACCES", "EPERM", "ENOTDIR"]
                        .iter()
                        .any(|code| error.has_code(code))
                    {
                        return Ok(());
                    }
                    return Err(ScanError::Node(error));
                }
            };
            for name in names {
                if excluded(target, &name) {
                    continue;
                }
                let path = child_path(&directory, &name);
                let kind = match self.listed.get(&path) {
                    Some(kind) => *kind,
                    None => {
                        let Ok(stats) = tokio::fs::symlink_metadata(&path).await else {
                            continue;
                        };
                        let kind = entry_of(&stats, None).kind;
                        self.listed.insert(path.clone(), kind);
                        // A target's own entry (following links) wins over its listing by another target.
                        if !self.snapshot.contains_key(&path) {
                            self.record(&path, &stats).await;
                        }
                        kind
                    }
                };
                if target.recursive && kind == EntryKind::Directory {
                    self.count_directory(&path)?;
                    self.scan_directory(index, target, path).await?;
                }
            }
            Ok(())
        }
        .boxed()
    }
}

/// `readdir(directory)`: entry names.
async fn read_names(directory: &str) -> Result<Vec<String>, ErrnoException> {
    let error = |error: std::io::Error| ErrnoException::from_io(&error, "scandir", Some(directory));
    let mut entries = tokio::fs::read_dir(directory).await.map_err(error)?;
    let mut names = Vec::new();
    while let Some(entry) = entries.next_entry().await.map_err(error)? {
        names.push(entry.file_name().to_string_lossy().into_owned());
    }
    Ok(names)
}

/// Whether any path, or its nearest existing ancestor, is on a file system that does not report remote changes.
async fn any_unreliable(paths: &[&str]) -> bool {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        for path in paths {
            let mut candidates = vec![(*path).to_owned()];
            candidates.extend(ancestors_of(path));
            for candidate in candidates {
                let Some(file_system_type) = statfs_type(&candidate).await else {
                    continue;
                };
                if UNRELIABLE_FILE_SYSTEMS.contains(&file_system_type) {
                    return true;
                }
                break;
            }
        }
        false
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    {
        let _ = paths;
        false
    }
}

/// `statfs(path).type`.
#[cfg(any(target_os = "linux", target_os = "android"))]
async fn statfs_type(path: &str) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(std::ffi::OsStr::new(path).as_bytes()).ok()?;
    tokio::task::spawn_blocking(move || {
        let mut info = std::mem::MaybeUninit::<libc::statfs>::uninit();
        // SAFETY: `path` is a NUL-terminated string and `info` points to writable memory for one `statfs`.
        let result = unsafe { libc::statfs(path.as_ptr(), info.as_mut_ptr()) };
        if result != 0 {
            return None;
        }
        // SAFETY: statfs(2) succeeded, so it filled `info`.
        let info = unsafe { info.assume_init() };
        #[allow(clippy::unnecessary_cast)]
        Some(info.f_type as u64)
    })
    .await
    .ok()
    .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chord::context::BACKGROUND_CONTEXT;

    #[test]
    fn walks_ancestors_and_scopes() {
        assert_eq!(ancestors_of("/a/b/c"), ["/a/b", "/a", "/"]);
        assert_eq!(dirname("/"), "/");
        assert!(is_within("/a/b", "/a"));
        assert!(is_within("/a", "/"));
        assert!(!is_within("/ab", "/a"));
    }

    async fn wait_for(
        received: &Arc<Mutex<Vec<FileChange>>>,
        found: impl Fn(&[FileChange]) -> bool,
    ) -> bool {
        for _ in 0..100 {
            if found(&received.lock()) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        false
    }

    fn reports(changes: &[FileChange], wanted: &str) -> bool {
        changes.iter().any(|change| {
            matches!(change, FileChange::Paths { paths } if paths.iter().any(|path| path == wanted))
        })
    }

    async fn watch(root: &str, mode: WatchMode) -> (NodeFileWatcher, Arc<Mutex<Vec<FileChange>>>) {
        let received = Arc::new(Mutex::new(Vec::new()));
        let sink = received.clone();
        let watcher = NodeFileWatcher::open(
            &[WatchTarget {
                path: root.to_owned(),
                recursive: Some(true),
                exclude: None,
            }],
            str::to_owned,
            Arc::new(move |change| {
                sink.lock().push(change);
                Ok(())
            }),
            NodeWatchOptions {
                mode: Some(mode),
                poll_interval_ms: Some(100.0),
                max_directories: None,
            },
        )
        .await
        .map_err(|_| "open failed")
        .unwrap();
        (watcher, received)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reports_changes_natively() {
        let root = tempfile::tempdir().unwrap();
        let root_path = root.path().to_string_lossy().into_owned();
        let (watcher, received) = watch(&root_path, WatchMode::Native).await;
        assert_eq!(watcher.mode(), WatchMode::Native);
        let file = format!("{root_path}/sub/file.txt");
        std::fs::create_dir(format!("{root_path}/sub")).unwrap();
        std::fs::write(&file, "hello").unwrap();
        assert!(wait_for(&received, |changes| reports(changes, &file)).await);
        watcher.stop(&BACKGROUND_CONTEXT).await;
        let count = received.lock().len();
        std::fs::write(format!("{root_path}/after.txt"), "x").unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(received.lock().len(), count);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reports_changes_by_polling() {
        let root = tempfile::tempdir().unwrap();
        let root_path = root.path().to_string_lossy().into_owned();
        let (watcher, received) = watch(&root_path, WatchMode::Polling).await;
        let file = format!("{root_path}/file.txt");
        std::fs::write(&file, "one").unwrap();
        assert!(wait_for(&received, |changes| reports(changes, &file)).await);
        received.lock().clear();
        // Same size, possibly the same timestamp: only the hash tells them apart.
        std::fs::write(&file, "two").unwrap();
        assert!(wait_for(&received, |changes| reports(changes, &file)).await);
        watcher.stop(&BACKGROUND_CONTEXT).await;
    }

    #[tokio::test]
    async fn fails_past_the_directory_budget() {
        let root = tempfile::tempdir().unwrap();
        for name in ["a", "b", "c"] {
            std::fs::create_dir(root.path().join(name)).unwrap();
        }
        let opened = NodeFileWatcher::open(
            &[WatchTarget {
                path: root.path().to_string_lossy().into_owned(),
                recursive: Some(true),
                exclude: None,
            }],
            str::to_owned,
            Arc::new(|_| Ok(())),
            NodeWatchOptions {
                mode: Some(WatchMode::Polling),
                poll_interval_ms: None,
                max_directories: Some(2.0),
            },
        )
        .await;
        match opened {
            Err(NodeError::File(error)) => {
                assert_eq!(error.code, FileErrorCode::Invalid);
                assert_eq!(error.message, "Watched paths exceed 2 directories");
            }
            _ => panic!("expected the budget error"),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reports_a_missing_target_once_created_and_skips_excluded_names() {
        let root = tempfile::tempdir().unwrap();
        let root_path = root.path().to_string_lossy().into_owned();
        let target = format!("{root_path}/later");
        let received = Arc::new(Mutex::new(Vec::new()));
        let sink = received.clone();
        let watcher = NodeFileWatcher::open(
            &[
                WatchTarget {
                    path: target.clone(),
                    recursive: None,
                    exclude: None,
                },
                WatchTarget {
                    path: root_path.clone(),
                    recursive: Some(true),
                    exclude: Some(super::super::WatchExclude {
                        hidden: Some(true),
                        names: Some(vec!["node_modules".to_owned()]),
                    }),
                },
            ],
            str::to_owned,
            Arc::new(move |change| {
                sink.lock().push(change);
                Ok(())
            }),
            NodeWatchOptions::default(),
        )
        .await
        .map_err(|_| "open failed")
        .unwrap();
        std::fs::write(format!("{root_path}/.hidden"), "x").unwrap();
        std::fs::create_dir(format!("{root_path}/node_modules")).unwrap();
        std::fs::write(&target, "x").unwrap();
        assert!(wait_for(&received, |changes| reports(changes, &target)).await);
        tokio::time::sleep(Duration::from_millis(700)).await;
        {
            let changes = received.lock();
            assert!(!reports(&changes, &format!("{root_path}/.hidden")));
            assert!(!reports(&changes, &format!("{root_path}/node_modules")));
        }
        watcher.stop(&BACKGROUND_CONTEXT).await;
    }
}
