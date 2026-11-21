//! Capture, restore, and compare file contents and permissions in a workspace.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, Metadata};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};
use areplay_types::{FileChangeKind, FileDiff, FileSnapshotEntry, WorkspaceSnapshot};
use chrono::Utc;
use sha2::{Digest, Sha256};
use similar::TextDiff;
use uuid::Uuid;
use walkdir::{DirEntry, WalkDir};

use crate::store::{BundleStore, sha256};

const EXCLUDED_NAMES: &[&str] = &[
    ".git",
    "target",
    "node_modules",
    ".venv",
    "__pycache__",
    ".DS_Store",
];

const EXCLUDED_SUFFIXES: &[&str] = &[".areplay", ".areplay-wal", ".areplay-shm"];

/// Workspace paths omitted from capture and protected during restore.
#[derive(Debug, Clone)]
pub struct SnapshotOptions {
    /// Additional workspace-relative file or directory prefixes.
    pub exclude_prefixes: Vec<PathBuf>,
    /// Files larger than this are skipped during capture and protected from cleanup.
    pub max_file_bytes: u64,
}

impl Default for SnapshotOptions {
    fn default() -> Self {
        Self {
            exclude_prefixes: Vec::new(),
            max_file_bytes: 16 * 1024 * 1024,
        }
    }
}

impl SnapshotOptions {
    fn excludes(&self, relative: &Path) -> bool {
        relative.components().any(|part| {
            let Some(name) = part.as_os_str().to_str() else {
                return true;
            };
            EXCLUDED_NAMES
                .iter()
                .any(|excluded| name.eq_ignore_ascii_case(excluded))
                || EXCLUDED_SUFFIXES.iter().any(|suffix| {
                    name.len()
                        .checked_sub(suffix.len())
                        .and_then(|start| name.get(start..))
                        .is_some_and(|end| end.eq_ignore_ascii_case(suffix))
                })
        }) || self
            .exclude_prefixes
            .iter()
            .any(|prefix| relative.starts_with(prefix))
    }
}

/// Captures regular files and saves their manifest and blobs in one transaction.
pub fn capture_workspace(
    store: &BundleStore,
    run_id: &str,
    root: &Path,
    opts: &SnapshotOptions,
) -> Result<WorkspaceSnapshot> {
    let root = root
        .canonicalize()
        .with_context(|| format!("resolve workspace {}", root.display()))?;
    ensure!(
        root.is_dir(),
        "workspace {} is not a directory",
        root.display()
    );

    store.write_transaction(|| {
        ensure!(store.get_run(run_id)?.is_some(), "run {run_id:?} not found");
        let mut entries = Vec::new();
        let mut walk = workspace_walk(&root).into_iter();
        while let Some(entry) = walk.next() {
            let entry = entry?;
            let relative = relative_path(&root, &entry)?;
            if opts.excludes(relative) {
                if entry.file_type().is_dir() {
                    walk.skip_current_dir();
                }
                continue;
            }
            if !entry.file_type().is_file() {
                continue;
            }

            let name = manifest_name(relative)?;
            let metadata = entry.metadata()?;
            if metadata.len() > opts.max_file_bytes {
                continue;
            }
            let file = File::open(entry.path())
                .with_context(|| format!("open workspace file {}", entry.path().display()))?;
            let opened = file.metadata()?;
            ensure!(
                same_file(&metadata, &opened),
                "workspace file {} changed while opening it",
                entry.path().display()
            );
            let mut bytes = Vec::new();
            file.take(opts.max_file_bytes.saturating_add(1))
                .read_to_end(&mut bytes)?;
            let size_bytes = u64::try_from(bytes.len())?;
            if size_bytes <= opts.max_file_bytes {
                entries.push(FileSnapshotEntry {
                    rel_path: name.into_owned(),
                    sha256: store.put_blob(&bytes)?,
                    size_bytes,
                    unix_mode: unix_mode(&opened),
                });
            }
        }

        // Sort the stored paths independently of the walk's component ordering.
        entries.sort_unstable_by(|left, right| left.rel_path.cmp(&right.rel_path));
        let snapshot = WorkspaceSnapshot {
            snapshot_id: Uuid::new_v4().to_string(),
            created_at_ms: Utc::now().timestamp_millis(),
            root_hash: root_hash(&entries),
            file_count: entries.len(),
            total_bytes: entries.iter().map(|entry| entry.size_bytes).sum(),
            entries,
        };
        store.insert_snapshot(run_id, &snapshot)?;
        Ok(snapshot)
    })
}

/// Restores regular files from a snapshot and removes extra tracked files.
/// Excluded files, symlinks, and files above the size cap are protected during cleanup.
pub fn restore_workspace(
    store: &BundleStore,
    snapshot_id: &str,
    target_dir: &Path,
    opts: &SnapshotOptions,
) -> Result<()> {
    let snapshot = store
        .get_snapshot(snapshot_id)?
        .with_context(|| format!("snapshot {snapshot_id:?} not found"))?;
    let (files, directories) = restore_paths(&snapshot, opts)?;
    let mut cleanup = Cleanup::default();
    match metadata_if_present(target_dir)? {
        Some(metadata) => {
            ensure!(
                metadata.is_dir(),
                "restore target {} is not a directory",
                target_dir.display()
            );
            cleanup = plan_cleanup(target_dir, &files, &directories, opts)?;
        }
        None => fs::create_dir_all(target_dir)?,
    }
    let root = target_dir.canonicalize()?;
    let staging = StagingDirectory::create(&root)?;

    for (relative, entry) in files {
        let content = store
            .get_blob(&entry.sha256)?
            .with_context(|| format!("missing blob {} for {}", entry.sha256, entry.rel_path))?;
        ensure!(
            u64::try_from(content.len())? == entry.size_bytes && sha256(&content) == entry.sha256,
            "invalid blob {} for {}",
            entry.sha256,
            entry.rel_path
        );
        let staged_file = staging.0.join(relative);
        fs::create_dir_all(staged_file.parent().context("missing staging directory")?)?;
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&staged_file)
            .and_then(|mut file| io::Write::write_all(&mut file, &content))?;
        set_unix_mode(&staged_file, entry.unix_mode)?;
    }

    cleanup.apply(&root)?;
    for entry in &snapshot.entries {
        let relative = Path::new(&entry.rel_path);
        let destination = checked_destination(&root, relative, true)?;
        if let Some(metadata) = metadata_if_present(&destination)? {
            ensure!(
                metadata.is_file(),
                "cannot replace {}",
                destination.display()
            );
        }
        fs::rename(staging.0.join(relative), &destination)
            .with_context(|| format!("restore file {}", destination.display()))?;
    }
    Ok(())
}

type RestoreFiles<'a> = BTreeMap<&'a Path, &'a FileSnapshotEntry>;

fn restore_paths<'a>(
    snapshot: &'a WorkspaceSnapshot,
    opts: &SnapshotOptions,
) -> Result<(RestoreFiles<'a>, BTreeSet<&'a Path>)> {
    let mut files = BTreeMap::new();
    let mut directories = BTreeSet::new();
    for entry in &snapshot.entries {
        let path = checked_relative_path(&entry.rel_path)?;
        ensure!(
            !opts.excludes(path),
            "snapshot path {:?} is excluded",
            entry.rel_path
        );
        ensure!(
            files.insert(path, entry).is_none(),
            "duplicate snapshot path {:?}",
            entry.rel_path
        );
        directories.extend(path.ancestors().skip(1));
    }
    if let Some(path) = directories.iter().find(|path| files.contains_key(**path)) {
        bail!(
            "snapshot path {} is both a file and a directory",
            path.display()
        );
    }
    Ok((files, directories))
}

#[derive(Default)]
struct Cleanup {
    files: Vec<PathBuf>,
    directories: Vec<PathBuf>,
}

impl Cleanup {
    fn apply(self, root: &Path) -> Result<()> {
        for relative in self.files {
            let path = checked_destination(root, &relative, false)?;
            ensure!(
                fs::symlink_metadata(&path)?.is_file(),
                "cannot remove {}",
                path.display()
            );
            fs::remove_file(&path).with_context(|| format!("remove file {}", path.display()))?;
        }
        for relative in self.directories.into_iter().rev() {
            let path = checked_destination(root, &relative, false)?;
            fs::remove_dir(&path)
                .with_context(|| format!("remove directory {}", path.display()))?;
        }
        Ok(())
    }
}

fn plan_cleanup(
    root: &Path,
    files: &RestoreFiles<'_>,
    directories: &BTreeSet<&Path>,
    opts: &SnapshotOptions,
) -> Result<Cleanup> {
    let mut cleanup = Cleanup::default();
    let mut walk = workspace_walk(root).into_iter();
    while let Some(entry) = walk.next() {
        let entry = entry?;
        let relative = relative_path(root, &entry)?;
        let wanted_file = files.contains_key(relative);
        let wanted_directory = directories.contains(relative);
        let inside_wanted_file = relative
            .ancestors()
            .skip(1)
            .any(|ancestor| files.contains_key(ancestor));

        if opts.excludes(relative) || manifest_name(relative).is_err() {
            ensure!(
                !(wanted_file || wanted_directory || inside_wanted_file),
                "protected path {} blocks restore",
                entry.path().display()
            );
            if entry.file_type().is_dir() {
                walk.skip_current_dir();
            }
        } else if entry.file_type().is_dir() {
            if wanted_file || inside_wanted_file {
                cleanup.directories.push(relative.to_path_buf());
            }
        } else if entry.file_type().is_file() {
            if !wanted_file && entry.metadata()?.len() <= opts.max_file_bytes {
                cleanup.files.push(relative.to_path_buf());
            } else if !wanted_file {
                ensure!(
                    !(wanted_directory || inside_wanted_file),
                    "oversized file {} blocks restore",
                    entry.path().display()
                );
            }
        } else {
            ensure!(
                !(wanted_file || wanted_directory || inside_wanted_file),
                "special file {} blocks restore",
                entry.path().display()
            );
        }
    }
    Ok(cleanup)
}

fn workspace_walk(root: &Path) -> WalkDir {
    WalkDir::new(root)
        .min_depth(1)
        .follow_links(false)
        .sort_by_file_name()
}

fn relative_path<'a>(root: &Path, entry: &'a DirEntry) -> Result<&'a Path> {
    Ok(entry.path().strip_prefix(root)?)
}

fn manifest_name(relative: &Path) -> Result<Cow<'_, str>> {
    let name = relative
        .to_str()
        .with_context(|| format!("non-UTF-8 workspace path {}", relative.display()))?;
    #[cfg(windows)]
    let name = Cow::Owned(name.replace('\\', "/"));
    #[cfg(not(windows))]
    let name = Cow::Borrowed(name);
    checked_relative_path(&name)?;
    Ok(name)
}

fn checked_relative_path(name: &str) -> Result<&Path> {
    let path = Path::new(name);
    ensure!(
        !path.is_absolute()
            && !name.contains(['\\', '\0'])
            && name.as_bytes().get(1) != Some(&b':')
            && name.split('/').all(|part| !matches!(part, "" | "." | ".."))
            && path
                .components()
                .all(|part| matches!(part, std::path::Component::Normal(_))),
        "unsafe snapshot path {name:?}"
    );
    #[cfg(windows)]
    ensure!(
        !name.contains(':') && name.split('/').all(|part| !part.ends_with(['.', ' '])),
        "unsafe snapshot path {name:?}"
    );
    Ok(path)
}

fn metadata_if_present(path: &Path) -> io::Result<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

fn checked_destination(root: &Path, relative: &Path, create_parents: bool) -> Result<PathBuf> {
    let parent = relative.parent().context("snapshot path has no parent")?;
    let mut current = root.to_path_buf();
    for part in parent.components() {
        current.push(part);
        match metadata_if_present(&current)? {
            Some(metadata) => {
                ensure!(
                    metadata.is_dir(),
                    "restore path {} is not a directory",
                    current.display()
                );
            }
            None if create_parents => fs::create_dir(&current)?,
            None => bail!("missing restore directory {}", current.display()),
        }
    }
    Ok(root.join(relative))
}

struct StagingDirectory(PathBuf);

impl StagingDirectory {
    fn create(root: &Path) -> Result<Self> {
        let path = root.join(format!("restore-{}.areplay", Uuid::new_v4()));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&path)?;
        Ok(Self(path))
    }
}

impl Drop for StagingDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn root_hash(entries: &[FileSnapshotEntry]) -> String {
    let mut hash = Sha256::new();
    for entry in entries {
        hash.update((entry.rel_path.len() as u64).to_le_bytes());
        hash.update(entry.rel_path.as_bytes());
        hash.update(entry.sha256.as_bytes());
        hash.update(entry.unix_mode.to_le_bytes());
    }
    hex::encode(hash.finalize())
}

#[cfg(unix)]
fn same_file(expected: &Metadata, opened: &Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    opened.is_file() && expected.dev() == opened.dev() && expected.ino() == opened.ino()
}

#[cfg(not(unix))]
fn same_file(_expected: &Metadata, opened: &Metadata) -> bool {
    opened.is_file()
}

#[cfg(unix)]
fn unix_mode(metadata: &Metadata) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    metadata.permissions().mode() & 0o777
}

#[cfg(not(unix))]
fn unix_mode(_metadata: &Metadata) -> u32 {
    0
}

#[cfg(unix)]
fn set_unix_mode(path: &Path, mode: u32) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(mode & 0o777))
}

#[cfg(not(unix))]
fn set_unix_mode(_path: &Path, _mode: u32) -> io::Result<()> {
    Ok(())
}

/// Compares two snapshots in the same store and requires the changed file blobs.
pub fn diff_snapshots(
    store: &BundleStore,
    before_id: &str,
    after_id: &str,
) -> Result<Vec<FileDiff>> {
    let before = store
        .get_snapshot(before_id)?
        .with_context(|| format!("snapshot {before_id:?} not found"))?;
    let after = store
        .get_snapshot(after_id)?
        .with_context(|| format!("snapshot {after_id:?} not found"))?;
    let diffs = compare_snapshots(store, &before, store, &after)?;
    ensure!(!diffs.missing_blobs, "snapshot diff is missing file blobs");
    Ok(diffs.files)
}

pub(crate) struct SnapshotDiffs {
    pub files: Vec<FileDiff>,
    pub missing_blobs: bool,
}

pub(crate) fn compare_snapshots(
    before_store: &BundleStore,
    before: &WorkspaceSnapshot,
    after_store: &BundleStore,
    after: &WorkspaceSnapshot,
) -> Result<SnapshotDiffs> {
    let mut paths = BTreeMap::new();
    for entry in &before.entries {
        paths.entry(&entry.rel_path).or_insert((None, None)).0 = Some(entry);
    }
    for entry in &after.entries {
        paths.entry(&entry.rel_path).or_insert((None, None)).1 = Some(entry);
    }
    let mut diffs = SnapshotDiffs {
        files: Vec::new(),
        missing_blobs: false,
    };
    for (path, (before, after)) in paths {
        let kind = match (before, after) {
            (None, Some(_)) => FileChangeKind::Added,
            (Some(_), None) => FileChangeKind::Deleted,
            (Some(left), Some(right)) if left != right => FileChangeKind::Modified,
            _ => continue,
        };
        let before_bytes = read_file_blob(before, before_store, after_store)?;
        let after_bytes = read_file_blob(after, after_store, before_store)?;
        diffs.missing_blobs |= before_bytes.is_none() || after_bytes.is_none();
        let before_text = before_bytes.as_deref().map(text_content);
        let after_text = after_bytes.as_deref().map(text_content);
        let is_binary = matches!(before_text, Some(None)) || matches!(after_text, Some(None));
        let unified_diff = match (before_text, after_text) {
            (Some(Some(left)), Some(Some(right))) if left != right => {
                Some(unified_diff(path, kind, left, right))
            }
            _ => None,
        };
        diffs.files.push(FileDiff {
            rel_path: path.clone(),
            kind,
            before_sha256: before.map(|file| file.sha256.clone()),
            after_sha256: after.map(|file| file.sha256.clone()),
            unified_diff,
            is_binary,
        });
    }
    Ok(diffs)
}

fn read_file_blob(
    entry: Option<&FileSnapshotEntry>,
    primary: &BundleStore,
    secondary: &BundleStore,
) -> Result<Option<Vec<u8>>> {
    let Some(entry) = entry else {
        return Ok(Some(Vec::new()));
    };
    match primary.get_blob(&entry.sha256)? {
        None if !std::ptr::eq(primary, secondary) => secondary.get_blob(&entry.sha256),
        blob => Ok(blob),
    }
}

fn text_content(content: &[u8]) -> Option<&str> {
    if content.contains(&0) {
        return None;
    }
    std::str::from_utf8(content).ok()
}

fn unified_diff(path: &str, kind: FileChangeKind, before: &str, after: &str) -> String {
    let old_path = match kind {
        FileChangeKind::Added => "/dev/null".to_owned(),
        _ => diff_header_path("a", path),
    };
    let new_path = match kind {
        FileChangeKind::Deleted => "/dev/null".to_owned(),
        _ => diff_header_path("b", path),
    };
    TextDiff::from_lines(before, after)
        .unified_diff()
        .header(&old_path, &new_path)
        .to_string()
}

fn diff_header_path(prefix: &str, path: &str) -> String {
    let name = format!("{prefix}/{path}");
    if name.chars().any(char::is_control) {
        format!("{name:?}")
    } else {
        name
    }
}
