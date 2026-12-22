//! Where `migrate` keeps its files when no volume is mounted at the export folder: in RAM.
//!
//! | situation | files | a new container can resume |
//! |-----------|-------|----------------------------|
//! | a volume / bind mount at (or above) the export folder | there | yes |
//! | container without one, status page stays open | RAM (`/dev/shm`), downloadable from the page | no |
//! | container without one, no page or `STATUS_KEEP=false` | the container's own folder (`docker cp`) | no |
//! | not in a container | the export folder | yes |
//!
//! Without a volume, `/export` is a folder in Docker's data directory - often on an SD card -
//! that `--rm` deletes at the end. The reports, state.json and the log are small, so they are
//! kept in the container's RAM disk instead.
//!
//! The rest of i2vm does not know about any of this: [`choose`] points `export_dir` at a
//! symlink. If the RAM disk (64 MB by default in Docker) gets tight, [`relocate_if_low`] copies
//! the files to the container's folder between two chunks and flips the symlink.
//!
//! Guard against double imports: a container that is *restarted* (`docker start`, a restart
//! policy) has lost its RAM disk and with it state.json. So with the first batch
//! VictoriaMetrics confirms, a tiny marker file is written to the container's folder; if a
//! start finds it, i2vm refuses instead of importing everything a second time.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use anyhow::{bail, Context, Result};

use crate::cli::CommonArgs;

const SHM: &str = "/dev/shm";
const MARKER: &str = ".i2vm-imported-without-volume";
/// Free RAM-disk space needed to use it at all.
const MIN_FREE_START: u64 = 32 * 1024 * 1024;
/// Below this, the files move to the container's folder (checked after every chunk; one chunk
/// adds about 250 bytes per series to the report).
const MIN_FREE_RUN: u64 = 24 * 1024 * 1024;

struct Ram {
    /// `/dev/shm/i2vm-<pid>-<time>`, holds `files/` and the symlink
    base: PathBuf,
    /// what `export_dir` points to; target: `files/` or, after a move, `disk`
    link: PathBuf,
    /// the container's own export folder
    disk: PathBuf,
}

static RAM: Mutex<Option<Ram>> = Mutex::new(None);
/// files are in RAM right now
static IN_RAM: AtomicBool = AtomicBool::new(false);
/// in a container without a volume (whether or not the files are in RAM)
static NO_VOLUME: AtomicBool = AtomicBool::new(false);
static MARKED: AtomicBool = AtomicBool::new(false);

/// True if a new container could not resume this run, because no volume is mounted.
pub fn no_volume() -> bool {
    NO_VOLUME.load(Ordering::Relaxed)
}

/// What to tell the user after a stop.
pub fn resume_hint() -> &'static str {
    if !crate::stop::exit_requested() && !crate::chooser::runs().is_null() {
        // the program goes on and has everything it needs, volume or not
        "start it again in the list of the page to continue exactly there"
    } else if no_volume() {
        "no volume is mounted, so a new container cannot resume: start again with an empty VictoriaMetrics \
         (and with -v <name>:/export to be able to resume next time)"
    } else {
        "run the same command again to resume"
    }
}

/// Is `path` on its own mount (volume, bind mount, tmpfs) rather than on the root file system?
/// `mountinfo`: content of `/proc/self/mountinfo`, field 5 is the mount point.
pub fn is_mounted(mountinfo: &str, path: &Path) -> bool {
    mountinfo
        .lines()
        .filter_map(|l| l.split(' ').nth(4))
        // the kernel writes blanks in paths as \040
        .map(|m| PathBuf::from(m.replace("\\040", " ")))
        .any(|m| m != Path::new("/") && path.starts_with(&m))
}

fn in_container() -> bool {
    Path::new("/.dockerenv").exists() || Path::new("/run/.containerenv").exists()
}

/// Free bytes on the file system of `path` (0 if unknown).
pub fn free_bytes(path: &Path) -> u64 {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::ffi::OsStrExt;
        let Ok(c) = std::ffi::CString::new(path.as_os_str().as_bytes()) else {
            return 0;
        };
        // SAFETY: `c` is a valid C string and `st` a zeroed statvfs the call fills in
        unsafe {
            let mut st: libc::statvfs = std::mem::zeroed();
            if libc::statvfs(c.as_ptr(), &mut st) == 0 {
                #[allow(clippy::unnecessary_cast)] // field widths differ per architecture
                return st.f_bavail as u64 * st.f_frsize as u64;
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = path;
    0
}

/// Decide where the files of this `migrate` run go (see the table above); changes
/// `common.export_dir` when that is RAM. `ram_ok`: the page stays open, so the files can be
/// downloaded. `force`: FORCE=true, import again even if the marker is there.
pub fn choose(common: &mut CommonArgs, ram_ok: bool, force: bool) -> Result<()> {
    if !in_container() {
        return Ok(());
    }
    common.ensure_export_dir()?;
    let disk = common.export_dir.canonicalize()?;
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
    if mountinfo.is_empty() || is_mounted(&mountinfo, &disk) {
        return Ok(());
    }
    NO_VOLUME.store(true, Ordering::Relaxed);
    if disk.join(MARKER).exists() && !force {
        bail!(
            "this container already imported data and was restarted. Without a volume its state was only in RAM, \
             so it cannot resume, and importing again would store the points twice. Start a new container with an \
             empty VictoriaMetrics (add -v <name>:/export to be able to resume), or set FORCE=true to import anyway"
        );
    }
    // a restarted container whose files are in its own folder: go on there, it can resume
    if !ram_ok || disk.join("state.json").exists() || free_bytes(Path::new(SHM)) < MIN_FREE_START {
        return Ok(());
    }
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let base = Path::new(SHM).join(format!("i2vm-{}-{t}", std::process::id()));
    let link = base.join("export");
    // a read-only /dev/shm or the like: keep the container's folder
    if let Err(e) = std::fs::create_dir_all(base.join("files"))
        .and_then(|_| symlink(&base.join("files"), &link))
    {
        log!(
            "note: cannot keep the files in RAM ({e}), using {}",
            disk.display()
        );
        let _ = std::fs::remove_dir_all(&base);
        return Ok(());
    }
    common.export_dir = link.clone();
    if let Ok(mut g) = RAM.lock() {
        *g = Some(Ram { base, link, disk });
    }
    IN_RAM.store(true, Ordering::Relaxed);
    Ok(())
}

/// The notice at the start of a run without a volume (log and status page).
pub fn announce() {
    if !no_volume() {
        return;
    }
    let place = if IN_RAM.load(Ordering::Relaxed) {
        "reports, state and log are kept in RAM - download them from the status page before you stop i2vm"
    } else {
        "reports, state and log are kept inside the container"
    };
    let text = format!(
        "No volume is mounted at the export folder: {place}. A run that is stopped halfway cannot be resumed by a \
         new container; mount one with -v <name>:/export if you want that."
    );
    log!("NOTE: {text}");
    crate::status::warn(&text);
}

/// The export folder as shown in the page's configuration.
pub fn describe(export_dir: &Path) -> String {
    if IN_RAM.load(Ordering::Relaxed) {
        "in RAM (no volume mounted)".into()
    } else {
        export_dir.display().to_string()
    }
}

/// The export folder on disk, also while the files are in RAM - for large files.
pub fn disk_dir(export_dir: &Path) -> PathBuf {
    match RAM.lock() {
        Ok(g) => g
            .as_ref()
            .map_or(export_dir.to_path_buf(), |r| r.disk.clone()),
        Err(_) => export_dir.to_path_buf(),
    }
}

/// VictoriaMetrics confirmed a batch: leave the marker (once, only while the state is in RAM).
pub fn mark_imported() {
    if !IN_RAM.load(Ordering::Relaxed) || MARKED.swap(true, Ordering::Relaxed) {
        return;
    }
    if let Ok(g) = RAM.lock() {
        if let Some(r) = g.as_ref() {
            let _ = std::fs::write(
                r.disk.join(MARKER),
                "see ramdir.rs: prevents a double import after a restart\n",
            );
        }
    }
}

/// Between two chunks: if the RAM disk gets tight, move the files to the container's folder.
/// Returns true if they moved - open files (log, report) then have to be reopened.
pub fn relocate_if_low() -> Result<bool> {
    if !IN_RAM.load(Ordering::Relaxed) {
        return Ok(false);
    }
    let Ok(g) = RAM.lock() else { return Ok(false) };
    let Some(r) = g.as_ref() else {
        return Ok(false);
    };
    let forced = std::env::var_os("I2VM_TEST_RAM_RELOCATE").is_some(); // CI only
    if !forced && free_bytes(&r.base) >= MIN_FREE_RUN {
        return Ok(false);
    }
    relocate(r).with_context(|| format!("moving the files from RAM to {}", r.disk.display()))?;
    IN_RAM.store(false, Ordering::Relaxed);
    let text = format!(
        "The RAM disk is getting full: reports, state and log moved to {} inside the container.",
        r.disk.display()
    );
    log!("NOTE: {text}");
    crate::status::warn(&text);
    Ok(true)
}

/// Copy a folder with its subfolders (one per bucket, when they were chosen in the page).
fn copy_tree(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    for e in std::fs::read_dir(from)? {
        let e = e?;
        if e.file_type()?.is_dir() {
            copy_tree(&e.path(), &to.join(e.file_name()))?;
        } else {
            std::fs::copy(e.path(), to.join(e.file_name()))?;
        }
    }
    Ok(())
}

fn relocate(r: &Ram) -> Result<()> {
    let files = r.base.join("files");
    copy_tree(&files, &r.disk)?;
    // flip the symlink atomically, then free the RAM
    let tmp = r.base.join("export.new");
    symlink(&r.disk, &tmp)?;
    std::fs::rename(&tmp, &r.link)?;
    let _ = std::fs::remove_dir_all(&files);
    // state.json is on disk now, a restarted container can use it
    let _ = std::fs::remove_file(r.disk.join(MARKER));
    Ok(())
}

/// At the end of the process (matters only if /dev/shm outlives the container: --ipc=host).
pub fn cleanup() {
    if let Ok(mut g) = RAM.lock() {
        if let Some(r) = g.take() {
            let _ = std::fs::remove_dir_all(&r.base);
        }
    }
}

#[cfg(unix)]
fn symlink(target: &Path, link: &Path) -> std::io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}

#[cfg(not(unix))]
fn symlink(_: &Path, _: &Path) -> std::io::Result<()> {
    Err(std::io::ErrorKind::Unsupported.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mounted_or_not() {
        let base = "600 500 0:50 / / rw,relatime - overlay overlay rw\n\
                    601 600 0:51 / /proc rw - proc proc rw\n\
                    602 600 0:52 / /dev/shm rw - tmpfs shm rw\n";
        assert!(!is_mounted(base, Path::new("/export")));
        let vol = format!("{base}603 600 8:1 /volumes/x/_data /export rw - ext4 /dev/sda1 rw\n");
        assert!(is_mounted(&vol, Path::new("/export")));
        assert!(is_mounted(&vol, Path::new("/export/sub"))); // a folder inside a volume
        assert!(!is_mounted(&vol, Path::new("/export2"))); // only the same prefix as text
        let blank = "603 600 8:1 / /my\\040export rw - ext4 /dev/sda1 rw\n";
        assert!(is_mounted(blank, Path::new("/my export")));
    }

    #[test]
    fn relocate_moves_files_and_flips_the_link() {
        let root = std::env::temp_dir().join(format!("i2vm-ram-{}", std::process::id()));
        let r = Ram {
            base: root.join("shm"),
            link: root.join("shm/export"),
            disk: root.join("disk"),
        };
        std::fs::create_dir_all(r.base.join("files")).unwrap();
        std::fs::create_dir_all(&r.disk).unwrap();
        symlink(&r.base.join("files"), &r.link).unwrap();
        std::fs::write(r.link.join("state.json"), "{}").unwrap();
        std::fs::write(r.disk.join(MARKER), "").unwrap();
        relocate(&r).unwrap();
        // the same path as before now leads to the disk folder
        assert_eq!(
            std::fs::read_to_string(r.link.join("state.json")).unwrap(),
            "{}"
        );
        std::fs::write(r.link.join("new"), "x").unwrap();
        assert!(r.disk.join("new").exists());
        assert!(!r.base.join("files").exists() && !r.disk.join(MARKER).exists());
        std::fs::remove_dir_all(&root).unwrap();
    }
}
