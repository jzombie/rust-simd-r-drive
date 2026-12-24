//! Tests for single-writer file locking (issue #78).
//!
//! `DataStore::open` takes an exclusive, non-blocking lock on a
//! sidecar `<storage>.lock` file and holds it for the store's
//! lifetime — and, via keepalives on handles/iterators handed out,
//! until those are dropped too. A second open of the same file —
//! from the same process or another process — fails fast with
//! `DataStoreError::Locked`; opening succeeds again once the first
//! handle (and its derived handles) is dropped.
//!
//! All tests here are `#[serial]`: the cross-process test spawns a
//! child via `Command::spawn` (fork), and a forked child briefly
//! inherits the lock file descriptors of any concurrently running
//! test in this binary (flock locks are associated with the open
//! file description, shared across fork until exec closes the
//! close-on-exec fds). A reopen racing that window would spuriously
//! observe `Locked`. Serial execution removes the race.

use serial_test::serial;
use simd_r_drive::{
    DataStore, DataStoreError,
    traits::{DataStoreReader, DataStoreWriter},
};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tempfile::tempdir;

fn expect_locked(path: &Path) {
    match DataStore::open(path) {
        Ok(_store) => panic!(
            "second open of {} should have failed with Locked",
            path.display()
        ),
        Err(DataStoreError::Locked(locked_path)) => {
            assert_eq!(
                locked_path,
                path.to_path_buf(),
                "Locked should carry the storage file path"
            );
        }
        Err(other) => panic!("expected DataStoreError::Locked, got: {other}"),
    }
}

#[test]
#[serial]
fn second_open_same_process_is_locked_and_first_handle_unaffected() {
    let dir = tempdir().expect("Failed to create temp dir");
    let path = dir.path().join("locked_storage.bin");

    let storage = DataStore::open(&path).expect("Failed to open storage");
    storage.write(b"key1", b"value1").expect("Write failed");

    // Sidecar lock file exists next to (not on) the storage file.
    // (Its directory may be the canonicalized temp dir, e.g.
    // `/private/var/...` instead of `/var/...` on macOS.)
    let lock_path = DataStore::lock_path_for(&path);
    assert_eq!(
        lock_path
            .file_name()
            .expect("lock path should have a file name"),
        "locked_storage.bin.lock"
    );
    assert_eq!(storage.lock_path(), lock_path);
    assert!(lock_path.exists(), "lock file should exist while open");

    // Second open in the same process conflicts under flock.
    expect_locked(&path);

    // open_existing is locked too.
    match DataStore::open_existing(&path) {
        Ok(_store) => panic!("open_existing should have failed with Locked"),
        Err(DataStoreError::Locked(_)) => {}
        Err(other) => panic!("expected Locked from open_existing, got: {other}"),
    }

    // The failed opens did not disturb the first handle.
    storage.write(b"key2", b"value2").expect("Write failed");
    assert_eq!(
        storage.read(b"key1").unwrap().unwrap().as_slice(),
        b"value1"
    );
    assert_eq!(
        storage.read(b"key2").unwrap().unwrap().as_slice(),
        b"value2"
    );
}

#[test]
#[serial]
fn open_succeeds_again_after_first_handle_dropped() {
    let dir = tempdir().expect("Failed to create temp dir");
    let path = dir.path().join("reopen_storage.bin");

    {
        let storage = DataStore::open(&path).expect("Failed to open storage");
        storage.write(b"key1", b"value1").expect("Write failed");
    } // Dropping the DataStore releases the lock.

    let lock_path = DataStore::lock_path_for(&path);
    assert!(
        lock_path.exists(),
        "lock file is left behind after drop (never unlinked while held)"
    );

    let storage = DataStore::open(&path).expect("Reopen after drop should succeed");
    assert_eq!(
        storage.read(b"key1").unwrap().unwrap().as_slice(),
        b"value1",
        "Data written before drop should survive reopen"
    );
}

#[test]
#[serial]
fn different_files_can_be_opened_simultaneously() {
    let dir = tempdir().expect("Failed to create temp dir");
    let path_a = dir.path().join("storage_a.bin");
    let path_b = dir.path().join("storage_b.bin");

    let storage_a = DataStore::open(&path_a).expect("Failed to open storage A");
    let storage_b = DataStore::open(&path_b).expect("Failed to open storage B");

    storage_a.write(b"key", b"a").expect("Write to A failed");
    storage_b.write(b"key", b"b").expect("Write to B failed");

    assert_eq!(storage_a.read(b"key").unwrap().unwrap().as_slice(), b"a");
    assert_eq!(storage_b.read(b"key").unwrap().unwrap().as_slice(), b"b");
}

#[test]
#[serial]
fn lock_path_for_appends_lock_extension() {
    // Bare relative filenames resolve against the current directory
    // (empty parent is treated as `.`), so `store.bin` and
    // `./store.bin` derive the same lock path.
    assert_eq!(
        DataStore::lock_path_for(Path::new("cache_storage.bin")).file_name(),
        Some(std::ffi::OsStr::new("cache_storage.bin.lock"))
    );
    assert_eq!(
        DataStore::lock_path_for(Path::new("storage")).file_name(),
        Some(std::ffi::OsStr::new("storage.lock"))
    );
    assert_eq!(
        DataStore::lock_path_for(Path::new("store.bin")),
        DataStore::lock_path_for(Path::new("./store.bin")),
        "bare and ./-prefixed relative paths must resolve identically"
    );
}

#[test]
#[serial]
fn locked_error_converts_to_wouldblock_io_error() {
    let err = DataStoreError::Locked(PathBuf::from("some_storage.bin"));
    let io_err: std::io::Error = err.into();
    assert_eq!(io_err.kind(), std::io::ErrorKind::WouldBlock);
    assert!(
        io_err.to_string().contains("some_storage.bin"),
        "io error should preserve the Locked message, got: {io_err}"
    );
    assert!(
        io_err.to_string().contains(".lock"),
        "io error should mention the lock file, got: {io_err}"
    );
}

#[test]
#[serial]
fn lock_held_until_entry_handle_dropped() {
    let dir = tempdir().expect("Failed to create temp dir");
    let path = dir.path().join("handle_lifetime_storage.bin");

    let handle = {
        let storage = DataStore::open(&path).expect("Failed to open storage");
        storage.write(b"key1", b"value1").expect("Write failed");
        storage.read(b"key1").unwrap().expect("Entry should exist")
        // `storage` dropped here, but `handle` (and its mmap view)
        // outlives it — the lock must survive with the handle.
    };

    expect_locked(&path);
    assert_eq!(handle.as_slice(), b"value1");

    drop(handle);

    let storage = DataStore::open(&path).expect("Open after handle drop should succeed");
    assert_eq!(
        storage.read(b"key1").unwrap().unwrap().as_slice(),
        b"value1"
    );
}

#[test]
#[serial]
fn lock_held_until_iterator_dropped() {
    let dir = tempdir().expect("Failed to create temp dir");
    let path = dir.path().join("iterator_lifetime_storage.bin");

    let mut iter = {
        let storage = DataStore::open(&path).expect("Failed to open storage");
        storage.write(b"key1", b"value1").expect("Write failed");
        storage.iter_entries()
        // `storage` dropped here; the iterator must keep the lock.
    };

    expect_locked(&path);
    let first = iter.next().expect("Iterator should yield the entry");
    assert_eq!(first.as_slice(), b"value1");
    drop(first);
    drop(iter);

    let storage = DataStore::open(&path).expect("Open after iterator drop should succeed");
    assert_eq!(
        storage.read(b"key1").unwrap().unwrap().as_slice(),
        b"value1"
    );
}

#[test]
#[serial]
fn lock_held_until_entry_stream_dropped() {
    use simd_r_drive::EntryStream;
    use std::io::Read;

    let dir = tempdir().expect("Failed to create temp dir");
    let path = dir.path().join("stream_lifetime_storage.bin");

    let mut stream = {
        let storage = DataStore::open(&path).expect("Failed to open storage");
        storage.write(b"key1", b"value1").expect("Write failed");
        EntryStream::from(storage.read(b"key1").unwrap().expect("Entry should exist"))
        // `storage` dropped here; the stream (which owns the entry
        // handle) must keep the lock.
    };

    expect_locked(&path);
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).expect("Failed to read stream");
    assert_eq!(buf, b"value1");

    drop(stream);

    let storage = DataStore::open(&path).expect("Open after stream drop should succeed");
    assert_eq!(
        storage.read(b"key1").unwrap().unwrap().as_slice(),
        b"value1"
    );
}

#[cfg(feature = "parallel")]
#[test]
#[serial]
fn lock_held_until_par_iter_handles_dropped() {
    use rayon::prelude::*;

    let dir = tempdir().expect("Failed to create temp dir");
    let path = dir.path().join("par_iter_lifetime_storage.bin");

    let handles = {
        let storage = DataStore::open(&path).expect("Failed to open storage");
        storage.write(b"key1", b"value1").expect("Write failed");
        storage.par_iter_entries().collect::<Vec<_>>()
        // `storage` dropped here; yielded handles must keep the lock.
    };

    expect_locked(&path);
    assert!(
        handles.iter().any(|h| h.as_slice() == b"value1"),
        "par_iter should yield the written entry"
    );

    drop(handles);

    let storage = DataStore::open(&path).expect("Open after handles drop should succeed");
    assert_eq!(
        storage.read(b"key1").unwrap().unwrap().as_slice(),
        b"value1"
    );
}

#[test]
#[serial]
fn open_existing_missing_file_fails_without_creating_store() {
    let dir = tempdir().expect("Failed to create temp dir");
    let path = dir.path().join("missing_storage.bin");

    match DataStore::open_existing(&path) {
        Ok(_store) => panic!("open_existing on a missing file should fail"),
        Err(DataStoreError::Io(err)) => {
            assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
        }
        Err(other) => panic!("expected Io(NotFound), got: {other}"),
    }
    assert!(
        !path.exists(),
        "open_existing must not create the storage file"
    );
    assert!(
        !DataStore::lock_path_for(&path).exists(),
        "open_existing on a missing file must not create an orphaned .lock sidecar"
    );
}

#[test]
#[serial]
fn open_directory_fails_without_creating_lock_file() {
    let dir = tempdir().expect("Failed to create temp dir");
    let dir_path = dir.path().join("a_directory");
    std::fs::create_dir(&dir_path).expect("Failed to create directory");

    match DataStore::open(&dir_path) {
        Ok(_store) => panic!("opening a directory as a store should fail"),
        Err(DataStoreError::Io(err)) => {
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        }
        Err(other) => panic!("expected Io(InvalidInput), got: {other}"),
    }
    assert!(
        !dir.path().join("a_directory.lock").exists(),
        "no sidecar lock file should be created for an invalid path"
    );
}

#[cfg(unix)]
#[test]
#[serial]
fn symlink_alias_maps_to_same_lock_as_target() {
    let dir = tempdir().expect("Failed to create temp dir");
    let target = dir.path().join("real_storage.bin");
    let alias = dir.path().join("alias_storage.bin");

    {
        let storage = DataStore::open(&target).expect("Failed to open storage");
        storage.write(b"key1", b"value1").expect("Write failed");
    }
    std::os::unix::fs::symlink(&target, &alias).expect("Failed to create symlink");

    assert_eq!(
        DataStore::lock_path_for(&alias),
        DataStore::lock_path_for(&target),
        "symlink alias must derive the same lock file as its target"
    );

    let storage = DataStore::open(&target).expect("Failed to open storage via target");
    expect_locked(&alias);

    drop(storage);
    let via_alias = DataStore::open(&alias).expect("Open via alias after drop should succeed");
    assert_eq!(
        via_alias.read(b"key1").unwrap().unwrap().as_slice(),
        b"value1"
    );
    assert!(
        !dir.path().join("alias_storage.bin.lock").exists(),
        "no separate lock file should be created for the alias name"
    );
}

#[cfg(unix)]
#[test]
#[serial]
fn dangling_symlink_is_rejected_without_creating_lock_files() {
    let dir = tempdir().expect("Failed to create temp dir");
    let target = dir.path().join("missing_target.bin");
    let link = dir.path().join("dangling.bin");
    std::os::unix::fs::symlink(&target, &link).expect("Failed to create dangling symlink");

    match DataStore::open(&link) {
        Ok(_store) => panic!("opening a dangling symlink should fail"),
        Err(DataStoreError::Io(err)) => {
            assert_eq!(
                err.kind(),
                std::io::ErrorKind::InvalidInput,
                "dangling symlink should be reported as InvalidInput, got: {err:?}"
            );
        }
        Err(other) => panic!("expected Io(InvalidInput), got: {other}"),
    }

    // open_existing fails at its pre-lock existence check (the link
    // target does not exist), also before any sidecar is created.
    match DataStore::open_existing(&link) {
        Ok(_store) => panic!("open_existing on a dangling symlink should fail"),
        Err(DataStoreError::Io(err)) => {
            assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
        }
        Err(other) => panic!("expected Io(NotFound) from open_existing, got: {other}"),
    }

    assert!(
        !dir.path().join("dangling.bin.lock").exists(),
        "no lock file should be created for the symlink name"
    );
    assert!(
        !dir.path().join("missing_target.bin.lock").exists(),
        "no lock file should be created for the missing target"
    );
    assert!(
        !target.exists(),
        "the missing symlink target must not be created"
    );
}

// ---------------------------------------------------------------------------
// Multi-process test: a helper test (this same test binary, re-invoked
// by the parent test below) that opens a store and holds it in a
// separate process until told (gracefully) to release it.
// ---------------------------------------------------------------------------

const HOLDER_PATH_ENV: &str = "SIMD_R_DRIVE_LOCK_TEST_HOLDER_PATH";
const HOLDER_READY_ENV: &str = "SIMD_R_DRIVE_LOCK_TEST_READY_PATH";
const HOLDER_RELEASE_ENV: &str = "SIMD_R_DRIVE_LOCK_TEST_RELEASE_PATH";

/// Child-process entrypoint. When run normally (no env vars set) this
/// is a no-op; the parent test sets the env vars, re-invokes this test
/// binary filtered to this test, and this process then opens the
/// store, signals readiness, and holds the lock until the parent
/// signals release (dropping the store and exiting gracefully) or a
/// bounded self-limit expires.
#[test]
#[serial]
fn lock_holder_child_process_holds_lock() {
    let (Ok(store_path), Ok(ready_path), Ok(release_path)) = (
        std::env::var(HOLDER_PATH_ENV),
        std::env::var(HOLDER_READY_ENV),
        std::env::var(HOLDER_RELEASE_ENV),
    ) else {
        return; // Not spawned as a holder — nothing to do.
    };

    let storage = DataStore::open(Path::new(&store_path)).expect("holder failed to open storage");
    storage
        .write(b"holder_key", b"holder_value")
        .expect("holder write failed");

    // Signal that the lock is now held by this process.
    std::fs::write(&ready_path, b"ready").expect("holder failed to signal readiness");

    // Hold the lock until the parent signals release, then drop the
    // store gracefully and exit. Bounded so a leaked holder cannot
    // live forever.
    let deadline = Instant::now() + Duration::from_secs(120);
    while !Path::new(&release_path).exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
    }
    drop(storage);
}

#[test]
#[serial]
fn second_process_open_is_locked_then_succeeds_after_holder_exits() {
    let dir = tempdir().expect("Failed to create temp dir");
    let path = dir.path().join("cross_process_storage.bin");
    let ready_path: PathBuf = dir.path().join("holder_ready.txt");
    let release_path: PathBuf = dir.path().join("holder_release.txt");

    let exe = std::env::current_exe().expect("Failed to locate test binary");
    let mut child = std::process::Command::new(exe)
        .arg("lock_holder_child_process_holds_lock")
        .arg("--exact")
        .arg("--nocapture")
        .arg("--test-threads=1")
        .env(HOLDER_PATH_ENV, &path)
        .env(HOLDER_READY_ENV, &ready_path)
        .env(HOLDER_RELEASE_ENV, &release_path)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("Failed to spawn holder process");

    // Wait (bounded) for the holder to acquire the lock and signal.
    let deadline = Instant::now() + Duration::from_secs(15);
    while !ready_path.exists() {
        if let Some(status) = child.try_wait().expect("try_wait failed") {
            panic!("holder process exited early with status {status}");
        }
        assert!(
            Instant::now() < deadline,
            "holder process did not signal readiness within 15s"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    // While the other process holds the store, opening here fails fast.
    let locked_result = DataStore::open(&path).err();

    // Ask the holder to release gracefully (drop its store and exit),
    // waiting boundedly and falling back to kill so a failed
    // assertion cannot leak a lock-holding process.
    std::fs::write(&release_path, b"release").expect("Failed to signal holder release");
    let graceful_deadline = Instant::now() + Duration::from_secs(10);
    let holder_status = loop {
        match child.try_wait().expect("try_wait failed") {
            Some(status) => break Some(status),
            None if Instant::now() >= graceful_deadline => {
                child.kill().expect("Failed to kill holder process");
                break child.wait().ok();
            }
            None => std::thread::sleep(Duration::from_millis(25)),
        }
    };
    assert!(
        holder_status.is_some_and(|status| status.success()),
        "holder should exit gracefully after release signal, got: {holder_status:?}"
    );

    match locked_result {
        Some(DataStoreError::Locked(locked_path)) => {
            assert_eq!(locked_path, path);
        }
        Some(other) => panic!("expected Locked from cross-process open, got: {other}"),
        None => panic!("cross-process open should have failed with Locked while holder ran"),
    }

    // After the holder exits, opening succeeds and sees its writes.
    let storage = DataStore::open(&path).expect("Open after holder exit should succeed");
    assert_eq!(
        storage.read(b"holder_key").unwrap().unwrap().as_slice(),
        b"holder_value"
    );
}
