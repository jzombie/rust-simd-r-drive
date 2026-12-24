use std::fmt;
use std::path::PathBuf;

/// Error returned when opening a [`crate::DataStore`].
///
/// `DataStore::open` (and `open_existing`) acquire an exclusive,
/// non-blocking lock on a sidecar lock file (`<storage>.lock`) before
/// opening or mapping the storage file, and hold it for the entire
/// lifetime of the returned `DataStore`. If that lock is already held —
/// by another process, or by another `DataStore` handle in the same
/// process — opening fails immediately with
/// [`DataStoreError::Locked`] instead of blocking or silently allowing
/// a second writer whose in-memory index, `tail_offset`, and mmap view
/// would go stale.
///
/// There is deliberately **no retry/wait loop** here: how long to wait,
/// whether to fall back to another store, or whether to fail the
/// operation is a policy decision for the caller, who is the only one
/// that knows whether contention is expected (e.g. parallel CLI runs
/// may prefer falling back to a process-scoped store).
#[derive(Debug)]
pub enum DataStoreError {
    /// The storage file is already open (locked) elsewhere.
    ///
    /// The contained path is the **storage file** path that could not
    /// be opened; the sidecar lock file actually contended on is
    /// `DataStore::lock_path_for(&path)` (`<storage>.lock`).
    Locked(PathBuf),
    /// Any other I/O failure while opening the store (missing parent
    /// directory, permissions, mmap failure, recovery, ...).
    Io(std::io::Error),
}

impl fmt::Display for DataStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DataStoreError::Locked(path) => write!(
                f,
                "storage file is locked by another handle or process: {} \
                 (lock file: {})",
                path.display(),
                crate::DataStore::lock_path_for(path).display()
            ),
            DataStoreError::Io(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for DataStoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            DataStoreError::Locked(_) => None,
            DataStoreError::Io(err) => Some(err),
        }
    }
}

impl From<std::io::Error> for DataStoreError {
    fn from(err: std::io::Error) -> Self {
        DataStoreError::Io(err)
    }
}

/// Allows `DataStore::open(..)?` (and `open_existing`) to be used in
/// functions returning `std::io::Result`, preserving the `Locked`
/// message and reporting it as [`std::io::ErrorKind::WouldBlock`].
impl From<DataStoreError> for std::io::Error {
    fn from(err: DataStoreError) -> Self {
        match err {
            DataStoreError::Locked(_) => {
                std::io::Error::new(std::io::ErrorKind::WouldBlock, err.to_string())
            }
            DataStoreError::Io(io_err) => io_err,
        }
    }
}

/// Convenience alias for `Result<T, DataStoreError>`.
pub type DataStoreResult<T> = Result<T, DataStoreError>;
