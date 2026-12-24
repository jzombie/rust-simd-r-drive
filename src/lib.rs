// TODO: Integrate examples in main README

//! # SIMD R Drive Storage Engine
//!
//! This crate provides an append-only, pinned storage engine optimized for
//! high-performance applications. It is designed to offer:
//! - **Zero-copy reads** using memory-mapped files.
//! - **Append-only writes** ensuring immutability and data integrity.
//! - **Efficient key lookups** via a custom hash index.
//! - **Concurrent access** with atomic offsets and thread-safe locking.
//! - **Multi-process safety** via an exclusive sidecar file lock held
//!   for the lifetime of each `DataStore` (see
//!   [Multi-Process Safety](#multi-process-safety-file-locking)).
//!
//! ## Features
//! - **Append-Only Model**: Data can only be appended, never modified or deleted in place.
//! - **Memory-Mapped Storage**: Efficient read performance with `memmap2`.
//! - **SIMD Optimization**: Uses vectorized operations for fast memory copying.
//! - **Fast Lookups**: Hash-based key index for quick retrieval.
//! - **Crash Recovery**: Ensures that only valid data is loaded on restart.
//!
//! ## Example Usage
//! ```rust
//! use simd_r_drive::{DataStore, traits::{DataStoreReader, DataStoreWriter}};
//! use std::path::PathBuf;
//! use tempfile::tempdir;
//!
//! let temp_dir = tempdir().expect("Failed to create temp dir");
//! let temp_path = temp_dir.path().join("test_storage.bin");
//!
//! // Open or create a new storage file
//! let mut storage = DataStore::open(&PathBuf::from(temp_path)).unwrap();
//!
//! // Append some key-value entries
//! storage.write(b"key1", b"value1").unwrap();
//! storage.write(b"key2", b"value2").unwrap();
//! storage.write(b"key3", b"value3").unwrap();
//! storage.write(b"key4", b"value4").unwrap();
//! storage.write(b"key5", b"value5").unwrap();
//!
//! // Retrieve some entries
//! let entry_handle = storage.read(b"key1").unwrap().unwrap();
//! assert_eq!(entry_handle.as_slice(), b"value1");
//!
//! let entry_handle = storage.read(b"key2").unwrap().unwrap();
//! assert_eq!(entry_handle.as_slice(), b"value2");
//!
//! let entry_handle = storage.read(b"key3").unwrap().unwrap();
//! assert_eq!(entry_handle.as_slice(), b"value3");
//!
//! let entry_handle = storage.read(b"key4").unwrap().unwrap();
//! assert_eq!(entry_handle.as_slice(), b"value4");
//!
//! let entry_handle = storage.read(b"key5").unwrap().unwrap();
//! assert_eq!(entry_handle.as_slice(), b"value5");
//!
//! // Overwrite an entry
//! storage.write(b"key3", b"A new value").unwrap();
//! let entry_handle = storage.read(b"key3").unwrap().unwrap();
//! assert_eq!(entry_handle.as_slice(), b"A new value");
//!
//! // Delete an entry
//! storage.delete(b"key3").unwrap();
//! let entry_handle = storage.read(b"key3").unwrap();
//! assert!(entry_handle.is_none());
//! ```
//!
//! ## Streaming Example
//! ```rust
//! use simd_r_drive::{DataStore, EntryStream, traits::{DataStoreReader, DataStoreWriter}};
//! use std::fs::File;
//! use std::io::{Cursor, Read, Write};
//! use std::path::PathBuf;
//! use tempfile::tempdir;
//!
//! let temp_dir = tempdir().expect("Failed to create temp dir");
//! let temp_path = temp_dir.path().join("test_storage_stream.bin");
//!
//! // Open or create a new storage file
//! let mut storage = DataStore::open(&PathBuf::from(temp_path)).unwrap();
//!
//! // Example streaming data
//! let stream_data = b"Streaming payload with large data";
//! let mut cursor = Cursor::new(stream_data);
//!
//! // Write streaming data
//! storage.write_stream(b"stream_key", &mut cursor).unwrap();
//!
//! // Read and validate streaming data using `EntryStream`
//! let entry_handle = storage.read(b"stream_key").unwrap().unwrap(); // Get EntryHandle
//! let mut retrieved_stream = EntryStream::from(entry_handle); // Convert to EntryStream
//! let mut buffer = Vec::new();
//!
//! retrieved_stream.read_to_end(&mut buffer).unwrap(); // Read stream in chunks
//! assert_eq!(buffer, stream_data);
//!
//! // Create a temporary file for testing
//! let temp_path = temp_dir.path().join("test_large_file.bin");
//! let mut temp_file = File::create(&temp_path).expect("Failed to create temp file");
//! temp_file.write_all(b"Temporary file content").unwrap();
//! temp_file.sync_all().unwrap(); // Ensure file is written
//!
//! // Open the file for streaming
//! let mut file = File::open(&temp_path).expect("File not found");
//! storage.write_stream(b"file_stream_key", &mut file).unwrap();
//!
//! // Read back the streamed file using `EntryStream`
//! let file_entry = storage.read(b"file_stream_key").unwrap().unwrap(); // Get EntryHandle
//! let mut file_stream = EntryStream::from(file_entry); // Convert to EntryStream
//! let mut file_buffer = Vec::new();
//!
//! file_stream.read_to_end(&mut file_buffer).unwrap();
//!
//! assert_eq!(file_buffer, b"Temporary file content");
//!
//! // Cleanup test files (store dropped first, releasing its lock;
//! // the storage file and its sidecar `<storage>.lock` are removed
//! // together, never orphaning one from the other)
//! drop(file_stream);
//! let storage_path = storage.get_path();
//! let lock_path = storage.lock_path();
//! drop(storage);
//! std::fs::remove_file(&temp_path).unwrap();
//! std::fs::remove_file(&storage_path).unwrap();
//! std::fs::remove_file(lock_path).unwrap();
//! ```
//!
//! ## Multi-Process Safety (File Locking)
//!
//! A `DataStore` holds an active `Mmap`, an in-memory key index, and a
//! `tail_offset` for its whole lifetime. If another process appended
//! to the same file, those would silently go stale (corruption/UB on
//! the next read or remap) — per-operation locking cannot prevent
//! that, so the lock wraps the whole handle lifetime instead:
//!
//! - [`DataStore::open`] acquires an exclusive, **non-blocking**
//!   OS-level advisory lock on a sidecar file, `<storage>.lock`
//!   (e.g. `cache_storage.bin.lock`), **before** opening/mapping the
//!   storage file, and holds it until the `DataStore` **and** every
//!   `EntryHandle`/`EntryIterator` derived from it are dropped (the
//!   lock covers the mapping lifetime). The sidecar (never the data
//!   file itself) avoids conflicts with the mapped file on Windows,
//!   and symlinked paths resolve to the same lock file.
//! - A second open of the same file fails immediately with
//!   [`DataStoreError::Locked`] — even from the same process, and
//!   even for read-only intent (every handle is a potential writer).
//!   Once the first handle is dropped, opening succeeds again. There
//!   is no retry/wait loop in this crate: what to do on contention
//!   (retry later, fall back to a process-scoped store, fail) is up
//!   to the caller.
//! - The `<storage>.lock` file is left behind (empty) and must never
//!   be deleted while a store holds it open; remove it together with
//!   the storage file when no process has the store open.
//! - Locking is advisory: it excludes other cooperative `DataStore`
//!   openers, not unrelated tools that modify the file directly.
//!
//! ```rust
//! use simd_r_drive::{DataStore, DataStoreError};
//! use std::path::PathBuf;
//! use tempfile::tempdir;
//!
//! let temp_dir = tempdir().expect("Failed to create temp dir");
//! let path: PathBuf = temp_dir.path().join("locked_storage.bin");
//!
//! let storage = DataStore::open(&path).unwrap();
//!
//! // Second open while the first handle is alive: fails fast.
//! match DataStore::open(&path) {
//!     Err(DataStoreError::Locked(locked_path)) => {
//!         assert_eq!(locked_path, path);
//!     }
//!     Err(other) => panic!("expected Locked, got: {other}"),
//!     Ok(_) => panic!("second open should have been Locked"),
//! }
//!
//! // After dropping the first handle, opening succeeds again.
//! drop(storage);
//! let _reopened = DataStore::open(&path).unwrap();
//! ```
//!
//! ## Performance Considerations
//! - **Use memory-mapped reads** for best performance.
//! - **Batch reads and writes** to reduce file I/O overhead.
//! - **Avoid unnecessary locks** to maximize concurrency.
//!
//! ## Safety Notes
//! - Memory-mapped files should not be resized **externally** while in use.
//!   Appending entries through this crate's API is always safe: internally,
//!   the engine re-maps the storage file after each write and retires stale
//!   mappings once in-flight readers have finished with them. This warning
//!   instead applies to resizing the underlying storage file out-of-band
//!   (e.g., truncating it via `File::set_len` or external tools) while the
//!   store is open — doing so can invalidate active mappings and cause
//!   undefined behavior (typically a `SIGBUS` fault).
//! - Ensure proper file synchronization after writes.
//!
//! ## License
//! This project is licensed under the Apache-2.0 License.

pub mod storage_engine;

pub use storage_engine::digest::*;
pub use storage_engine::*;

pub mod utils;

pub use storage_engine::NULL_BYTE;
