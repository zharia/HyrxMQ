//! Narrow C ABI adapter for the HyrxMQ persistence-library spike.
//!
//! HyrxMQ journal records remain opaque payloads. The durability crate owns
//! physical WAL framing, segment rotation, checksums, and filesystem sync.
//! HyrxMQ owns record interpretation and maps entry_id (1-based) to its
//! existing zero-based journal ordinal (entry_id - 1).

use durability::storage::{Directory, FlushPolicy, FsDirectory};
use durability::walog::{WalMaintenance, WalReader, WalWriter};
use std::cell::RefCell;
use std::ffi::{CStr, CString, OsStr};
use std::os::raw::c_char;
use std::os::unix::ffi::OsStrExt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::ptr;
use std::sync::Arc;

thread_local! {
    static LAST_ERROR: RefCell<CString> = RefCell::new(CString::new("").expect("empty CString"));
}

pub const HYRX_WAL_OK: i32 = 0;
pub const HYRX_WAL_ERROR: i32 = 1;
pub const HYRX_WAL_INVALID_ARGUMENT: i32 = 2;

const OK: i32 = HYRX_WAL_OK;
const ERROR: i32 = HYRX_WAL_ERROR;
const INVALID_ARGUMENT: i32 = HYRX_WAL_INVALID_ARGUMENT;

pub struct HyrxWal {
    directory: Arc<dyn Directory>,
    writer: WalWriter<()>,
}

fn set_error(message: impl AsRef<str>) {
    let sanitized = message.as_ref().replace('\0', "�");
    LAST_ERROR.with(|slot| {
        *slot.borrow_mut() =
            CString::new(sanitized).expect("error text was sanitised to contain no NUL bytes");
    });
}

fn ffi_status(operation: impl FnOnce() -> Result<(), String>) -> i32 {
    match catch_unwind(AssertUnwindSafe(operation)) {
        Ok(Ok(())) => {
            set_error("");
            OK
        }
        Ok(Err(message)) => {
            set_error(message);
            ERROR
        }
        Err(_) => {
            set_error("panic contained at HyrxMQ persistence FFI boundary");
            ERROR
        }
    }
}

unsafe fn required_path<'a>(path: *const c_char) -> Result<&'a CStr, String> {
    if path.is_null() {
        return Err("path pointer is null".into());
    }
    Ok(CStr::from_ptr(path))
}

/// Return the most recent error for the calling thread.
///
/// The returned pointer remains valid until the next FFI call on this thread.
#[no_mangle]
pub extern "C" fn hyrx_wal_last_error() -> *const c_char {
    LAST_ERROR.with(|slot| slot.borrow().as_ptr())
}

/// Open or resume a WAL rooted at directory.
///
/// segment_limit_bytes == 0 selects the library default. The WAL uses manual
/// flushing with an unbuffered writer so append and stable-storage sync remain
/// separate, explicit operations. out_handle must be a valid writable slot.
#[no_mangle]
pub unsafe extern "C" fn hyrx_wal_open(
    directory: *const c_char,
    segment_limit_bytes: u64,
    out_handle: *mut *mut HyrxWal,
) -> i32 {
    if out_handle.is_null() {
        set_error("out_handle pointer is null");
        return INVALID_ARGUMENT;
    }
    *out_handle = ptr::null_mut();

    ffi_status(|| {
        let c_path = required_path(directory)?;
        let path = PathBuf::from(OsStr::from_bytes(c_path.to_bytes()));
        let directory = FsDirectory::arc(path).map_err(|error| error.to_string())?;
        let mut writer =
            WalWriter::<()>::open_with_options(directory.clone(), FlushPolicy::Manual, 0)
                .map_err(|error| error.to_string())?;

        if segment_limit_bytes != 0 {
            writer.set_segment_size_limit_bytes(segment_limit_bytes);
        }

        let handle = Box::new(HyrxWal { directory, writer });
        *out_handle = Box::into_raw(handle);
        Ok(())
    })
}

/// Append one complete HyrxMQ journal frame as an opaque WAL payload.
///
/// The returned ordinal is zero-based and preserves HyrxMQ's existing
/// message/tombstone identity convention. The append is not stable until
/// hyrx_wal_sync succeeds.
#[no_mangle]
pub unsafe extern "C" fn hyrx_wal_append(
    handle: *mut HyrxWal,
    bytes: *const u8,
    length: usize,
    out_ordinal: *mut u64,
) -> i32 {
    if handle.is_null() || out_ordinal.is_null() || (bytes.is_null() && length != 0) {
        set_error("invalid append argument");
        return INVALID_ARGUMENT;
    }

    ffi_status(|| {
        let payload: &[u8] = if length == 0 {
            &[]
        } else {
            std::slice::from_raw_parts(bytes, length)
        };
        let handle = &mut *handle;
        let entry_id = handle
            .writer
            .append_bytes(payload)
            .map_err(|error| error.to_string())?;
        let ordinal = entry_id
            .checked_sub(1)
            .ok_or_else(|| "durability returned reserved entry id zero".to_string())?;
        *out_ordinal = ordinal;
        Ok(())
    })
}

/// Flush buffered data and sync the active WAL file and its parent directory.
///
/// A failure poisons the underlying writer. The caller must close it and
/// surface the failure through HyrxMQ's existing storage-error path.
#[no_mangle]
pub unsafe extern "C" fn hyrx_wal_sync(handle: *mut HyrxWal) -> i32 {
    if handle.is_null() {
        set_error("handle pointer is null");
        return INVALID_ARGUMENT;
    }
    ffi_status(|| {
        (&mut *handle)
            .writer
            .flush_and_sync()
            .map_err(|error| error.to_string())
    })
}


#[cfg(feature = "test-hooks")]
fn reclaim_test_pause(operation: &str, count: usize, when: &str) {
    use std::io::Write;
    let matches = std::env::var("HYRX_RECLAIM_CRASH_OP").ok().as_deref() == Some(operation)
        && std::env::var("HYRX_RECLAIM_CRASH_AT")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            == Some(count)
        && std::env::var("HYRX_RECLAIM_CRASH_WHEN").ok().as_deref() == Some(when);
    if !matches {
        return;
    }
    if let Ok(marker) = std::env::var("HYRX_RECLAIM_CRASH_MARKER") {
        if let Ok(mut file) = std::fs::File::create(marker) {
            let _ = writeln!(file, "{operation}");
            let _ = file.sync_all();
        }
    }
    unsafe extern "C" {
        fn raise(signal: i32) -> i32;
    }
    // Linux SIGSTOP: the shell harness kills this child while it is stopped.
    unsafe {
        let _ = raise(19);
    }
}

#[cfg(not(feature = "test-hooks"))]
fn reclaim_test_pause(_operation: &str, _count: usize, _when: &str) {}

/// Reclaim only complete WAL segments covered by a committed HyrxMQ checkpoint.
///
/// checkpoint_next_ordinal is the first HyrxMQ journal ordinal not represented
/// by the checkpoint. Since WAL entry IDs are ordinal + 1, entries with IDs
/// <= checkpoint_next_ordinal are covered. The newest segment is always kept
/// as the active writer segment.
///
/// Unlike durability::WalMaintenance::truncate_prefix, this adapter uses
/// Directory::delete_durable for every removed segment, syncing the parent
/// directory after each unlink. Deletions proceed oldest-first, so a crash
/// leaves a contiguous surviving suffix. The checkpoint must already have
/// been durably committed by the HyrxMQ caller.
#[no_mangle]
pub unsafe extern "C" fn hyrx_wal_reclaim_prefix(
    handle: *mut HyrxWal,
    checkpoint_next_ordinal: u64,
    out_deleted_segments: *mut usize,
) -> i32 {
    if handle.is_null() || out_deleted_segments.is_null() {
        set_error("invalid reclaim argument");
        return INVALID_ARGUMENT;
    }
    *out_deleted_segments = 0;

    ffi_status(|| {
        let handle = &mut *handle;
        let wal_next_ordinal = handle
            .writer
            .next_entry_id()
            .checked_sub(1)
            .ok_or_else(|| "WAL next entry ID is invalid".to_string())?;
        if checkpoint_next_ordinal > wal_next_ordinal {
            return Err(format!(
                "checkpoint next ordinal {checkpoint_next_ordinal} exceeds WAL next ordinal {wal_next_ordinal}"
            ));
        }

        // Establish a stable scan boundary before inspecting segment ranges.
        handle
            .writer
            .flush_and_sync()
            .map_err(|error| error.to_string())?;

        let maintenance = WalMaintenance::new(handle.directory.clone());
        let mut ranges = maintenance
            .segment_ranges_strict()
            .map_err(|error| error.to_string())?;
        ranges.pop(); // never remove the newest/active segment

        for segment in ranges {
            let Some(last_entry_id) = segment.end_entry_id else {
                continue;
            };
            if last_entry_id > checkpoint_next_ordinal {
                break;
            }
            let deletion_number = *out_deleted_segments + 1;
            reclaim_test_pause("unlink", deletion_number, "before");
            handle
                .directory
                .delete(&segment.path)
                .map_err(|error| error.to_string())?;
            reclaim_test_pause("unlink", deletion_number, "after");
            reclaim_test_pause("dirsync", deletion_number, "before");
            handle
                .directory
                .durable_sync_parent_dir(&segment.path)
                .map_err(|error| error.to_string())?;
            reclaim_test_pause("dirsync", deletion_number, "after");
            *out_deleted_segments += 1;
        }
        Ok(())
    })
}

/// Replay all valid WAL payloads at or after a global HyrxMQ ordinal.
fn replay_payloads_from(
    directory: Arc<dyn Directory>,
    minimum_ordinal: u64,
) -> Result<(Vec<u8>, u64), String> {
    let mut bytes = Vec::new();
    let mut first_ordinal = minimum_ordinal;
    let mut saw_record = false;

    WalReader::<()>::new(directory)
        .replay_bytes_each_best_effort(|record| {
            let ordinal = record.entry_id.checked_sub(1).ok_or_else(|| {
                durability::PersistenceError::InvalidState(
                    "WAL returned reserved entry ID zero".into(),
                )
            })?;
            // Do not deliver checkpoint-covered payloads, but deliberately
            // traverse and checksum every physical record before filtering.
            if ordinal >= minimum_ordinal {
                if !saw_record {
                    first_ordinal = ordinal;
                    saw_record = true;
                }
                bytes.extend_from_slice(&record.payload);
            }
            Ok(())
        })
        .map_err(|error| error.to_string())?;

    Ok((bytes, first_ordinal))
}

/// Shared C ABI replay implementation. The caller owns the returned buffer.
unsafe fn replay_ffi(
    handle: *const HyrxWal,
    minimum_ordinal: u64,
    out_bytes: *mut *mut u8,
    out_length: *mut usize,
    out_first_ordinal: *mut u64,
) -> i32 {
    if handle.is_null()
        || out_bytes.is_null()
        || out_length.is_null()
        || out_first_ordinal.is_null()
    {
        set_error("invalid replay argument");
        return INVALID_ARGUMENT;
    }
    *out_bytes = ptr::null_mut();
    *out_length = 0;
    *out_first_ordinal = minimum_ordinal;

    ffi_status(|| {
        let handle = &*handle;
        let (bytes, first_ordinal) =
            replay_payloads_from(handle.directory.clone(), minimum_ordinal)?;
        *out_first_ordinal = first_ordinal;

        let mut boxed = bytes.into_boxed_slice();
        *out_length = boxed.len();
        *out_bytes = boxed.as_mut_ptr();
        std::mem::forget(boxed);
        Ok(())
    })
}

/// Replay the valid WAL prefix and concatenate opaque payloads in entry order.
///
/// This reconstructs the exact concatenation of HyrxMQ's original journal
/// frames. out_first_ordinal is the first replayed HyrxMQ ordinal and should
/// be passed to parse_journal(start_seq). If the WAL is empty, the first
/// ordinal is zero. A torn final library frame is excluded by best-effort-tail
/// replay; corruption is returned as an error. The caller owns the returned
/// buffer and must release it with hyrx_wal_free_buffer.
#[no_mangle]
pub unsafe extern "C" fn hyrx_wal_replay(
    handle: *const HyrxWal,
    out_bytes: *mut *mut u8,
    out_length: *mut usize,
    out_first_ordinal: *mut u64,
) -> i32 {
    replay_ffi(handle, 0, out_bytes, out_length, out_first_ordinal)
}

/// Replay only HyrxMQ payloads whose global ordinal is at least minimum_ordinal.
///
/// All earlier physical WAL records are still traversed and checksum-validated;
/// their payloads are merely omitted from the returned buffer. This supports
/// checkpoint recovery when the newest retained segment still contains
/// checkpoint-covered entries. If no payload survives the filter,
/// out_first_ordinal is minimum_ordinal so the caller can continue at the
/// checkpoint's next ordinal. The caller owns the returned buffer and must
/// release it with hyrx_wal_free_buffer.
#[no_mangle]
pub unsafe extern "C" fn hyrx_wal_replay_from(
    handle: *const HyrxWal,
    minimum_ordinal: u64,
    out_bytes: *mut *mut u8,
    out_length: *mut usize,
    out_first_ordinal: *mut u64,
) -> i32 {
    replay_ffi(
        handle,
        minimum_ordinal,
        out_bytes,
        out_length,
        out_first_ordinal,
    )
}

/// Release a buffer returned by hyrx_wal_replay.
#[no_mangle]
pub unsafe extern "C" fn hyrx_wal_free_buffer(bytes: *mut u8, length: usize) {
    if !bytes.is_null() {
        let slice = std::ptr::slice_from_raw_parts_mut(bytes, length);
        drop(Box::from_raw(slice));
    }
}

/// Close a WAL handle. A null handle is ignored.
#[no_mangle]
pub unsafe extern "C" fn hyrx_wal_close(handle: *mut HyrxWal) {
    if !handle.is_null() {
        drop(Box::from_raw(handle));
    }
}
