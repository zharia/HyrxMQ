//! Injected parent-directory fsync failure during WAL prefix reclamation.
use hyrxmq_persistence::{
    hyrx_wal_append, hyrx_wal_close, hyrx_wal_last_error, hyrx_wal_open,
    hyrx_wal_reclaim_prefix, hyrx_wal_sync, HyrxWal, HYRX_WAL_OK,
};
use std::ffi::{CStr, CString};
use std::fs;
use std::ptr;

fn open(path: &str) -> *mut HyrxWal {
    let path = CString::new(path).unwrap();
    let mut handle: *mut HyrxWal = ptr::null_mut();
    let status = unsafe { hyrx_wal_open(path.as_ptr(), 64, &mut handle) };
    assert_eq!(status, HYRX_WAL_OK, "WAL open failed");
    handle
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    assert_eq!(args.len(), 2, "usage: directory_sync_failure <wal-dir>");
    let path = &args[1];

    // Create enough small records to span multiple physical segments.
    let handle = open(path);
    for index in 0u8..12 {
        let payload = [b'd', index, 0xa5, 0x5a];
        let mut ordinal = u64::MAX;
        let status = unsafe {
            hyrx_wal_append(handle, payload.as_ptr(), payload.len(), &mut ordinal)
        };
        assert_eq!(status, HYRX_WAL_OK);
        assert_eq!(ordinal, u64::from(index));
    }
    assert_eq!(unsafe { hyrx_wal_sync(handle) }, HYRX_WAL_OK);
    unsafe { hyrx_wal_close(handle) };

    // Activate the interposer only after WAL creation and initial sync. The
    // first directory fsync during prefix reclamation is the intended fault.
    let trigger = std::env::var("HYRX_DIRSYNC_TRIGGER").expect("trigger path");
    fs::write(&trigger, b"inject").expect("create directory-fsync trigger");

    let wal_path = format!("{path}/wal");
    let before = fs::read_dir(&wal_path)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "log"))
        .count();
    assert!(before >= 3, "expected at least three WAL segments, found {before}");

    // The harness creates the interposer's trigger only after setup. The
    // first fsync of the parent WAL directory during reclamation must fail.
    let handle = open(path);
    let mut deleted = 0usize;
    let status = unsafe { hyrx_wal_reclaim_prefix(handle, 11, &mut deleted) };
    assert_ne!(status, HYRX_WAL_OK, "directory fsync EIO was not surfaced");
    let error = unsafe {
        let pointer = hyrx_wal_last_error();
        if pointer.is_null() {
            "no FFI error detail".to_string()
        } else {
            CStr::from_ptr(pointer).to_string_lossy().into_owned()
        }
    };
    assert!(
        error.to_ascii_lowercase().contains("input/output")
            || error.to_ascii_lowercase().contains("i/o")
            || error.to_ascii_lowercase().contains("os error 5"),
        "unexpected reclamation failure: {error}"
    );
    unsafe { hyrx_wal_close(handle) };

    let fired = std::env::var("HYRX_DIRSYNC_FIRED").expect("fired marker path");
    assert!(fs::metadata(fired).is_ok(), "directory fsync injector did not fire");
    println!("WAL_DIRECTORY_SYNC_EIO=PASS status={status} before_segments={before} error={error}");
}
