//! Small subprocess fixture for process-kill tests of checkpoint WAL reclamation.
use hyrxmq_persistence::{
    hyrx_wal_append, hyrx_wal_close, hyrx_wal_open, hyrx_wal_reclaim_prefix, hyrx_wal_replay_from,
    hyrx_wal_sync, HyrxWal, HYRX_WAL_OK,
};
use std::ffi::CString;
use std::ptr;

fn open(path: &str) -> *mut HyrxWal {
    let path = CString::new(path).unwrap();
    let mut handle: *mut HyrxWal = ptr::null_mut();
    let status = unsafe { hyrx_wal_open(path.as_ptr(), 64, &mut handle) };
    assert_eq!(status, HYRX_WAL_OK, "WAL open failed");
    assert!(!handle.is_null());
    handle
}

fn seed(path: &str) {
    let handle = open(path);
    for i in 0u8..8 {
        let payload = [b'f', b'0' + i];
        let mut ordinal = u64::MAX;
        let status =
            unsafe { hyrx_wal_append(handle, payload.as_ptr(), payload.len(), &mut ordinal) };
        assert_eq!(status, HYRX_WAL_OK, "WAL seed append failed");
        assert_eq!(ordinal, u64::from(i));
    }
    assert_eq!(unsafe { hyrx_wal_sync(handle) }, HYRX_WAL_OK);
    unsafe { hyrx_wal_close(handle) };
}

fn reclaim(path: &str) {
    let handle = open(path);
    let mut deleted = 0usize;
    let status = unsafe { hyrx_wal_reclaim_prefix(handle, 4, &mut deleted) };
    assert_eq!(status, HYRX_WAL_OK, "WAL prefix reclaim failed");
    assert_eq!(
        deleted, 2,
        "expected exactly two covered segments to be removed"
    );
    unsafe { hyrx_wal_close(handle) };
}

fn verify(path: &str) {
    let handle = open(path);
    let mut bytes = ptr::null_mut();
    let mut length = 0usize;
    let mut first_ordinal = u64::MAX;
    let status =
        unsafe { hyrx_wal_replay_from(handle, 4, &mut bytes, &mut length, &mut first_ordinal) };
    assert_eq!(status, HYRX_WAL_OK, "WAL suffix replay failed");
    assert_eq!(first_ordinal, 4);
    let actual = unsafe { std::slice::from_raw_parts(bytes, length) };
    assert_eq!(actual, b"f4f5f6f7");
    unsafe {
        hyrxmq_persistence::hyrx_wal_free_buffer(bytes, length);
        hyrx_wal_close(handle);
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    assert!(
        args.len() == 3,
        "usage: checkpoint_reclaim_crash <seed|reclaim|verify> <wal-dir>"
    );
    match args[1].as_str() {
        "seed" => seed(&args[2]),
        "reclaim" => reclaim(&args[2]),
        "verify" => verify(&args[2]),
        other => panic!("unknown fixture mode: {other}"),
    }
}
