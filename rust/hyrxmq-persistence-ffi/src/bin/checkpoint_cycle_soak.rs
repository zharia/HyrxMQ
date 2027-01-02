//! Repeated WAL rotation, checkpoint-prefix reclamation and reopen soak.
//!
//! This is a deterministic boundedness regression, not a physical-device
//! power-loss test. The broker-level 24-hour storage qualification remains a
//! separate deployment gate.
use hyrxmq_persistence::{
    hyrx_wal_append, hyrx_wal_close, hyrx_wal_free_buffer, hyrx_wal_open,
    hyrx_wal_reclaim_prefix, hyrx_wal_replay_from, hyrx_wal_sync, HyrxWal, HYRX_WAL_OK,
};
use std::ffi::CString;
use std::fs;
use std::ptr;

const CYCLES: u64 = 100;
const RECORDS_PER_CYCLE: u64 = 8;
const PAYLOAD_BYTES: usize = 128;
const SEGMENT_LIMIT: u64 = 256;

fn open(path: &str) -> *mut HyrxWal {
    let path = CString::new(path).unwrap();
    let mut handle: *mut HyrxWal = ptr::null_mut();
    let status = unsafe { hyrx_wal_open(path.as_ptr(), SEGMENT_LIMIT, &mut handle) };
    assert_eq!(status, HYRX_WAL_OK, "WAL open failed");
    assert!(!handle.is_null());
    handle
}

fn segment_count(path: &str) -> usize {
    fs::read_dir(format!("{path}/wal"))
        .expect("WAL directory exists")
        .filter_map(Result::ok)
        .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "log"))
        .count()
}

fn replay_from(handle: *mut HyrxWal, minimum: u64) -> (Vec<u8>, u64) {
    let mut bytes = ptr::null_mut();
    let mut length = 0usize;
    let mut first = u64::MAX;
    let status = unsafe {
        hyrx_wal_replay_from(handle, minimum, &mut bytes, &mut length, &mut first)
    };
    assert_eq!(status, HYRX_WAL_OK, "WAL replay failed at {minimum}");
    let payload = if length == 0 {
        Vec::new()
    } else {
        unsafe { std::slice::from_raw_parts(bytes, length) }.to_vec()
    };
    unsafe { hyrx_wal_free_buffer(bytes, length) };
    (payload, first)
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    assert_eq!(args.len(), 2, "usage: checkpoint_cycle_soak <wal-dir>");
    let path = &args[1];
    let mut expected_ordinal = 0u64;
    let mut total_reclaimed = 0usize;

    for cycle in 0..CYCLES {
        let handle = open(path);
        let cycle_start = expected_ordinal;
        for record in 0..RECORDS_PER_CYCLE {
            let mut payload = vec![0u8; PAYLOAD_BYTES];
            payload[0..8].copy_from_slice(&cycle.to_le_bytes());
            payload[8..16].copy_from_slice(&record.to_le_bytes());
            payload[16..24].copy_from_slice(&expected_ordinal.to_le_bytes());
            let mut ordinal = u64::MAX;
            let status = unsafe {
                hyrx_wal_append(handle, payload.as_ptr(), payload.len(), &mut ordinal)
            };
            assert_eq!(status, HYRX_WAL_OK, "append failed at cycle {cycle}");
            assert_eq!(ordinal, expected_ordinal, "global ordinal discontinuity");
            expected_ordinal += 1;
        }
        assert_eq!(unsafe { hyrx_wal_sync(handle) }, HYRX_WAL_OK);
        let last_ordinal = expected_ordinal - 1;

        let (replayed, first) = replay_from(handle, cycle_start);
        assert_eq!(first, cycle_start, "cycle replay starts at wrong ordinal");
        assert_eq!(
            replayed.len(),
            (RECORDS_PER_CYCLE as usize) * PAYLOAD_BYTES,
            "cycle replay lost or duplicated payload bytes"
        );

        let mut deleted = 0usize;
        let status = unsafe { hyrx_wal_reclaim_prefix(handle, last_ordinal, &mut deleted) };
        assert_eq!(status, HYRX_WAL_OK, "reclamation failed at cycle {cycle}");
        total_reclaimed += deleted;
        unsafe { hyrx_wal_close(handle) };

        let count = segment_count(path);
        assert!(
            count <= 1,
            "unbounded WAL growth after cycle {cycle}: {count} segments remain"
        );

        // Reopen at every cycle boundary and prove the next ordinal resumes
        // monotonically despite physical prefix reclamation.
        let reopened = open(path);
        let (suffix, first_suffix) = replay_from(reopened, expected_ordinal);
        assert!(suffix.is_empty(), "checkpoint-covered history leaked into suffix");
        assert_eq!(first_suffix, expected_ordinal);
        let mut probe = vec![0x5a; PAYLOAD_BYTES];
        let mut next = u64::MAX;
        let status = unsafe {
            hyrx_wal_append(reopened, probe.as_mut_ptr(), probe.len(), &mut next)
        };
        assert_eq!(status, HYRX_WAL_OK);
        assert_eq!(next, expected_ordinal, "ordinal continuity failed after reopen");
        expected_ordinal += 1;
        assert_eq!(unsafe { hyrx_wal_sync(reopened) }, HYRX_WAL_OK);
        unsafe { hyrx_wal_close(reopened) };
        assert!(
            segment_count(path) <= 2,
            "probe append exceeded bounded two-segment transient at cycle {cycle}"
        );

        // The probe is itself covered by the next cycle's checkpoint. Keeping
        // it means the newest segment is retained and ordinal continuity is
        // tested across a checkpoint/reclamation boundary.
        if cycle + 1 == CYCLES {
            println!(
                "CHECKPOINT_CYCLE_SOAK=PASS cycles={CYCLES} records={} segments={} reclaimed_segments={total_reclaimed} next_ordinal={expected_ordinal}",
                CYCLES * RECORDS_PER_CYCLE,
                segment_count(path)
            );
        }
    }
}
