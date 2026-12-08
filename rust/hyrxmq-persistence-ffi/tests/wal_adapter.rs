use durability::storage::{FlushPolicy, FsDirectory};
use durability::walog::{WalReader, WalWriter};
use std::fs;
use tempfile::tempdir;

fn ordinal(entry_id: u64) -> u64 {
    entry_id.checked_sub(1).expect("WAL IDs are 1-based")
}

#[test]
fn library_entry_ids_map_to_hyrx_zero_based_ordinals() {
    assert_eq!(ordinal(1), 0);
    assert_eq!(ordinal(2), 1);
    assert_eq!(ordinal(91), 90);
}

#[test]
fn raw_payloads_survive_sync_restart_and_segment_rotation() {
    let temp = tempdir().unwrap();
    let directory = FsDirectory::arc(temp.path()).unwrap();
    let payloads: Vec<Vec<u8>> = (0..9u8)
        .map(|n| vec![n, 0, 0xff, n.wrapping_add(1)])
        .collect();

    let mut writer =
        WalWriter::<()>::open_with_options(directory.clone(), FlushPolicy::Manual, 0).unwrap();
    writer.set_segment_size_limit_bytes(64);

    let mut ids = Vec::new();
    for payload in &payloads {
        ids.push(writer.append_bytes(payload).unwrap());
    }
    writer.flush_and_sync().unwrap();
    drop(writer);

    let segment_count = fs::read_dir(temp.path().join("wal"))
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "log"))
        .count();
    assert!(
        segment_count >= 3,
        "expected rotation across at least 3 segments"
    );

    let reader = WalReader::<()>::new(directory.clone());
    let records = reader.replay_bytes_best_effort().unwrap();
    assert_eq!(records.len(), payloads.len());
    for (index, record) in records.iter().enumerate() {
        assert_eq!(record.entry_id, ids[index]);
        assert_eq!(ordinal(record.entry_id), index as u64);
        assert_eq!(&record.payload, &payloads[index]);
    }

    // Reopen the same directory: the library must resume after the last ID.
    let mut resumed =
        WalWriter::<()>::open_with_options(directory.clone(), FlushPolicy::Manual, 0).unwrap();
    let next_id = resumed.append_bytes(b"after-restart").unwrap();
    assert_eq!(ordinal(next_id), payloads.len() as u64);
    resumed.flush_and_sync().unwrap();
    drop(resumed);

    let records = WalReader::<()>::new(directory)
        .replay_bytes_best_effort()
        .unwrap();
    assert_eq!(records.len(), payloads.len() + 1);
    assert_eq!(records.last().unwrap().payload, b"after-restart");
}

#[test]
fn replay_concatenation_preserves_legacy_journal_stream() {
    let temp = tempdir().unwrap();
    let directory = FsDirectory::arc(temp.path()).unwrap();
    let frames: [&[u8]; 3] = [b"frame-one", b"frame-two", b"frame-three"];

    let mut writer =
        WalWriter::<()>::open_with_options(directory.clone(), FlushPolicy::Manual, 0).unwrap();
    for frame in frames {
        writer.append_bytes(frame).unwrap();
    }
    writer.flush_and_sync().unwrap();
    drop(writer);

    let records = WalReader::<()>::new(directory)
        .replay_bytes_best_effort()
        .unwrap();
    let reconstructed: Vec<u8> = records
        .into_iter()
        .flat_map(|record| record.payload)
        .collect();
    assert_eq!(reconstructed, b"frame-oneframe-twoframe-three");
}

#[test]
fn exported_c_abi_roundtrips_frames_and_reports_zero_based_ordinals() {
    use std::ffi::CString;
    use std::ptr;

    let temp = tempdir().unwrap();
    let path = CString::new(temp.path().as_os_str().as_encoded_bytes()).unwrap();
    let mut handle: *mut hyrxmq_persistence::HyrxWal = ptr::null_mut();

    let status = unsafe { hyrxmq_persistence::hyrx_wal_open(path.as_ptr(), 64, &mut handle) };
    assert_eq!(status, hyrxmq_persistence::HYRX_WAL_OK);
    assert!(!handle.is_null());

    let frame_a = b"hyrx-frame-a";
    let frame_b = b"hyrx-frame-b";
    let mut ordinal_a = u64::MAX;
    let mut ordinal_b = u64::MAX;

    let status = unsafe {
        hyrxmq_persistence::hyrx_wal_append(handle, frame_a.as_ptr(), frame_a.len(), &mut ordinal_a)
    };
    assert_eq!(status, hyrxmq_persistence::HYRX_WAL_OK);
    let status = unsafe {
        hyrxmq_persistence::hyrx_wal_append(handle, frame_b.as_ptr(), frame_b.len(), &mut ordinal_b)
    };
    assert_eq!(status, hyrxmq_persistence::HYRX_WAL_OK);
    assert_eq!(ordinal_a, 0);
    assert_eq!(ordinal_b, 1);

    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_sync(handle) },
        hyrxmq_persistence::HYRX_WAL_OK
    );

    let mut replayed = ptr::null_mut();
    let mut replayed_len = 0usize;
    let mut first_ordinal = u64::MAX;
    let status = unsafe {
        hyrxmq_persistence::hyrx_wal_replay(
            handle,
            &mut replayed,
            &mut replayed_len,
            &mut first_ordinal,
        )
    };
    assert_eq!(status, hyrxmq_persistence::HYRX_WAL_OK);
    assert_eq!(first_ordinal, 0);
    let actual = unsafe { std::slice::from_raw_parts(replayed, replayed_len) };
    assert_eq!(actual, b"hyrx-frame-ahyrx-frame-b");

    unsafe {
        hyrxmq_persistence::hyrx_wal_free_buffer(replayed, replayed_len);
        hyrxmq_persistence::hyrx_wal_close(handle);
    }
}

#[test]
fn c_abi_filtered_replay_preserves_checkpoint_suffix_ordinal() {
    use std::ffi::CString;
    use std::ptr;

    let temp = tempdir().unwrap();
    let path = CString::new(temp.path().as_os_str().as_encoded_bytes()).unwrap();
    let mut handle: *mut hyrxmq_persistence::HyrxWal = ptr::null_mut();
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_open(path.as_ptr(), 4096, &mut handle) },
        hyrxmq_persistence::HYRX_WAL_OK
    );

    for ordinal in 0u8..5 {
        let payload = [b'f', b'r', b'a', b'm', b'e', ordinal];
        let mut returned_ordinal = u64::MAX;
        assert_eq!(
            unsafe {
                hyrxmq_persistence::hyrx_wal_append(
                    handle,
                    payload.as_ptr(),
                    payload.len(),
                    &mut returned_ordinal,
                )
            },
            hyrxmq_persistence::HYRX_WAL_OK
        );
        assert_eq!(returned_ordinal, u64::from(ordinal));
    }
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_sync(handle) },
        hyrxmq_persistence::HYRX_WAL_OK
    );

    let mut bytes = ptr::null_mut();
    let mut length = 0usize;
    let mut first_ordinal = u64::MAX;
    assert_eq!(
        unsafe {
            hyrxmq_persistence::hyrx_wal_replay_from(
                handle,
                3,
                &mut bytes,
                &mut length,
                &mut first_ordinal,
            )
        },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    assert_eq!(first_ordinal, 3);
    assert_eq!(
        unsafe { std::slice::from_raw_parts(bytes, length) },
        b"frame\x03frame\x04"
    );
    unsafe { hyrxmq_persistence::hyrx_wal_free_buffer(bytes, length) };

    // An empty suffix still returns the checkpoint's next ordinal, not zero.
    bytes = ptr::null_mut();
    length = usize::MAX;
    first_ordinal = u64::MAX;
    assert_eq!(
        unsafe {
            hyrxmq_persistence::hyrx_wal_replay_from(
                handle,
                5,
                &mut bytes,
                &mut length,
                &mut first_ordinal,
            )
        },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    assert_eq!(first_ordinal, 5);
    assert_eq!(length, 0);
    unsafe {
        hyrxmq_persistence::hyrx_wal_free_buffer(bytes, length);
        hyrxmq_persistence::hyrx_wal_close(handle);
    }
}

#[test]
fn c_abi_filtered_replay_still_validates_covered_wal_checksums() {
    use std::ffi::CString;
    use std::ptr;

    let temp = tempdir().unwrap();
    let path = CString::new(temp.path().as_os_str().as_encoded_bytes()).unwrap();
    let mut handle: *mut hyrxmq_persistence::HyrxWal = ptr::null_mut();
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_open(path.as_ptr(), 4096, &mut handle) },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    for payload in [b"covered-zero".as_slice(), b"covered-one", b"suffix-two"] {
        let mut ordinal = u64::MAX;
        assert_eq!(
            unsafe {
                hyrxmq_persistence::hyrx_wal_append(
                    handle,
                    payload.as_ptr(),
                    payload.len(),
                    &mut ordinal,
                )
            },
            hyrxmq_persistence::HYRX_WAL_OK
        );
    }
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_sync(handle) },
        hyrxmq_persistence::HYRX_WAL_OK
    );

    let segment_path = fs::read_dir(temp.path().join("wal"))
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| path.extension().is_some_and(|ext| ext == "log"))
        .expect("one WAL segment");
    let mut corrupted = fs::read(&segment_path).unwrap();
    // The first payload belongs to the covered prefix. A filtered replay must
    // still validate its outer CRC rather than skipping physical integrity.
    let first_payload_offset = 24 + 16;
    corrupted[first_payload_offset] ^= 0x40;
    fs::write(&segment_path, &corrupted).unwrap();

    let mut bytes = ptr::null_mut();
    let mut length = 0usize;
    let mut first_ordinal = u64::MAX;
    assert_eq!(
        unsafe {
            hyrxmq_persistence::hyrx_wal_replay_from(
                handle,
                2,
                &mut bytes,
                &mut length,
                &mut first_ordinal,
            )
        },
        hyrxmq_persistence::HYRX_WAL_ERROR
    );
    assert!(bytes.is_null());
    assert_eq!(length, 0);
    assert_eq!(fs::read(&segment_path).unwrap(), corrupted);
    unsafe { hyrxmq_persistence::hyrx_wal_close(handle) };
}

#[test]
fn c_abi_replay_preserves_ordinal_after_checkpoint_prefix_reclamation() {
    use std::ffi::CString;
    use std::ptr;

    let temp = tempdir().unwrap();
    let directory = FsDirectory::arc(temp.path()).unwrap();
    let mut writer =
        WalWriter::<()>::open_with_options(directory.clone(), FlushPolicy::Manual, 0).unwrap();
    writer.set_segment_size_limit_bytes(64);
    for frame in [
        &b"f0"[..],
        &b"f1"[..],
        &b"f2"[..],
        &b"f3"[..],
        &b"f4"[..],
        &b"f5"[..],
    ] {
        writer.append_bytes(frame).unwrap();
    }
    writer.flush_and_sync().unwrap();
    drop(writer);

    // Open the FFI writer and ask it to reclaim only after a checkpoint at
    // next_ordinal=4 has been durably committed by the caller.
    let path = CString::new(temp.path().as_os_str().as_encoded_bytes()).unwrap();
    let mut handle: *mut hyrxmq_persistence::HyrxWal = ptr::null_mut();
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_open(path.as_ptr(), 64, &mut handle) },
        hyrxmq_persistence::HYRX_WAL_OK
    );

    let mut deleted = usize::MAX;
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_reclaim_prefix(handle, 0, &mut deleted) },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    assert_eq!(deleted, 0, "ordinal zero covers no WAL entries");

    // A checkpoint cannot claim coverage beyond the WAL's current sequence.
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_reclaim_prefix(handle, 99, &mut deleted) },
        hyrxmq_persistence::HYRX_WAL_ERROR
    );
    assert_eq!(
        deleted, 0,
        "invalid checkpoint range must not delete segments"
    );

    // The checkpoint covers journal ordinals 0..4, corresponding to WAL IDs
    // 1..=4. The surviving suffix begins at ordinal 4 (WAL ID 5).
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_reclaim_prefix(handle, 4, &mut deleted) },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    assert!(
        deleted >= 1,
        "at least one fully covered segment is removed"
    );

    let mut bytes = ptr::null_mut();
    let mut length = 0usize;
    let mut first_ordinal = u64::MAX;
    assert_eq!(
        unsafe {
            hyrxmq_persistence::hyrx_wal_replay(handle, &mut bytes, &mut length, &mut first_ordinal)
        },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    assert_eq!(first_ordinal, 4);
    assert_eq!(
        unsafe { std::slice::from_raw_parts(bytes, length) },
        b"f4f5"
    );

    unsafe {
        hyrxmq_persistence::hyrx_wal_free_buffer(bytes, length);
        hyrxmq_persistence::hyrx_wal_close(handle);
    }
}

#[test]
fn ffi_open_repairs_torn_final_tail_before_accepting_new_appends() {
    use std::ffi::CString;
    use std::ptr;

    let temp = tempdir().unwrap();
    let path = CString::new(temp.path().as_os_str().as_encoded_bytes()).unwrap();
    let open = || {
        let mut handle: *mut hyrxmq_persistence::HyrxWal = ptr::null_mut();
        assert_eq!(
            unsafe { hyrxmq_persistence::hyrx_wal_open(path.as_ptr(), 4096, &mut handle) },
            hyrxmq_persistence::HYRX_WAL_OK
        );
        assert!(!handle.is_null());
        handle
    };
    let append = |handle: *mut hyrxmq_persistence::HyrxWal, payload: &[u8]| {
        let mut ordinal = u64::MAX;
        assert_eq!(
            unsafe {
                hyrxmq_persistence::hyrx_wal_append(
                    handle,
                    payload.as_ptr(),
                    payload.len(),
                    &mut ordinal,
                )
            },
            hyrxmq_persistence::HYRX_WAL_OK
        );
        ordinal
    };
    let replay = |handle: *mut hyrxmq_persistence::HyrxWal| {
        let mut bytes = ptr::null_mut();
        let mut length = 0usize;
        let mut first_ordinal = u64::MAX;
        assert_eq!(
            unsafe {
                hyrxmq_persistence::hyrx_wal_replay(
                    handle,
                    &mut bytes,
                    &mut length,
                    &mut first_ordinal,
                )
            },
            hyrxmq_persistence::HYRX_WAL_OK
        );
        let payloads = unsafe { std::slice::from_raw_parts(bytes, length) }.to_vec();
        unsafe { hyrxmq_persistence::hyrx_wal_free_buffer(bytes, length) };
        (payloads, first_ordinal)
    };
    let close = |handle: *mut hyrxmq_persistence::HyrxWal| unsafe {
        hyrxmq_persistence::hyrx_wal_close(handle)
    };

    let handle = open();
    assert_eq!(append(handle, b"first"), 0);
    assert_eq!(append(handle, b"second"), 1);
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_sync(handle) },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    close(handle);

    let wal_directory = temp.path().join("wal");
    let segment_path = fs::read_dir(&wal_directory)
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| path.extension().is_some_and(|ext| ext == "log"))
        .expect("one WAL segment");
    let two_record_length = fs::metadata(&segment_path).unwrap().len();

    let handle = open();
    assert_eq!(append(handle, b"torn-tail-record"), 2);
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_sync(handle) },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    close(handle);

    let complete_length = fs::metadata(&segment_path).unwrap().len();
    assert!(complete_length > two_record_length);
    fs::OpenOptions::new()
        .write(true)
        .open(&segment_path)
        .unwrap()
        .set_len(complete_length - 1)
        .unwrap();

    // Opening the writer resumes the WAL and physically removes the torn tail.
    let handle = open();
    assert_eq!(
        fs::metadata(&segment_path).unwrap().len(),
        two_record_length
    );
    let (replayed, first_ordinal) = replay(handle);
    assert_eq!(first_ordinal, 0);
    assert_eq!(replayed, b"firstsecond");

    // Appending after repair must continue at ordinal 2, not bury the torn bytes.
    assert_eq!(append(handle, b"after-repair"), 2);
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_sync(handle) },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    close(handle);

    let handle = open();
    let (replayed, first_ordinal) = replay(handle);
    assert_eq!(first_ordinal, 0);
    assert_eq!(replayed, b"firstsecondafter-repair");
    close(handle);
}

#[test]
fn ffi_open_rejects_complete_outer_frame_crc_corruption_without_rewriting() {
    use std::ffi::CString;
    use std::ptr;

    let temp = tempdir().unwrap();
    let path = CString::new(temp.path().as_os_str().as_encoded_bytes()).unwrap();
    let mut handle: *mut hyrxmq_persistence::HyrxWal = ptr::null_mut();
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_open(path.as_ptr(), 4096, &mut handle) },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_append(handle, b"intact".as_ptr(), 6, &mut 0u64) },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_sync(handle) },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    unsafe { hyrxmq_persistence::hyrx_wal_close(handle) };

    let segment_path = fs::read_dir(temp.path().join("wal"))
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| path.extension().is_some_and(|ext| ext == "log"))
        .expect("one WAL segment");
    let original = fs::read(&segment_path).unwrap();

    // Segment header = 24 bytes; WAL frame header = length + entry ID + CRC
    // = 16 bytes. Flip a payload byte while leaving the complete frame length
    // and CRC field in place, producing a complete-frame checksum failure.
    let payload_offset = 24 + 16;
    assert!(original.len() > payload_offset);
    let mut corrupted = original.clone();
    corrupted[payload_offset] ^= 0x80;
    fs::write(&segment_path, &corrupted).unwrap();

    let mut rejected_handle: *mut hyrxmq_persistence::HyrxWal = ptr::null_mut();
    let status =
        unsafe { hyrxmq_persistence::hyrx_wal_open(path.as_ptr(), 4096, &mut rejected_handle) };
    assert_eq!(status, hyrxmq_persistence::HYRX_WAL_ERROR);
    assert!(rejected_handle.is_null());
    assert_eq!(
        fs::read(&segment_path).unwrap(),
        corrupted,
        "a complete CRC failure must fail closed without tail repair"
    );
}

#[test]
fn ffi_serializes_writers_per_wal_directory_and_releases_lock_on_close() {
    use std::ffi::CString;
    use std::ptr;

    let temp = tempdir().unwrap();
    let path = CString::new(temp.path().as_os_str().as_encoded_bytes()).unwrap();

    let mut first: *mut hyrxmq_persistence::HyrxWal = ptr::null_mut();
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_open(path.as_ptr(), 4096, &mut first) },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    assert!(!first.is_null());

    // Opening an empty WAL is lazy: the library takes its writer lock when
    // the first append creates the WAL directory/segment.
    let mut competing: *mut hyrxmq_persistence::HyrxWal = ptr::null_mut();
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_open(path.as_ptr(), 4096, &mut competing) },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    assert!(!competing.is_null());

    let mut ordinal = u64::MAX;
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_append(first, b"owned".as_ptr(), 5, &mut ordinal) },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    assert_eq!(ordinal, 0);

    let mut competing_ordinal = u64::MAX;
    assert_eq!(
        unsafe {
            hyrxmq_persistence::hyrx_wal_append(
                competing,
                b"must-not-append".as_ptr(),
                15,
                &mut competing_ordinal,
            )
        },
        hyrxmq_persistence::HYRX_WAL_ERROR
    );
    unsafe { hyrxmq_persistence::hyrx_wal_close(competing) };

    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_sync(first) },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    unsafe { hyrxmq_persistence::hyrx_wal_close(first) };

    // Closing the owning handle releases the OS lock so a later owner can
    // resume the same directory and continue the ordinal sequence.
    let mut resumed: *mut hyrxmq_persistence::HyrxWal = ptr::null_mut();
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_open(path.as_ptr(), 4096, &mut resumed) },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    let mut next_ordinal = u64::MAX;
    assert_eq!(
        unsafe {
            hyrxmq_persistence::hyrx_wal_append(resumed, b"resumed".as_ptr(), 7, &mut next_ordinal)
        },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    assert_eq!(next_ordinal, 1);
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_sync(resumed) },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    unsafe { hyrxmq_persistence::hyrx_wal_close(resumed) };
}

#[test]
fn c_abi_segment_rotation_and_restart_preserve_global_ordinals() {
    use std::ffi::CString;
    use std::ptr;

    let temp = tempdir().unwrap();
    let path = CString::new(temp.path().as_os_str().as_encoded_bytes()).unwrap();

    let open = || {
        let mut handle: *mut hyrxmq_persistence::HyrxWal = ptr::null_mut();
        assert_eq!(
            unsafe { hyrxmq_persistence::hyrx_wal_open(path.as_ptr(), 64, &mut handle) },
            hyrxmq_persistence::HYRX_WAL_OK
        );
        assert!(!handle.is_null());
        handle
    };
    let append = |handle: *mut hyrxmq_persistence::HyrxWal, payload: &[u8]| {
        let mut ordinal = u64::MAX;
        assert_eq!(
            unsafe {
                hyrxmq_persistence::hyrx_wal_append(
                    handle,
                    payload.as_ptr(),
                    payload.len(),
                    &mut ordinal,
                )
            },
            hyrxmq_persistence::HYRX_WAL_OK
        );
        ordinal
    };

    let handle = open();
    for i in 0u8..10 {
        let payload = [i, 0xA5, 0x5A, i.wrapping_add(1)];
        assert_eq!(append(handle, &payload), u64::from(i));
    }
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_sync(handle) },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    unsafe { hyrxmq_persistence::hyrx_wal_close(handle) };

    let segment_count = fs::read_dir(temp.path().join("wal"))
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "log"))
        .count();
    assert!(
        segment_count >= 3,
        "expected at least three physical segments"
    );

    // A fresh FFI handle must continue the one global sequence, not restart
    // ordinals at each segment or at process/handle restart.
    let handle = open();
    assert_eq!(append(handle, b"after-rotation-restart"), 10);
    assert_eq!(
        unsafe { hyrxmq_persistence::hyrx_wal_sync(handle) },
        hyrxmq_persistence::HYRX_WAL_OK
    );

    let mut bytes = ptr::null_mut();
    let mut length = 0usize;
    let mut first_ordinal = u64::MAX;
    assert_eq!(
        unsafe {
            hyrxmq_persistence::hyrx_wal_replay(handle, &mut bytes, &mut length, &mut first_ordinal)
        },
        hyrxmq_persistence::HYRX_WAL_OK
    );
    assert_eq!(first_ordinal, 0);
    let replayed = unsafe { std::slice::from_raw_parts(bytes, length) };
    let mut expected = Vec::new();
    for i in 0u8..10 {
        expected.extend_from_slice(&[i, 0xA5, 0x5A, i.wrapping_add(1)]);
    }
    expected.extend_from_slice(b"after-rotation-restart");
    assert_eq!(replayed, expected);
    unsafe {
        hyrxmq_persistence::hyrx_wal_free_buffer(bytes, length);
        hyrxmq_persistence::hyrx_wal_close(handle);
    }
}
