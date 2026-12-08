#[cfg(test)]
mod tests {
    use super::*;
    use durability::storage::FsDirectory;
    use tempfile::tempdir;

    fn ordinal(entry_id: u64) -> Result<u64, String> {
        entry_id
            .checked_sub(1)
            .ok_or_else(|| "durability returned reserved entry id zero".to_string())
    }

    #[test]
    fn library_entry_ids_map_to_hyrx_zero_based_ordinals() {
        assert_eq!(ordinal(1).unwrap(), 0);
        assert_eq!(ordinal(2).unwrap(), 1);
        assert_eq!(ordinal(91).unwrap(), 90);
        assert!(ordinal(0).is_err());
    }

    #[test]
    fn raw_payloads_survive_sync_restart_and_segment_rotation() {
        let temp = tempdir().unwrap();
        let directory = FsDirectory::arc(temp.path()).unwrap();
        let payloads: Vec<Vec<u8>> = (0..9u8)
            .map(|n| vec![n, 0, 0xff, n.wrapping_add(1)])
            .collect();

        let mut writer = WalWriter::<()>::open_with_options(
            directory.clone(),
            FlushPolicy::Manual,
            0,
        )
        .unwrap();
        writer.set_segment_size_limit_bytes(128);

        let mut ids = Vec::new();
        for payload in &payloads {
            ids.push(writer.append_bytes(payload).unwrap());
        }
        writer.flush_and_sync().unwrap();
        drop(writer);

        let reader = WalReader::<()>::new(directory.clone());
        let records = reader.replay_bytes_best_effort().unwrap();
        assert_eq!(records.len(), payloads.len());
        for (index, record) in records.iter().enumerate() {
            assert_eq!(record.entry_id, ids[index]);
            assert_eq!(ordinal(record.entry_id).unwrap(), index as u64);
            assert_eq!(&record.payload, &payloads[index]);
        }

        // Reopen the same directory: the library must resume after the last ID.
        let mut resumed = WalWriter::<()>::open_with_options(
            directory.clone(),
            FlushPolicy::Manual,
            0,
        )
        .unwrap();
        let next_id = resumed.append_bytes(b"after-restart").unwrap();
        assert_eq!(ordinal(next_id).unwrap(), payloads.len() as u64);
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

        let mut writer = WalWriter::<()>::open_with_options(
            directory.clone(),
            FlushPolicy::Manual,
            0,
        )
        .unwrap();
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
}
