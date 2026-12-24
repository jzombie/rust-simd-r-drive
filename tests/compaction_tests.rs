#[cfg(test)]
mod tests {

    use bitcode::{Decode, Encode};
    use simd_r_drive::{
        DataStore,
        traits::{DataStoreReader, DataStoreWriter},
    };
    use tempfile::tempdir;

    #[test]
    fn test_compact_storage_with_mixed_types() {
        #[derive(Encode, Decode, Debug, PartialEq)]
        struct CustomStruct {
            id: u32,
            name: String,
            active: bool,
        }

        let dir = tempdir().expect("Failed to create temp dir");
        let path = dir.path().join("test_storage_mixed.bin");

        let mut storage = DataStore::open(&path).expect("Failed to open storage");

        // Different Data Types
        let key1 = b"text_key";
        let key2 = b"binary_key";
        let key3 = b"struct_key";
        let key4 = b"integer_key";
        let key5 = b"float_key";
        let key6 = b"mixed_key";
        let key7 = b"temp_key";

        let text_payload1 = "Initial Text Data".as_bytes();
        let binary_payload1 = vec![0x01, 0x02, 0x03, 0x04, 0x05];
        let struct_payload1 = CustomStruct {
            id: 42,
            name: "Alice".to_string(),
            active: true,
        };
        let integer_payload1 = 12345u64.to_le_bytes();

        #[allow(clippy::approx_constant)]
        let float_payload1 = 3.141592f64.to_le_bytes();

        let mixed_payload1 = 123u64.to_le_bytes();
        let temp_payload1 = 456u64.to_le_bytes();

        let text_payload2 = "Updated Text Data!".as_bytes();
        let binary_payload2 = vec![0xAA, 0xBB, 0xCC, 0xDD];
        let struct_payload2 = CustomStruct {
            id: 99,
            name: "Bob".to_string(),
            active: false,
        };
        let integer_payload2 = 67890u64.to_le_bytes();

        #[allow(clippy::approx_constant)]
        let float_payload2 = 2.718281f64.to_le_bytes();

        let mixed_payload2 = "Hello".as_bytes();
        let temp_payload2 = 789u64.to_le_bytes();

        // Serialize structured data
        let struct_payload1_serialized = bitcode::encode(&struct_payload1);
        let struct_payload2_serialized = bitcode::encode(&struct_payload2);

        // Step 1: Append Initial Entries
        storage.write(key1, text_payload1).expect("Append failed");
        storage
            .write(key2, &binary_payload1)
            .expect("Append failed");
        storage
            .write(key3, &struct_payload1_serialized)
            .expect("Append failed");
        storage
            .write(key4, &integer_payload1)
            .expect("Append failed");
        storage.write(key5, &float_payload1).expect("Append failed");
        storage.write(key6, &mixed_payload1).expect("Append failed");
        storage.write(key7, &temp_payload1).expect("Append failed");

        // Step 2: Overwrite with Different Types
        storage.write(key1, text_payload2).expect("Append failed");
        storage
            .write(key2, &binary_payload2)
            .expect("Append failed");
        storage
            .write(key3, &struct_payload2_serialized)
            .expect("Append failed");
        storage
            .write(key4, &integer_payload2)
            .expect("Append failed");
        storage.write(key5, &float_payload2).expect("Append failed");
        storage.write(key6, mixed_payload2).expect("Append failed");
        storage.write(key7, &temp_payload2).expect("Append failed");

        // Ensure Data is Stored Correctly Before Compaction
        assert_eq!(storage.read(key1).unwrap().as_deref(), Some(text_payload2));
        assert_eq!(
            storage.read(key2).unwrap().as_deref(),
            Some(&binary_payload2[..])
        );
        assert_eq!(
            storage.read(key4).unwrap().as_deref(),
            Some(&integer_payload2[..])
        );
        assert_eq!(
            storage.read(key5).unwrap().as_deref(),
            Some(&float_payload2[..])
        );
        assert_eq!(storage.read(key6).unwrap().as_deref(), Some(mixed_payload2));
        assert_eq!(
            storage.read(key7).unwrap().as_deref(),
            Some(&temp_payload2[..])
        );

        storage.delete(key7).unwrap();

        assert_eq!(storage.read(key7).unwrap().as_deref(), None);

        let retrieved_struct = storage
            .read(key3)
            .unwrap()
            .expect("Failed to retrieve struct");
        let deserialized_struct: CustomStruct =
            bitcode::decode(retrieved_struct.as_slice()).expect("Failed to deserialize struct");
        assert_eq!(deserialized_struct, struct_payload2);

        // Check file size before compaction
        let size_before = std::fs::metadata(&path)
            .expect("Failed to get metadata")
            .len();
        eprintln!("File size before compaction: {size_before}");

        // Step 3: Compact Storage
        eprintln!("Starting compaction...");
        storage.compact().expect("Compaction failed");

        // Check file size after compaction
        let size_after = std::fs::metadata(&path)
            .expect("Failed to get metadata")
            .len();
        eprintln!("File size after compaction: {size_after}");

        assert!(
            size_after < size_before,
            "Compaction should reduce file size!"
        );

        // Step 4: Reopen Storage and Verify Data Integrity
        // The pre-compaction store *and* its outstanding entry handle
        // must be dropped first: while either is alive it holds the
        // file lock, so reopening would fail with
        // `DataStoreError::Locked`.
        drop(retrieved_struct);
        drop(storage);
        let storage = DataStore::open(&path).expect("Failed to reopen storage after compaction");

        // Verify that only the latest versions remain
        assert_eq!(storage.read(key1).unwrap().as_deref(), Some(text_payload2));
        assert_eq!(
            storage.read(key2).unwrap().as_deref(),
            Some(&binary_payload2[..])
        );
        assert_eq!(
            storage.read(key4).unwrap().as_deref(),
            Some(&integer_payload2[..])
        );
        assert_eq!(
            storage.read(key5).unwrap().as_deref(),
            Some(&float_payload2[..])
        );
        assert_eq!(storage.read(key6).unwrap().as_deref(), Some(mixed_payload2));
        assert_eq!(storage.read(key7).unwrap().as_deref(), None);

        let retrieved_struct = storage
            .read(key3)
            .unwrap()
            .expect("Failed to retrieve struct");
        let deserialized_struct: CustomStruct =
            bitcode::decode(retrieved_struct.as_slice()).expect("Failed to deserialize struct");
        assert_eq!(deserialized_struct, struct_payload2);
    }
}
