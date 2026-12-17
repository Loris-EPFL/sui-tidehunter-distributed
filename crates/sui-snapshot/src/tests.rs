// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use crate::FileCompression;
use crate::reader::{StateAccumulatorSender, StateSnapshotReaderV1};
use crate::uploader::StateSnapshotUploader;
use crate::writer::StateSnapshotWriterV1;
use crate::{
    SHARD_BITS, SHARDS, accumulate_live_object_iter, accumulate_live_object_set_parallel,
    resolve_ingest_parallelism, resolve_verify_threads, shard_range,
};
use fastcrypto::hash::MultisetHash;
use futures::StreamExt;
use futures::future::AbortHandle;
use indicatif::MultiProgress;
use prometheus::Registry;
use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use sui_config::object_storage_config::{ObjectStoreConfig, ObjectStoreType};
use sui_core::authority::authority_store_tables::AuthorityPerpetualTables;
use sui_core::checkpoints::CheckpointStore;
use sui_core::global_state_hasher::GlobalStateHasher;
use sui_protocol_config::ProtocolConfig;
use sui_storage::object_store::ObjectStoreListExt;
use sui_types::base_types::ObjectID;
use sui_types::global_state_hash::GlobalStateHash;
use sui_types::messages_checkpoint::ECMHLiveObjectSetDigest;
use sui_types::object::{Object, Owner};
use tempfile::tempdir;
use tokio::sync::{mpsc, oneshot};

fn temp_dir() -> std::path::PathBuf {
    tempdir()
        .expect("Failed to open temporary directory")
        .keep()
}

pub fn insert_keys(
    db: &AuthorityPerpetualTables,
    total_unique_object_ids: u64,
) -> Result<(), anyhow::Error> {
    let ids = ObjectID::in_range(ObjectID::ZERO, total_unique_object_ids)?;
    for id in ids {
        let object = Object::immutable_with_id_for_testing(id);
        db.insert_object_test_only(object)?;
    }
    Ok(())
}

/// Populate a store with several versions per object, wrapped tombstones and
/// wrapped versions superseded by a later normal version.
fn insert_ingest_fixture(
    db: &AuthorityPerpetualTables,
    total_unique_object_ids: u64,
) -> Result<(), anyhow::Error> {
    let ids = ObjectID::in_range(ObjectID::ZERO, total_unique_object_ids)?;
    for id in &ids {
        for version in 1..=3u64 {
            db.insert_object_test_only(Object::with_id_owner_version_for_testing(
                *id,
                version.into(),
                Owner::Immutable,
            ))?;
        }
    }
    for id in ids.iter().take(16) {
        db.insert_wrapped_object_test_only(*id, 4.into())?;
    }
    for id in ids.iter().skip(16).take(16) {
        db.insert_wrapped_object_test_only(*id, 4.into())?;
        db.insert_object_test_only(Object::with_id_owner_version_for_testing(
            *id,
            5.into(),
            Owner::Immutable,
        ))?;
    }
    Ok(())
}

fn compare_live_objects(
    db1: &AuthorityPerpetualTables,
    db2: &AuthorityPerpetualTables,
    include_wrapped_tombstone: bool,
) -> Result<(), anyhow::Error> {
    let mut object_set_1 = HashSet::new();
    let mut object_set_2 = HashSet::new();
    for live_object in db1.iter_live_object_set(include_wrapped_tombstone) {
        object_set_1.insert(live_object.object_reference());
    }
    for live_object in db2.iter_live_object_set(include_wrapped_tombstone) {
        object_set_2.insert(live_object.object_reference());
    }
    assert_eq!(object_set_1, object_set_2);
    Ok(())
}

fn accumulate_live_object_set(
    perpetual_db: &AuthorityPerpetualTables,
    include_wrapped_tombstone: bool,
) -> GlobalStateHash {
    let mut acc = GlobalStateHash::default();
    perpetual_db
        .iter_live_object_set(include_wrapped_tombstone)
        .for_each(|live_object| {
            GlobalStateHasher::accumulate_live_object(&mut acc, &live_object);
        });
    acc
}

#[tokio::test]
async fn test_snapshot_basic() -> Result<(), anyhow::Error> {
    let db_path = temp_dir();
    let restored_db_path = temp_dir();
    let local = temp_dir().join("local_dir");
    let remote = temp_dir().join("remote_dir");
    let restored_local = temp_dir().join("local_dir_restore");
    let local_store_config = ObjectStoreConfig {
        object_store: Some(ObjectStoreType::File),
        directory: Some(local),
        ..Default::default()
    };
    let remote_store_config = ObjectStoreConfig {
        object_store: Some(ObjectStoreType::File),
        directory: Some(remote),
        ..Default::default()
    };

    let snapshot_writer = StateSnapshotWriterV1::new(
        &local_store_config,
        &remote_store_config,
        FileCompression::Zstd,
        NonZeroUsize::new(1).unwrap(),
    )
    .await?;
    let perpetual_db = Arc::new(AuthorityPerpetualTables::open(&db_path, None, None));
    insert_keys(&perpetual_db, 1000)?;
    let root_accumulator =
        ECMHLiveObjectSetDigest::from(accumulate_live_object_set(&perpetual_db, true).digest());
    snapshot_writer
        .write_internal(0, true, perpetual_db.clone(), root_accumulator)
        .await?;
    let local_store_restore_config = ObjectStoreConfig {
        object_store: Some(ObjectStoreType::File),
        directory: Some(restored_local),
        ..Default::default()
    };
    let mut snapshot_reader = StateSnapshotReaderV1::new(
        0,
        &remote_store_config,
        &local_store_restore_config,
        NonZeroUsize::new(1).unwrap(),
        MultiProgress::new(),
        false, // skip_reset_local_store
        3,     // max_retries
        8,     // num_parallel_chunks
    )
    .await?;
    let restored_perpetual_db = Arc::new(AuthorityPerpetualTables::open(
        &restored_db_path,
        None,
        None,
    ));
    let (_abort_handle, abort_registration) = AbortHandle::new_pair();
    let (partials_sender, mut partials_receiver) = mpsc::channel(1);
    let (completion_sender, completion_receiver) = oneshot::channel();
    let accumulator = tokio::spawn(async move {
        let mut num_objects = 0;
        while let Some((_, partial_num_objects)) = partials_receiver.recv().await {
            num_objects += partial_num_objects;
        }
        num_objects
    });
    snapshot_reader
        .read(
            restored_perpetual_db.clone(),
            abort_registration,
            Some(StateAccumulatorSender {
                partials: partials_sender,
                completion: completion_sender,
            }),
        )
        .await?;
    completion_receiver.await?;
    assert_eq!(accumulator.await?, 1000);
    compare_live_objects(&perpetual_db, &restored_perpetual_db, true)?;
    Ok(())
}

#[tokio::test]
async fn test_snapshot_empty_db() -> Result<(), anyhow::Error> {
    let db_path = temp_dir();
    let restored_db_path = temp_dir();
    let local = temp_dir().join("local_dir");
    let remote = temp_dir().join("remote_dir");
    let restored_local = temp_dir().join("local_dir_restore");
    let local_store_config = ObjectStoreConfig {
        object_store: Some(ObjectStoreType::File),
        directory: Some(local),
        ..Default::default()
    };
    let remote_store_config = ObjectStoreConfig {
        object_store: Some(ObjectStoreType::File),
        directory: Some(remote),
        ..Default::default()
    };
    let include_wrapped_tombstone =
        !ProtocolConfig::get_for_max_version_UNSAFE().simplified_unwrap_then_delete();
    let snapshot_writer = StateSnapshotWriterV1::new(
        &local_store_config,
        &remote_store_config,
        FileCompression::Zstd,
        NonZeroUsize::new(1).unwrap(),
    )
    .await?;
    let perpetual_db = Arc::new(AuthorityPerpetualTables::open(&db_path, None, None));
    let root_accumulator =
        ECMHLiveObjectSetDigest::from(accumulate_live_object_set(&perpetual_db, true).digest());
    snapshot_writer
        .write_internal(0, true, perpetual_db.clone(), root_accumulator)
        .await?;
    let local_store_restore_config = ObjectStoreConfig {
        object_store: Some(ObjectStoreType::File),
        directory: Some(restored_local),
        ..Default::default()
    };
    let mut snapshot_reader = StateSnapshotReaderV1::new(
        0,
        &remote_store_config,
        &local_store_restore_config,
        NonZeroUsize::new(1).unwrap(),
        MultiProgress::new(),
        false, // skip_reset_local_store
        3,     // max_retries
        8,     // num_parallel_chunks
    )
    .await?;
    let restored_perpetual_db = Arc::new(AuthorityPerpetualTables::open(
        &restored_db_path,
        None,
        None,
    ));
    let (_abort_handle, abort_registration) = AbortHandle::new_pair();
    snapshot_reader
        .read(restored_perpetual_db.clone(), abort_registration, None)
        .await?;
    compare_live_objects(
        &perpetual_db,
        &restored_perpetual_db,
        include_wrapped_tombstone,
    )?;
    Ok(())
}

#[tokio::test]
async fn test_archive_epoch_if_needed() -> Result<(), anyhow::Error> {
    let db_checkpoint_path = temp_dir().join("db_checkpoints");
    let staging_path = temp_dir().join("staging");
    let snapshot_store_path = temp_dir().join("snapshots");

    let snapshot_store_config = ObjectStoreConfig {
        object_store: Some(ObjectStoreType::File),
        directory: Some(snapshot_store_path.clone()),
        ..Default::default()
    };

    let checkpoint_store = CheckpointStore::new_for_tests();
    let registry = Registry::new();
    let chain_identifier = sui_types::digests::get_testnet_chain_identifier();

    let uploader = StateSnapshotUploader::new(
        &db_checkpoint_path,
        &staging_path,
        snapshot_store_config.clone(),
        60,
        &registry,
        checkpoint_store,
        chain_identifier,
        30, // archive every 30 epochs
    )?;

    let store = snapshot_store_config.make()?;

    // Create test files for epoch 60 (divisible by 30)
    let epoch: u64 = 60;
    std::fs::create_dir_all(snapshot_store_path.join(format!("epoch_{}", epoch)))?;
    let test_files = vec![("1_1.obj", "object data"), ("MANIFEST", "manifest")];
    for (filename, content) in &test_files {
        let file_path = object_store::path::Path::from(format!("epoch_{}/{}", epoch, filename));
        sui_storage::object_store::util::put(&store, &file_path, bytes::Bytes::from(*content))
            .await?;
    }

    // Should archive epoch 60 (60 % 30 == 0)
    uploader.archive_epoch_if_needed(epoch).await?;
    for (filename, expected_content) in &test_files {
        let archive_path =
            object_store::path::Path::from(format!("archive/epoch_{}/{}", epoch, filename));
        let archived_content = sui_storage::object_store::util::get(&store, &archive_path).await?;
        assert_eq!(bytes::Bytes::from(*expected_content), archived_content);
    }

    // Should not archive epoch 61 (61 % 30 != 0)
    uploader.archive_epoch_if_needed(61).await?;
    let archive_path = object_store::path::Path::from("archive/epoch_61/");
    let mut objects = store.list_objects(Some(&archive_path)).await;
    assert!(
        objects.next().await.is_none(),
        "Should not archive epoch 61"
    );

    Ok(())
}

fn object_id_with_first_byte(first: u8, last: u8) -> ObjectID {
    let mut bytes = [0u8; ObjectID::LENGTH];
    bytes[0] = first;
    bytes[ObjectID::LENGTH - 1] = last;
    ObjectID::new(bytes)
}

#[test]
fn strict_verify_shard_ranges_are_disjoint_and_cover_id_space() {
    let prefix_shift = 8 - SHARD_BITS;
    let mut previous_end: Option<ObjectID> = None;
    for shard_id in 0..SHARDS {
        let (start, end) = shard_range(shard_id);
        let start_bytes = start.into_bytes();
        let end_bytes = end.into_bytes();
        let prefix = (shard_id << prefix_shift) as u8;
        assert_eq!(
            start_bytes[0], prefix,
            "shard {shard_id} start first byte: expected {prefix:#04x}, got {:#04x}",
            start_bytes[0]
        );
        assert_eq!(
            end_bytes[0],
            prefix | ((1u8 << prefix_shift) - 1),
            "shard {shard_id} end first byte"
        );
        assert!(
            start_bytes[1..].iter().all(|byte| *byte == 0),
            "shard {shard_id} start has non-zero trailing bytes: {start:?}"
        );
        assert!(
            end_bytes[1..].iter().all(|byte| *byte == 0xff),
            "shard {shard_id} end has non-0xff trailing bytes: {end:?}"
        );
        assert!(start <= end, "shard {shard_id} range is inverted");
        if let Some(prev_end) = previous_end {
            let prev_end_bytes = prev_end.into_bytes();
            assert!(
                prev_end < start,
                "shard {shard_id} overlaps the previous shard: prev end {prev_end:?}, start {start:?}"
            );
            assert_eq!(
                start_bytes[0],
                prev_end_bytes[0].wrapping_add(1),
                "shard {shard_id} does not start immediately after the previous shard"
            );
        } else {
            assert_eq!(
                start,
                ObjectID::ZERO,
                "first shard must start at ObjectID::ZERO"
            );
        }
        previous_end = Some(end);
    }
    let (_, last_end) = shard_range(SHARDS - 1);
    assert_eq!(
        last_end,
        ObjectID::new([0xff; ObjectID::LENGTH]),
        "last shard must end at the maximum ObjectID"
    );
}

#[test]
fn resolve_verify_threads_defaults_and_caps() {
    assert_eq!(
        resolve_verify_threads(Some(0)),
        1,
        "zero requested threads must clamp to one"
    );
    assert_eq!(
        resolve_verify_threads(Some(7)),
        7,
        "in-range requested threads must be preserved"
    );
    assert_eq!(
        resolve_verify_threads(Some(SHARDS as usize + 10)),
        SHARDS as usize,
        "requested threads must be capped at the shard count"
    );
    let default = resolve_verify_threads(None);
    let max_default = (SHARDS as usize).min(16);
    assert!(
        (1..=max_default).contains(&default),
        "default thread count {default} must be within 1..={max_default}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_verify_parallel_matches_serial_with_tombstones_and_versions()
-> Result<(), anyhow::Error> {
    let db_path = temp_dir();
    let perpetual_db = Arc::new(AuthorityPerpetualTables::open(&db_path, None, None));

    // Cover shard boundaries (0x00/0x07, 0x08, 0x7f, 0xf8/0xff), including the
    // exact inclusive end of shard 0 and the exact start of shard 1, so multiple
    // shards have objects and several shards stay empty.
    let (shard0_end, shard1_start) = (shard_range(0).1, shard_range(1).0);
    let ids = [
        object_id_with_first_byte(0x00, 0x01),
        shard0_end,
        object_id_with_first_byte(0x07, 0x02),
        shard1_start,
        object_id_with_first_byte(0x08, 0x03),
        object_id_with_first_byte(0x14, 0x04),
        object_id_with_first_byte(0x7f, 0x05),
        object_id_with_first_byte(0xf8, 0x06),
        object_id_with_first_byte(0xff, 0x07),
    ];

    // Multiple versions per object: the iterator must pick the highest version.
    for id in ids {
        for version in 1..=3u64 {
            perpetual_db.insert_object_test_only(Object::with_id_owner_version_for_testing(
                id,
                version.into(),
                Owner::Immutable,
            ))?;
        }
    }
    // Latest version wrapped -> tombstone (included when include_tombstones is true).
    perpetual_db.insert_wrapped_object_test_only(ids[0], 4.into())?;
    perpetual_db.insert_wrapped_object_test_only(ids[2], 5.into())?;
    // Older wrapped version shadowed by a later normal version.
    perpetual_db.insert_wrapped_object_test_only(ids[5], 4.into())?;
    perpetual_db.insert_object_test_only(Object::with_id_owner_version_for_testing(
        ids[5],
        5.into(),
        Owner::Immutable,
    ))?;

    let mut serial_hashes = Vec::new();
    for include_tombstones in [true, false] {
        // 9 unique IDs with normal versions; with tombstones both wrapped-latest
        // objects count, without tombstones they are excluded.
        let expected_count = if include_tombstones { 9 } else { 7 };
        let actual_count = perpetual_db
            .iter_live_object_set(include_tombstones)
            .count() as u64;
        assert_eq!(
            actual_count, expected_count,
            "unexpected live object count: include_tombstones={include_tombstones}"
        );
        let serial = accumulate_live_object_iter(
            Box::new(perpetual_db.iter_live_object_set(include_tombstones)),
            MultiProgress::new(),
            expected_count,
        )
        .await;
        for threads in [1usize, 2, 7, SHARDS as usize, SHARDS as usize + 10] {
            let parallel = accumulate_live_object_set_parallel(
                perpetual_db.clone(),
                include_tombstones,
                threads,
                MultiProgress::new(),
                expected_count,
            )
            .await?;
            assert_eq!(
                parallel, serial,
                "parallel accumulator mismatch: include_tombstones={include_tombstones}, threads={threads}"
            );
        }
        serial_hashes.push(serial);
    }
    assert_ne!(
        serial_hashes[0], serial_hashes[1],
        "strict verification hashes with and without tombstones must differ"
    );
    Ok(())
}

#[test]
fn resolve_ingest_parallelism_defaults_and_minimum() {
    assert_eq!(
        resolve_ingest_parallelism(Some(0)),
        1,
        "zero requested ingest partitions must clamp to one"
    );
    assert_eq!(
        resolve_ingest_parallelism(Some(3)),
        3,
        "explicit ingest parallelism must be preserved"
    );
    let default = resolve_ingest_parallelism(None);
    assert!(
        (1..=8).contains(&default),
        "default ingest parallelism {default} must be within 1..=8"
    );
}

async fn write_fixture_snapshot(
    perpetual_db: &Arc<AuthorityPerpetualTables>,
    include_wrapped_tombstone: bool,
) -> Result<
    (
        ObjectStoreConfig,
        ObjectStoreConfig,
        ECMHLiveObjectSetDigest,
    ),
    anyhow::Error,
> {
    let local = temp_dir().join("local_dir");
    let remote = temp_dir().join("remote_dir");
    let local_store_config = ObjectStoreConfig {
        object_store: Some(ObjectStoreType::File),
        directory: Some(local),
        ..Default::default()
    };
    let remote_store_config = ObjectStoreConfig {
        object_store: Some(ObjectStoreType::File),
        directory: Some(remote.clone()),
        ..Default::default()
    };
    let snapshot_writer = StateSnapshotWriterV1::new(
        &local_store_config,
        &remote_store_config,
        FileCompression::Zstd,
        NonZeroUsize::new(1).unwrap(),
    )
    .await?;
    let root_accumulator = ECMHLiveObjectSetDigest::from(
        accumulate_live_object_set(perpetual_db, include_wrapped_tombstone).digest(),
    );
    snapshot_writer
        .write_internal(
            0,
            include_wrapped_tombstone,
            perpetual_db.clone(),
            root_accumulator.clone(),
        )
        .await?;
    Ok((local_store_config, remote_store_config, root_accumulator))
}

fn count_object_partitions(
    remote_store_config: &ObjectStoreConfig,
) -> Result<usize, anyhow::Error> {
    let remote = remote_store_config
        .directory
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("missing fixture directory"))?;
    let epoch_dir = remote.join("epoch_0");
    let mut parts = 0usize;
    for entry in std::fs::read_dir(epoch_dir)? {
        let entry = entry?;
        if entry.path().extension().and_then(|ext| ext.to_str()) == Some("obj") {
            parts += 1;
        }
    }
    Ok(parts)
}

async fn restore_fixture_snapshot(
    remote_store_config: &ObjectStoreConfig,
    ingest_parallelism: usize,
) -> Result<Arc<AuthorityPerpetualTables>, anyhow::Error> {
    let restored_db_path = temp_dir();
    let restored_local = temp_dir().join("local_dir_restore");
    let local_store_restore_config = ObjectStoreConfig {
        object_store: Some(ObjectStoreType::File),
        directory: Some(restored_local),
        ..Default::default()
    };
    let mut snapshot_reader = StateSnapshotReaderV1::new(
        0,
        remote_store_config,
        &local_store_restore_config,
        NonZeroUsize::new(1).unwrap(),
        MultiProgress::new(),
        false, // skip_reset_local_store
        3,     // max_retries
        8,     // legacy num_parallel_chunks
    )
    .await?
    .with_ingest_parallelism(ingest_parallelism);
    let restored_perpetual_db = Arc::new(AuthorityPerpetualTables::open(
        &restored_db_path,
        None,
        None,
    ));
    let (_abort_handle, abort_registration) = AbortHandle::new_pair();
    snapshot_reader
        .read(restored_perpetual_db.clone(), abort_registration, None)
        .await?;
    Ok(restored_perpetual_db)
}

#[tokio::test]
async fn test_parallel_ingest_matches_serial() -> Result<(), anyhow::Error> {
    let db_path = temp_dir();
    let perpetual_db = Arc::new(AuthorityPerpetualTables::open(&db_path, None, None));
    insert_ingest_fixture(&perpetual_db, 1000)?;
    let source_live_count = perpetual_db.iter_live_object_set(true).count() as u64;
    assert_eq!(
        source_live_count, 1000,
        "fixture must have one live object per unique ID including tombstones"
    );

    let (_local_store_config, remote_store_config, root_accumulator) =
        write_fixture_snapshot(&perpetual_db, true).await?;
    let partition_count = count_object_partitions(&remote_store_config)?;
    assert!(
        partition_count >= 3,
        "fixture must span multiple object partitions, got {partition_count}"
    );

    let source_hash = accumulate_live_object_set(&perpetual_db, true);
    for ingest_parallelism in [1usize, 3, 8] {
        let restored_db =
            restore_fixture_snapshot(&remote_store_config, ingest_parallelism).await?;
        let restored_live_count = restored_db.iter_live_object_set(true).count() as u64;
        assert_eq!(
            restored_live_count, source_live_count,
            "live object count mismatch for ingest parallelism {ingest_parallelism}"
        );
        compare_live_objects(&perpetual_db, &restored_db, true)?;
        let restored_hash = accumulate_live_object_set(&restored_db, true);
        assert_eq!(
            restored_hash, source_hash,
            "strict-verify accumulator mismatch for ingest parallelism {ingest_parallelism}"
        );
        let restored_digest = ECMHLiveObjectSetDigest::from(restored_hash.digest());
        assert_eq!(
            restored_digest, root_accumulator,
            "strict-verify digest mismatch for ingest parallelism {ingest_parallelism}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn test_parallel_ingest_propagates_partition_error() -> Result<(), anyhow::Error> {
    let db_path = temp_dir();
    let perpetual_db = Arc::new(AuthorityPerpetualTables::open(&db_path, None, None));
    insert_keys(&perpetual_db, 1000)?;
    let (_local_store_config, remote_store_config, _root_accumulator) =
        write_fixture_snapshot(&perpetual_db, true).await?;

    let remote = remote_store_config
        .directory
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("missing fixture directory"))?;
    let object_file = std::fs::read_dir(remote.join("epoch_0"))?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .find(|path| path.extension().and_then(|ext| ext.to_str()) == Some("obj"))
        .ok_or_else(|| anyhow::anyhow!("fixture has no object partition"))?;
    let mut bytes = std::fs::read(&object_file)?;
    assert!(bytes.len() >= 4, "object file too short: {}", bytes.len());
    bytes[0..4].copy_from_slice(&0u32.to_be_bytes());
    std::fs::write(&object_file, bytes)?;

    let restored_db_path = temp_dir();
    let restored_local = temp_dir().join("local_dir_restore");
    let local_store_restore_config = ObjectStoreConfig {
        object_store: Some(ObjectStoreType::File),
        directory: Some(restored_local),
        ..Default::default()
    };
    let mut snapshot_reader = StateSnapshotReaderV1::new(
        0,
        &remote_store_config,
        &local_store_restore_config,
        NonZeroUsize::new(1).unwrap(),
        MultiProgress::new(),
        false,
        3,
        8,
    )
    .await?
    .with_ingest_parallelism(8);
    let restored_perpetual_db = Arc::new(AuthorityPerpetualTables::open(
        &restored_db_path,
        None,
        None,
    ));
    let (_abort_handle, abort_registration) = AbortHandle::new_pair();
    let error = snapshot_reader
        .read(restored_perpetual_db, abort_registration, None)
        .await
        .expect_err("corrupted object partition must fail the restore");
    let message = format!("{error:#}");
    assert!(
        message.contains("Failed to decode object partition")
            || message.contains("Failed to insert object partition")
            || message.contains("Unexpected magic string in object file"),
        "unexpected partition error: {message}"
    );
    Ok(())
}

#[tokio::test]
async fn test_snapshot_restore_from_archive() -> Result<(), anyhow::Error> {
    let db_path = temp_dir();
    let restored_db_path = temp_dir();
    let local = temp_dir().join("local_dir");
    let remote = temp_dir().join("remote_dir");
    let restored_local = temp_dir().join("local_dir_restore");
    let local_store_config = ObjectStoreConfig {
        object_store: Some(ObjectStoreType::File),
        directory: Some(local),
        ..Default::default()
    };
    let remote_store_config = ObjectStoreConfig {
        object_store: Some(ObjectStoreType::File),
        directory: Some(remote.clone()),
        ..Default::default()
    };

    let snapshot_writer = StateSnapshotWriterV1::new(
        &local_store_config,
        &remote_store_config,
        FileCompression::Zstd,
        NonZeroUsize::new(1).unwrap(),
    )
    .await?;
    let perpetual_db = Arc::new(AuthorityPerpetualTables::open(&db_path, None, None));
    insert_keys(&perpetual_db, 1000)?;
    let root_accumulator =
        ECMHLiveObjectSetDigest::from(accumulate_live_object_set(&perpetual_db, true).digest());
    snapshot_writer
        .write_internal(0, true, perpetual_db.clone(), root_accumulator)
        .await?;

    // Move snapshot to archive
    let remote_path = remote.join("epoch_0");
    let archive_path = remote.join("archive").join("epoch_0");
    std::fs::create_dir_all(archive_path.parent().unwrap())?;
    std::fs::rename(&remote_path, &archive_path)?;

    let local_store_restore_config = ObjectStoreConfig {
        object_store: Some(ObjectStoreType::File),
        directory: Some(restored_local),
        ..Default::default()
    };
    let mut snapshot_reader = StateSnapshotReaderV1::new(
        0,
        &remote_store_config,
        &local_store_restore_config,
        NonZeroUsize::new(1).unwrap(),
        MultiProgress::new(),
        false, // skip_reset_local_store
        3,     // max_retries
        8,     // num_parallel_chunks
    )
    .await?;
    let restored_perpetual_db = Arc::new(AuthorityPerpetualTables::open(
        &restored_db_path,
        None,
        None,
    ));
    let (_abort_handle, abort_registration) = AbortHandle::new_pair();
    snapshot_reader
        .read(restored_perpetual_db.clone(), abort_registration, None)
        .await?;
    compare_live_objects(&perpetual_db, &restored_perpetual_db, true)?;
    Ok(())
}
