// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0
#![allow(dead_code)]

#[cfg(test)]
mod tests;

pub mod reader;
pub mod uploader;
mod writer;

use anyhow::Result;
use fastcrypto::hash::MultisetHash;
use indicatif::MultiProgress;
use indicatif::ProgressBar;
use indicatif::ProgressStyle;
use num_enum::IntoPrimitive;
use num_enum::TryFromPrimitive;
use object_store::path::Path;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use sui_core::authority::authority_store_tables::AuthorityPerpetualTables;
use sui_core::authority::authority_store_tables::LiveObject;
use sui_core::authority::epoch_start_configuration::EpochFlag;
use sui_core::authority::epoch_start_configuration::EpochStartConfiguration;
use sui_core::checkpoints::CheckpointStore;
use sui_core::epoch::committee_store::CommitteeStore;
use sui_core::global_state_hasher::WrappedObject;
use sui_protocol_config::Chain;
use sui_storage::object_store::util::path_to_filesystem;
use sui_storage::{FileCompression, SHA3_BYTES, compute_sha3_checksum};
use sui_types::base_types::ObjectID;
use sui_types::global_state_hash::GlobalStateHash;
use sui_types::messages_checkpoint::ECMHLiveObjectSetDigest;
use sui_types::sui_system_state::SuiSystemStateTrait;
use sui_types::sui_system_state::epoch_start_sui_system_state::EpochStartSystemStateTrait;
use sui_types::sui_system_state::get_sui_system_state;
use tokio::time::Instant;

/// The following describes the format of an object file (*.obj) used for persisting live sui objects.
/// The maximum size per .obj file is 128MB. State snapshot will be taken at the end of every epoch.
/// Live object set is split into and stored across multiple hash buckets. The hashing function used
/// for bucketing objects is the same as the one used to build the accumulator tree for computing
/// state root hash. Buckets are further subdivided into partitions. A partition is a smallest storage
/// unit which holds a subset of objects in one bucket. Each partition is a single *.obj file where
/// objects are appended to in an append-only fashion. A new partition is created once the size of
/// current one reaches the max size i.e. 128MB. Partitions allow a single hash bucket to be consumed
/// in parallel. Partition files are optionally compressed with the zstd compression format. Partition
/// filenames follows the format <bucket_number>_<partition_number>.obj. Object references for hash
/// There is one single ref file per hash bucket. Object references are written in an append-only manner
/// as well. Finally, the MANIFEST file contains per file metadata of every file in the snapshot directory.
/// current one reaches the max size i.e. 64MB. Partitions allow a single hash bucket to be consumed
/// in parallel. Partition files are compressed with the zstd compression format.
/// State Snapshot Directory Layout
///  - snapshot/
///     - epoch_0/
///        - 1_1.obj
///        - 1_2.obj
///        - 1_3.obj
///        - 2_1.obj
///        - ...
///        - 1000_1.obj
///        - REFERENCE-1
///        - REFERENCE-2
///        - ...
///        - REFERENCE-1000
///        - MANIFEST
///     - epoch_1/
///       - 1_1.obj
///       - ...
///
/// Object File Disk Format
///┌──────────────────────────────┐
///│  magic(0x00B7EC75) <4 byte>  │
///├──────────────────────────────┤
///│ ┌──────────────────────────┐ │
///│ │         Object 1         │ │
///│ ├──────────────────────────┤ │
///│ │          ...             │ │
///│ ├──────────────────────────┤ │
///│ │         Object N         │ │
///│ └──────────────────────────┘ │
///└──────────────────────────────┘
/// Object
///┌───────────────┬───────────────────┬──────────────┐
///│ len <uvarint> │ encoding <1 byte> │ data <bytes> │
///└───────────────┴───────────────────┴──────────────┘
///
/// REFERENCE File Disk Format
///┌──────────────────────────────┐
///│  magic(0x5EFE5E11) <4 byte>  │
///├──────────────────────────────┤
///│ ┌──────────────────────────┐ │
///│ │         ObjectRef 1      │ │
///│ ├──────────────────────────┤ │
///│ │          ...             │ │
///│ ├──────────────────────────┤ │
///│ │         ObjectRef N      │ │
///│ └──────────────────────────┘ │
///└──────────────────────────────┘
/// ObjectRef (ObjectID, SequenceNumber, ObjectDigest)
///┌───────────────┬───────────────────┬──────────────┐
///│         data (<(address_len + 8 + 32) bytes>)    │
///└───────────────┴───────────────────┴──────────────┘
///
/// MANIFEST File Disk Format
///┌──────────────────────────────┐
///│  magic(0x00C0FFEE) <4 byte>  │
///├──────────────────────────────┤
///│   serialized manifest        │
///├──────────────────────────────┤
///│      sha3 <32 bytes>         │
///└──────────────────────────────┘
const OBJECT_FILE_MAGIC: u32 = 0x00B7EC75;
const REFERENCE_FILE_MAGIC: u32 = 0xDEADBEEF;
const MANIFEST_FILE_MAGIC: u32 = 0x00C0FFEE;
const MAGIC_BYTES: usize = 4;
const SNAPSHOT_VERSION_BYTES: usize = 1;
const ADDRESS_LENGTH_BYTES: usize = 8;
const PADDING_BYTES: usize = 3;
const MANIFEST_FILE_HEADER_BYTES: usize =
    MAGIC_BYTES + SNAPSHOT_VERSION_BYTES + ADDRESS_LENGTH_BYTES + PADDING_BYTES;
#[cfg(not(test))]
const FILE_MAX_BYTES: usize = 128 * 1024 * 1024;
// Keep unit-test snapshots multi-partition so the parallel ingest path is
// exercised without materializing hundreds of MiB of fixture data.
#[cfg(test)]
const FILE_MAX_BYTES: usize = 8 * 1024;
const OBJECT_ID_BYTES: usize = ObjectID::LENGTH;
const SEQUENCE_NUM_BYTES: usize = 8;
const OBJECT_DIGEST_BYTES: usize = 32;
const OBJECT_REF_BYTES: usize = OBJECT_ID_BYTES + SEQUENCE_NUM_BYTES + OBJECT_DIGEST_BYTES;
const FILE_TYPE_BYTES: usize = 1;
const BUCKET_BYTES: usize = 4;
const BUCKET_PARTITION_BYTES: usize = 4;
const COMPRESSION_TYPE_BYTES: usize = 1;
const FILE_METADATA_BYTES: usize =
    FILE_TYPE_BYTES + BUCKET_BYTES + BUCKET_PARTITION_BYTES + COMPRESSION_TYPE_BYTES + SHA3_BYTES;

#[derive(
    Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize, TryFromPrimitive, IntoPrimitive,
)]
#[repr(u8)]
pub enum FileType {
    Object = 0,
    Reference,
}

#[derive(Debug, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct FileMetadata {
    pub file_type: FileType,
    pub bucket_num: u32,
    pub part_num: u32,
    pub file_compression: FileCompression,
    pub sha3_digest: [u8; 32],
}

impl FileMetadata {
    pub fn file_path(&self, dir_path: &Path) -> Path {
        match self.file_type {
            FileType::Object => {
                dir_path.child(&*format!("{}_{}.obj", self.bucket_num, self.part_num))
            }
            FileType::Reference => {
                dir_path.child(&*format!("{}_{}.ref", self.bucket_num, self.part_num))
            }
        }
    }
    pub fn local_file_path(&self, root_path: &std::path::Path, dir_path: &Path) -> Result<PathBuf> {
        path_to_filesystem(root_path.to_path_buf(), &self.file_path(dir_path))
    }
}

#[derive(Debug, Serialize, Deserialize, Eq, PartialEq)]
pub struct ManifestV1 {
    pub snapshot_version: u8,
    pub address_length: u64,
    pub file_metadata: Vec<FileMetadata>,
    pub epoch: u64,
}

#[derive(Debug, Serialize, Deserialize, Eq, PartialEq)]
pub enum Manifest {
    V1(ManifestV1),
}

impl Manifest {
    pub fn snapshot_version(&self) -> u8 {
        match self {
            Self::V1(manifest) => manifest.snapshot_version,
        }
    }
    pub fn address_length(&self) -> u64 {
        match self {
            Self::V1(manifest) => manifest.address_length,
        }
    }
    pub fn file_metadata(&self) -> &Vec<FileMetadata> {
        match self {
            Self::V1(manifest) => &manifest.file_metadata,
        }
    }
    pub fn epoch(&self) -> u64 {
        match self {
            Self::V1(manifest) => manifest.epoch,
        }
    }
}

pub fn create_file_metadata(
    file_path: &std::path::Path,
    file_compression: FileCompression,
    file_type: FileType,
    bucket_num: u32,
    part_num: u32,
) -> Result<FileMetadata> {
    file_compression.compress(file_path)?;
    let sha3_digest = compute_sha3_checksum(file_path)?;
    let file_metadata = FileMetadata {
        file_type,
        bucket_num,
        part_num,
        file_compression,
        sha3_digest,
    };
    Ok(file_metadata)
}

pub async fn setup_db_state(
    epoch: u64,
    accumulator: GlobalStateHash,
    perpetual_db: Arc<AuthorityPerpetualTables>,
    checkpoint_store: Arc<CheckpointStore>,
    committee_store: Arc<CommitteeStore>,
    chain: Chain,
    verify: bool,
    verify_threads: usize,
    num_live_objects: u64,
    m: MultiProgress,
) -> Result<()> {
    // This function should be called once state accumulator based hash verification
    // is complete and live object set state is downloaded to local store
    let system_state_object = get_sui_system_state(&perpetual_db)?;
    let new_epoch_start_state = system_state_object.into_epoch_start_state();
    let next_epoch_committee = new_epoch_start_state.get_sui_committee();
    let root_digest: ECMHLiveObjectSetDigest = accumulator.digest().into();
    let last_checkpoint = checkpoint_store
        .get_epoch_last_checkpoint(epoch)
        .expect("Error loading last checkpoint for current epoch")
        .expect("Could not load last checkpoint for current epoch");
    let flags = EpochFlag::default_for_no_config();
    let epoch_start_configuration = EpochStartConfiguration::new(
        new_epoch_start_state,
        *last_checkpoint.digest(),
        &perpetual_db,
        flags,
    )
    .unwrap();
    perpetual_db.set_epoch_start_configuration(&epoch_start_configuration)?;
    perpetual_db.insert_root_state_hash(epoch, last_checkpoint.sequence_number, accumulator)?;
    perpetual_db.set_highest_pruned_checkpoint_without_wb(last_checkpoint.sequence_number)?;
    committee_store.insert_new_committee(&next_epoch_committee)?;
    checkpoint_store.update_highest_executed_checkpoint(&last_checkpoint)?;

    if verify {
        let simplified_unwrap_then_delete = match (chain, epoch) {
            (Chain::Mainnet, ep) if ep >= 87 => true,
            (Chain::Mainnet, ep) if ep < 87 => false,
            (Chain::Testnet, ep) if ep >= 50 => true,
            (Chain::Testnet, ep) if ep < 50 => false,
            _ => panic!("Unsupported chain"),
        };
        let include_tombstones = !simplified_unwrap_then_delete;
        let local_digest = ECMHLiveObjectSetDigest::from(
            accumulate_live_object_set_parallel(
                perpetual_db.clone(),
                include_tombstones,
                verify_threads,
                m.clone(),
                num_live_objects,
            )
            .await?
            .digest(),
        );
        assert_eq!(
            root_digest, local_digest,
            "End of epoch {} root state digest {} does not match \
                local root state hash {} after restoring db from formal snapshot",
            epoch, root_digest.digest, local_digest.digest,
        );
        println!("DB live object state verification completed successfully!");
    }

    Ok(())
}

/// Bits of the first `ObjectID` byte used to choose a strict-verification shard.
const SHARD_BITS: u32 = 5;

/// Total number of disjoint object-ID ranges verified in parallel.
const SHARDS: u32 = 1 << SHARD_BITS;

/// Bit shift placing the shard id in the high bits of the first `ObjectID` byte.
const SHARD_PREFIX_SHIFT: u32 = 8 - SHARD_BITS;

/// Upper bound on the default strict-verification worker count.
const DEFAULT_MAX_VERIFY_THREADS: usize = 16;

/// Upper bound on the default formal-snapshot ingest partition worker count.
const DEFAULT_MAX_INGEST_PARALLELISM: usize = 8;

/// Objects between per-shard progress lines during strict verification.
const SHARD_PROGRESS_INTERVAL: u64 = 1_000_000;

/// Objects between cancellation checks inside each strict-verification worker.
const WORKER_CANCEL_CHECK_INTERVAL: u64 = 1024;

/// Resolve the strict-verification worker count.
///
/// Returns `min(16, available cores)` capped at the shard count when `requested`
/// is `None`, and clamps an explicit request to `1..=SHARDS`.
pub fn resolve_verify_threads(requested: Option<usize>) -> usize {
    let max_shards = SHARDS as usize;
    match requested {
        Some(threads) => threads.clamp(1, max_shards),
        None => std::thread::available_parallelism()
            .map(|cores| cores.get())
            .unwrap_or(1)
            .min(DEFAULT_MAX_VERIFY_THREADS)
            .min(max_shards),
    }
}

/// Resolve the number of partitions decoded, checksummed and inserted concurrently.
///
/// Defaults to `min(8, available cores / 2)` (at least 1), and clamps an
/// explicit request to at least 1.
pub fn resolve_ingest_parallelism(requested: Option<usize>) -> usize {
    match requested {
        Some(partitions) => partitions.max(1),
        None => {
            let cores = std::thread::available_parallelism()
                .map(|cores| cores.get())
                .unwrap_or(1);
            (cores / 2).clamp(1, DEFAULT_MAX_INGEST_PARALLELISM)
        }
    }
}

/// Inclusive `[start, end]` `ObjectID` range covered by `shard_id`.
fn shard_range(shard_id: u32) -> (ObjectID, ObjectID) {
    let prefix = (shard_id as u8) << SHARD_PREFIX_SHIFT;
    let mut start = [0u8; ObjectID::LENGTH];
    start[0] = prefix;
    let mut end = [0xffu8; ObjectID::LENGTH];
    end[0] = prefix | ((1 << SHARD_PREFIX_SHIFT) - 1);
    (ObjectID::new(start), ObjectID::new(end))
}

/// Insert one live object into `acc`, returning an error instead of panicking.
fn accumulate_live_object(acc: &mut GlobalStateHash, live_object: LiveObject) -> Result<()> {
    match live_object {
        LiveObject::Normal(object) => {
            acc.insert(object.compute_object_reference().2);
        }
        LiveObject::Wrapped(key) => {
            let bytes = bcs::to_bytes(&WrappedObject::new(key.0, key.1))
                .map_err(|error| anyhow::anyhow!("Failed to serialize WrappedObject: {error}"))?;
            acc.insert(bytes);
        }
    }
    Ok(())
}

/// Verify one shard range on the current blocking thread, printing per-shard
/// progress lines and returning the shard's accumulator.
fn accumulate_verify_worker(
    perpetual_db: Arc<AuthorityPerpetualTables>,
    include_tombstones: bool,
    worker_index: usize,
    num_threads: usize,
    accum_counter: Arc<AtomicU64>,
    cancel: Arc<AtomicBool>,
) -> Result<GlobalStateHash> {
    let mut worker_acc = GlobalStateHash::default();
    for shard_id in (worker_index..SHARDS as usize).step_by(num_threads) {
        if cancel.load(Ordering::Relaxed) {
            return Err(anyhow::anyhow!("strict verification cancelled"));
        }
        let shard_start = std::time::Instant::now();
        let (start_id, end_id) = shard_range(shard_id as u32);
        let mut shard_acc = GlobalStateHash::default();
        let mut objects = 0u64;
        let mut last_reported = 0u64;
        let iter = perpetual_db.range_iter_live_object_set(
            Some(start_id),
            Some(end_id),
            include_tombstones,
        );
        for live_object in iter {
            if objects.is_multiple_of(WORKER_CANCEL_CHECK_INTERVAL)
                && cancel.load(Ordering::Relaxed)
            {
                return Err(anyhow::anyhow!("strict verification cancelled"));
            }
            accumulate_live_object(&mut shard_acc, live_object)?;
            objects += 1;
            if objects - last_reported >= SHARD_PROGRESS_INTERVAL {
                last_reported = objects;
                println!(
                    "PHASE_VERIFY shard={} objects={} elapsed_s={:.1}",
                    shard_id,
                    objects,
                    shard_start.elapsed().as_secs_f64()
                );
            }
            accum_counter.fetch_add(1, Ordering::Relaxed);
        }
        if cancel.load(Ordering::Relaxed) {
            return Err(anyhow::anyhow!("strict verification cancelled"));
        }
        if objects != last_reported || objects == 0 {
            println!(
                "PHASE_VERIFY shard={} objects={} elapsed_s={:.1}",
                shard_id,
                objects,
                shard_start.elapsed().as_secs_f64()
            );
        }
        worker_acc.union(&shard_acc);
    }
    Ok(worker_acc)
}

/// Finishes the progress monitor on success and cancels workers plus aborts
/// the monitor if the verification future is dropped early.
struct VerifyProgressGuard {
    progress_bar: ProgressBar,
    monitor: Option<tokio::task::JoinHandle<()>>,
    cancel: Arc<AtomicBool>,
}

impl VerifyProgressGuard {
    async fn finish(mut self) -> Result<()> {
        self.progress_bar
            .finish_with_message("DB live object accumulation completed");
        let Some(monitor) = self.monitor.take() else {
            return Err(anyhow::anyhow!(
                "strict verification progress monitor already finished"
            ));
        };
        monitor.await.map_err(|error| {
            anyhow::anyhow!("Failed to join live object accumulation progress monitor: {error}")
        })
    }
}

impl Drop for VerifyProgressGuard {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Relaxed);
        if let Some(monitor) = self.monitor.take() {
            monitor.abort();
        }
        if !self.progress_bar.is_finished() {
            self.progress_bar
                .finish_with_message("DB live object accumulation cancelled");
        }
    }
}

/// Accumulate the live object set over disjoint object-ID shards in parallel.
///
/// Each shard builds its own [`GlobalStateHash`] on a blocking thread; the
/// per-shard hashes are combined with `union`, which is order-independent for
/// the ECMH accumulator. At most `num_threads` shards are processed at once,
/// and any shard failure fails the verification.
pub async fn accumulate_live_object_set_parallel(
    perpetual_db: Arc<AuthorityPerpetualTables>,
    include_tombstones: bool,
    num_threads: usize,
    m: MultiProgress,
    num_live_objects: u64,
) -> Result<GlobalStateHash> {
    let num_threads = resolve_verify_threads(Some(num_threads));
    let start_instant = std::time::Instant::now();
    println!(
        "PHASE_VERIFY start shards={} threads={}",
        SHARDS, num_threads
    );
    // Monitor progress of live object accumulation
    let accum_progress_bar = m.add(
        ProgressBar::new(num_live_objects).with_style(
            ProgressStyle::with_template("[{elapsed_precise}] {wide_bar} {pos}/{len} ({msg})")
                .map_err(|error| anyhow::anyhow!("invalid progress bar template: {error}"))?,
        ),
    );
    let cancel = Arc::new(AtomicBool::new(false));
    let accum_counter = Arc::new(AtomicU64::new(0));
    let cloned_accum_counter = accum_counter.clone();
    let cloned_progress_bar = accum_progress_bar.clone();
    let cloned_cancel = cancel.clone();
    let monitor = tokio::spawn(async move {
        let a_instant = Instant::now();
        loop {
            if cloned_cancel.load(Ordering::Relaxed) || cloned_progress_bar.is_finished() {
                break;
            }
            let num_accumulated = cloned_accum_counter.load(Ordering::Relaxed);
            assert!(
                num_accumulated <= num_live_objects,
                "Accumulated more objects (at least {num_accumulated}) than expected ({num_live_objects})"
            );
            let accumulations_per_sec = num_accumulated as f64 / a_instant.elapsed().as_secs_f64();
            cloned_progress_bar.set_position(num_accumulated);
            cloned_progress_bar.set_message(format!(
                "DB live obj accumulations per sec: {}",
                accumulations_per_sec
            ));
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
    let guard = VerifyProgressGuard {
        progress_bar: accum_progress_bar,
        monitor: Some(monitor),
        cancel: cancel.clone(),
    };

    let mut handles = Vec::with_capacity(num_threads);
    for worker_index in 0..num_threads {
        let perpetual_db = perpetual_db.clone();
        let accum_counter = accum_counter.clone();
        let cancel = cancel.clone();
        handles.push(tokio::task::spawn_blocking(move || {
            accumulate_verify_worker(
                perpetual_db,
                include_tombstones,
                worker_index,
                num_threads,
                accum_counter,
                cancel,
            )
        }));
    }

    let mut acc = GlobalStateHash::default();
    let mut first_error: Option<anyhow::Error> = None;
    for handle in handles {
        match handle.await {
            Ok(Ok(worker_acc)) => acc.union(&worker_acc),
            Ok(Err(error)) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(anyhow::anyhow!(
                        "strict verification shard task failed: {error}"
                    ));
                }
            }
        }
    }
    let monitor_result = guard.finish().await;
    let total_objects = accum_counter.load(Ordering::Relaxed);
    let elapsed_s = start_instant.elapsed().as_secs_f64();
    if let Err(error) = monitor_result
        && first_error.is_none()
    {
        first_error = Some(error);
    }
    if let Some(error) = first_error {
        println!(
            "PHASE_VERIFY failed objects={} elapsed_s={:.1} error={error}",
            total_objects, elapsed_s
        );
        return Err(error);
    }
    println!(
        "PHASE_VERIFY done objects={} elapsed_s={:.1}",
        total_objects, elapsed_s
    );
    Ok(acc)
}

pub async fn accumulate_live_object_iter(
    iter: Box<dyn Iterator<Item = LiveObject> + '_>,
    m: MultiProgress,
    num_live_objects: u64,
) -> GlobalStateHash {
    // Monitor progress of live object accumulation
    let accum_progress_bar = m.add(ProgressBar::new(num_live_objects).with_style(
        ProgressStyle::with_template("[{elapsed_precise}] {wide_bar} {pos}/{len} ({msg})").unwrap(),
    ));
    let accum_counter = Arc::new(AtomicU64::new(0));
    let cloned_accum_counter = accum_counter.clone();
    let cloned_progress_bar = accum_progress_bar.clone();
    let handle = tokio::spawn(async move {
        let a_instant = Instant::now();
        loop {
            if cloned_progress_bar.is_finished() {
                break;
            }
            let num_accumulated = cloned_accum_counter.load(Ordering::Relaxed);
            assert!(
                num_accumulated <= num_live_objects,
                "Accumulated more objects (at least {num_accumulated}) than expected ({num_live_objects})"
            );
            let accumulations_per_sec = num_accumulated as f64 / a_instant.elapsed().as_secs_f64();
            cloned_progress_bar.set_position(num_accumulated);
            cloned_progress_bar.set_message(format!(
                "DB live obj accumulations per sec: {}",
                accumulations_per_sec
            ));
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });

    // Accumulate live objects
    let mut acc = GlobalStateHash::default();
    for live_object in iter {
        match live_object {
            LiveObject::Normal(object) => {
                acc.insert(object.compute_object_reference().2);
            }
            LiveObject::Wrapped(key) => {
                acc.insert(
                    bcs::to_bytes(&WrappedObject::new(key.0, key.1))
                        .expect("Failed to serialize WrappedObject"),
                );
            }
        }
        accum_counter.fetch_add(1, Ordering::Relaxed);
    }
    accum_progress_bar.finish_with_message("DB live object accumulation completed");
    handle
        .await
        .expect("Failed to join live object accumulation progress monitor");
    acc
}
