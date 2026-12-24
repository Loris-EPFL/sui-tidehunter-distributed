// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

pub(crate) mod causal_order;
pub mod checkpoint_executor;
mod checkpoint_output;
mod control_cache;
mod locally_built_checkpoints;
mod metrics;

use crate::accumulators::{self, AccumulatorSettlementTxBuilder};
use crate::authority::AuthorityState;
use crate::authority_client::{AuthorityAPI, make_network_authority_clients_with_network_config};
use crate::checkpoints::causal_order::CausalOrder;
use crate::checkpoints::checkpoint_output::CertifiedCheckpointOutput;
pub use crate::checkpoints::checkpoint_output::{
    CheckpointOutput, LogCheckpointOutput, SendCheckpointToStateSync, SubmitCheckpointToConsensus,
};
pub use crate::checkpoints::locally_built_checkpoints::{
    LocallyBuiltCheckpointPublisher, LocallyExecutedTransactionPublisher,
};
pub use crate::checkpoints::metrics::CheckpointMetrics;
use crate::consensus_manager::ReplayWaiter;
use crate::execution_cache::TransactionCacheRead;

use crate::global_state_hasher::GlobalStateHasher;
use crate::stake_aggregator::{InsertResult, MultiStakeAggregator};
use consensus_core::CommitRef;
use diffy::create_patch;
use itertools::Itertools;
use mysten_common::ZipDebugEqIteratorExt;
use mysten_common::random::get_rng;
use mysten_common::sync::notify_read::{CHECKPOINT_BUILDER_NOTIFY_READ_TASK_NAME, NotifyRead};
use mysten_common::{assert_reachable, debug_fatal, fatal, in_antithesis};
use mysten_metrics::{MonitoredFutureExt, monitored_scope, spawn_monitored_task};
use parking_lot::Mutex;
use pin_project_lite::pin_project;
use serde::{Deserialize, Serialize};
#[cfg(msim)]
use sui_macros::fail_point_arg;
use sui_network::default_mysten_network_config;
use sui_types::accumulator_metadata;
use sui_types::base_types::{ConciseableName, SequenceNumber};
use sui_types::execution::ExecutionTimeObservationKey;
use sui_types::messages_checkpoint::{
    CheckpointArtifacts, CheckpointCommitment, VersionedFullCheckpointContents,
};
use sui_types::sui_system_state::epoch_start_sui_system_state::EpochStartSystemStateTrait;
use tokio::sync::{mpsc, watch};
#[cfg(not(tidehunter))]
use typed_store::rocks::{DBOptions, ReadWriteOptions, default_db_options};

use crate::authority::authority_per_epoch_store::AuthorityPerEpochStore;
use crate::authority::authority_store_pruner::PrunerWatermarks;
use crate::consensus_handler::SequencedConsensusTransactionKey;
use rand::seq::SliceRandom;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::future::Future;
use std::io::Write;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};
use sui_protocol_config::ProtocolVersion;
use sui_types::base_types::{AuthorityName, EpochId, TransactionDigest};
use sui_types::committee::StakeUnit;
use sui_types::crypto::AuthorityStrongQuorumSignInfo;
use sui_types::digests::{
    CheckpointContentsDigest, CheckpointDigest, Digest, TransactionEffectsDigest,
};
use sui_types::effects::{TransactionEffects, TransactionEffectsAPI};
use sui_types::error::{SuiErrorKind, SuiResult};
use sui_types::gas::GasCostSummary;
use sui_types::message_envelope::Message;
use sui_types::messages_checkpoint::{
    CertifiedCheckpointSummary, CheckpointContents, CheckpointResponseV2, CheckpointSequenceNumber,
    CheckpointSignatureMessage, CheckpointSummary, CheckpointSummaryResponse, CheckpointTimestamp,
    EndOfEpochData, FullCheckpointContents, TrustedCheckpoint, VerifiedCheckpoint,
    VerifiedCheckpointContents,
};
use sui_types::messages_checkpoint::{CheckpointRequestV2, SignedCheckpointSummary};
use sui_types::messages_consensus::ConsensusTransactionKey;
use sui_types::signature::GenericSignature;
use sui_types::sui_system_state::{SuiSystemState, SuiSystemStateTrait};
use sui_types::transaction::{
    TransactionDataAPI, TransactionKey, TransactionKind, VerifiedTransaction,
};
use tokio::sync::Notify;
use tracing::{debug, error, info, instrument, trace, warn};
use typed_store::DBMapUtils;
use typed_store::Map;
use typed_store::{
    TypedStoreError,
    rocks::{DBBatch, DBMap, MetricConf},
};

const TRANSACTION_FORK_DETECTED_KEY: u8 = 0;
const CHECKPOINT_FORK_DETECTED_KEY: u8 = 0;

pub type CheckpointHeight = u64;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TransactionForkInfo {
    pub tx_digest: TransactionDigest,
    pub expected_effects_digest: TransactionEffectsDigest,
    pub actual_effects_digest: TransactionEffectsDigest,
    /// Sequence of the certified checkpoint whose contents supplied `expected_effects_digest`,
    /// when the fork was detected while executing a synced checkpoint. None when the
    /// expectation came from a non-certified source (e.g. this validator's own previously
    /// signed effects), in which case automatic recovery is never allowed: nothing proves the
    /// network certified the outcome.
    pub certified_checkpoint_seq: Option<CheckpointSequenceNumber>,
    /// The binary version that produced the fork (the node sets the store's version at startup,
    /// before any fork can be recorded). Automatic recovery refuses to clear a marker carrying
    /// the currently running version: re-deriving with the binary that forked would
    /// deterministically fork again, so the node hangs until a corrected binary is deployed.
    pub binary_version: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CheckpointForkInfo {
    pub checkpoint_seq: CheckpointSequenceNumber,
    /// Digest of the locally computed checkpoint that diverged.
    pub checkpoint_digest: CheckpointDigest,
    /// Digest of the certified checkpoint the local one diverged from, when the fork was
    /// detected against a certified checkpoint. None when the builder re-derived a previously
    /// computed sequence with a different result (e.g. after a binary upgrade): nothing proves
    /// the network certified this sequence, so automatic recovery is never allowed.
    pub certified_checkpoint_digest: Option<CheckpointDigest>,
    /// See [`TransactionForkInfo::binary_version`].
    pub binary_version: String,
}

pub struct EpochStats {
    pub checkpoint_count: u64,
    pub transaction_count: u64,
    pub total_gas_reward: u64,
}

#[derive(Clone, Debug)]
pub struct PendingCheckpointInfo {
    pub timestamp_ms: CheckpointTimestamp,
    pub last_of_epoch: bool,
    pub checkpoint_height: CheckpointHeight,
    // Consensus commit ref and rejected transactions digest which corresponds to this checkpoint.
    pub consensus_commit_ref: CommitRef,
    pub rejected_transactions_digest: Digest,
    // Pre-assigned checkpoint sequence number from consensus handler.
    pub checkpoint_seq: CheckpointSequenceNumber,
}

#[derive(Clone, Debug, Default)]
pub struct CheckpointRoots {
    pub tx_roots: Vec<TransactionKey>,
    pub settlement_root: Option<TransactionKey>,
    pub height: CheckpointHeight,
}

/// Consensus commits are merged and split into PendingCheckpoints in ConsensusHandler.
/// Each CheckpointRoots represents a group of transactions settled together.
#[derive(Clone, Debug)]
pub struct PendingCheckpoint {
    pub roots: Vec<CheckpointRoots>,
    pub details: PendingCheckpointInfo,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BuilderCheckpointSummary {
    pub summary: CheckpointSummary,
    // Height at which this checkpoint summary was built. None for genesis checkpoint
    pub checkpoint_height: Option<CheckpointHeight>,
    // Always 0: each height now maps to exactly one checkpoint. Kept for DB format
    // compatibility; old rows may contain nonzero values from builder-side splitting.
    pub position_in_commit: usize,
}

#[derive(DBMapUtils)]
#[cfg_attr(tidehunter, tidehunter)]
pub struct CheckpointStoreTables {
    /// Maps checkpoint contents digest to checkpoint contents
    pub(crate) checkpoint_content: DBMap<CheckpointContentsDigest, CheckpointContents>,

    /// Maps checkpoint contents digest to checkpoint sequence number
    pub(crate) checkpoint_sequence_by_contents_digest:
        DBMap<CheckpointContentsDigest, CheckpointSequenceNumber>,

    /// Stores entire checkpoint contents from state sync, indexed by sequence number, for
    /// efficient reads of full checkpoints. Entries from this table are deleted after state
    /// accumulation has completed.
    #[default_options_override_fn = "full_checkpoint_content_table_default_config"]
    // TODO: Once the switch to `full_checkpoint_content_v2` is fully active on mainnet,
    // deprecate this table (and remove when possible).
    full_checkpoint_content: DBMap<CheckpointSequenceNumber, FullCheckpointContents>,

    /// Stores certified checkpoints
    pub(crate) certified_checkpoints: DBMap<CheckpointSequenceNumber, TrustedCheckpoint>,
    /// Map from checkpoint digest to certified checkpoint
    checkpoint_by_digest: DBMap<CheckpointDigest, TrustedCheckpoint>,

    /// Store locally computed checkpoint summaries so that we can detect forks and log useful
    /// information. Can be pruned as soon as we verify that we are in agreement with the latest
    /// certified checkpoint.
    pub(crate) locally_computed_checkpoints: DBMap<CheckpointSequenceNumber, CheckpointSummary>,

    /// A map from epoch ID to the sequence number of the last checkpoint in that epoch.
    epoch_last_checkpoint_map: DBMap<EpochId, CheckpointSequenceNumber>,

    /// Watermarks used to determine the highest verified, fully synced, and
    /// fully executed checkpoints
    watermarks: DBMap<CheckpointWatermark, (CheckpointSequenceNumber, CheckpointDigest)>,

    /// Stores transaction fork detection information, including the certified checkpoint (if
    /// any) that supplied the expected effects digest and the binary version that forked.
    /// Automatic fork recovery is gated on both: it may only proceed once the network has
    /// certified the forked outcome, and only under a different binary version.
    pub(crate) transaction_fork_detected_v2: DBMap<u8, TransactionForkInfo>,
    #[default_options_override_fn = "full_checkpoint_content_table_default_config"]
    full_checkpoint_content_v2: DBMap<CheckpointSequenceNumber, VersionedFullCheckpointContents>,

    /// Stores checkpoint fork detection information, including the binary version that forked.
    pub(crate) checkpoint_fork_detected: DBMap<u8, CheckpointForkInfo>,
}

#[cfg(not(tidehunter))]
fn full_checkpoint_content_table_default_config() -> DBOptions {
    DBOptions {
        options: default_db_options().options,
        // We have seen potential data corruption issues in this table after forced shutdowns
        // so we enable value hash logging to help with debugging.
        // TODO: remove this once we have a better understanding of the root cause.
        rw_options: ReadWriteOptions::default().set_log_value_hash(true),
    }
}

impl CheckpointStoreTables {
    #[cfg(not(tidehunter))]
    pub fn new(path: &Path, metric_name: &'static str, _: Arc<PrunerWatermarks>) -> Self {
        Self::open_tables_read_write(path.to_path_buf(), MetricConf::new(metric_name), None, None)
    }

    #[cfg(tidehunter)]
    pub fn new(
        path: &Path,
        metric_name: &'static str,
        pruner_watermarks: Arc<PrunerWatermarks>,
    ) -> Self {
        tracing::warn!("Checkpoint DB using tidehunter");
        use crate::authority::authority_store_pruner::apply_relocation_filter;
        use typed_store::tidehunter_util::{
            Decision, KeySpaceConfig, KeyType, ThConfig, default_cells_per_mutex,
            default_max_dirty_keys, default_mutex_count, default_value_cache_size,
        };
        let mutexes = default_mutex_count();
        let u64_sequence_key = KeyType::from_prefix_bits(6 * 8);
        let override_dirty_keys_config = KeySpaceConfig::new()
            .with_max_dirty_keys(16 * default_max_dirty_keys())
            .with_value_cache_size(default_value_cache_size());
        let config_u64 = ThConfig::new_with_config(
            8,
            mutexes,
            u64_sequence_key,
            override_dirty_keys_config.clone(),
        );
        let digest_config = ThConfig::new_with_rm_prefix(
            32,
            mutexes,
            KeyType::uniform(default_cells_per_mutex()),
            KeySpaceConfig::default(),
            vec![0, 0, 0, 0, 0, 0, 0, 32],
        );
        let watermarks_config = KeySpaceConfig::new()
            .with_value_cache_size(10)
            .disable_unload();
        let lru_config = KeySpaceConfig::new().with_value_cache_size(100);
        let configs = vec![
            (
                "checkpoint_content",
                digest_config.clone().with_config(
                    KeySpaceConfig::new().with_relocation_filter(|_, _| Decision::Remove),
                ),
            ),
            (
                "checkpoint_sequence_by_contents_digest",
                digest_config.clone().with_config(apply_relocation_filter(
                    KeySpaceConfig::default(),
                    pruner_watermarks.checkpoint_id.clone(),
                    |sequence_number: CheckpointSequenceNumber| sequence_number,
                    false,
                )),
            ),
            (
                "full_checkpoint_content",
                config_u64.clone().with_config(apply_relocation_filter(
                    override_dirty_keys_config.clone(),
                    pruner_watermarks.checkpoint_id.clone(),
                    |sequence_number: CheckpointSequenceNumber| sequence_number,
                    true,
                )),
            ),
            ("certified_checkpoints", config_u64.clone()),
            (
                "checkpoint_by_digest",
                digest_config.clone().with_config(apply_relocation_filter(
                    lru_config,
                    pruner_watermarks.epoch_id.clone(),
                    |checkpoint: TrustedCheckpoint| checkpoint.inner().epoch,
                    false,
                )),
            ),
            (
                "locally_computed_checkpoints",
                config_u64.clone().with_config(apply_relocation_filter(
                    override_dirty_keys_config.clone(),
                    pruner_watermarks.checkpoint_id.clone(),
                    |checkpoint_id: CheckpointSequenceNumber| checkpoint_id,
                    true,
                )),
            ),
            ("epoch_last_checkpoint_map", config_u64.clone()),
            (
                "watermarks",
                ThConfig::new_with_config(4, 1, KeyType::uniform(1), watermarks_config.clone()),
            ),
            (
                "transaction_fork_detected_v2",
                ThConfig::new_with_config(
                    1,
                    1,
                    KeyType::uniform(1),
                    watermarks_config
                        .clone()
                        .with_relocation_filter(|_, _| Decision::Remove),
                ),
            ),
            (
                "checkpoint_fork_detected",
                ThConfig::new_with_config(
                    1,
                    1,
                    KeyType::uniform(1),
                    watermarks_config.with_relocation_filter(|_, _| Decision::Remove),
                ),
            ),
            (
                "full_checkpoint_content_v2",
                config_u64.clone().with_config(apply_relocation_filter(
                    override_dirty_keys_config.clone(),
                    pruner_watermarks.checkpoint_id.clone(),
                    |sequence_number: CheckpointSequenceNumber| sequence_number,
                    true,
                )),
            ),
        ];
        Self::open_tables_read_write(
            path.to_path_buf(),
            MetricConf::new(metric_name),
            configs
                .into_iter()
                .map(|(cf, config)| (cf.to_string(), config))
                .collect(),
        )
    }

    #[cfg(not(tidehunter))]
    pub fn open_readonly(path: &Path) -> CheckpointStoreTablesReadOnly {
        Self::get_read_only_handle(
            path.to_path_buf(),
            None,
            None,
            MetricConf::new("checkpoint_readonly"),
        )
    }

    #[cfg(tidehunter)]
    pub fn open_readonly(path: &Path) -> Self {
        Self::new(path, "checkpoint", Arc::new(PrunerWatermarks::default()))
    }
}

pub struct CheckpointStore {
    pub(crate) tables: CheckpointStoreTables,
    // The live node shares one CheckpointStore. This lock orders durable mutations,
    // cache fills and publication; keeping it through the write also orders resets.
    control_cache: Mutex<control_cache::ControlCache>,
    // Independent short-lock read cache; never held across typed-store work.
    sequence_read_cache: Mutex<control_cache::SequenceReadCache>,
    sequence_cache_hits: std::sync::atomic::AtomicU64,
    sequence_cache_misses: std::sync::atomic::AtomicU64,
    sequence_backend_gets: std::sync::atomic::AtomicU64,
    sequence_busy_bypasses: std::sync::atomic::AtomicU64,
    pruner_watermarks: Arc<PrunerWatermarks>,
    synced_checkpoint_notify_read: NotifyRead<CheckpointSequenceNumber, VerifiedCheckpoint>,
    executed_checkpoint_notify_read: NotifyRead<CheckpointSequenceNumber, VerifiedCheckpoint>,
    highest_verified_checkpoint_tx: watch::Sender<CheckpointSequenceNumber>,
    /// The running binary's version, set once at node startup. Embedded in fork markers so
    /// recovery can refuse to clear a fork with the same binary version that produced it.
    binary_version: OnceLock<String>,
}

/// Pruning's deletions and the pruned watermark in one durable batch. Writing
/// it goes through the control cache, so that no cached summary survives.
#[must_use]
pub(crate) struct CheckpointPruneBatch<'a> {
    store: &'a CheckpointStore,
    batch: DBBatch,
    highest_pruned: (CheckpointSequenceNumber, CheckpointDigest),
    checkpoints: Vec<CheckpointDigest>,
}

impl CheckpointPruneBatch<'_> {
    pub(crate) fn write(self) -> Result<(), TypedStoreError> {
        let Self {
            store,
            batch,
            highest_pruned,
            checkpoints,
        } = self;
        let mut cache = store.control_cache.lock();
        if let Err(error) = cache.persist(
            CheckpointWatermark::HighestPruned,
            Some(highest_pruned),
            || batch.write(),
        ) {
            store.sequence_read_cache.lock().clear();
            return Err(error);
        }
        for digest in checkpoints {
            cache.remove_summary(&digest);
        }
        Ok(())
    }
}

impl CheckpointStore {
    pub fn new(path: &Path, pruner_watermarks: Arc<PrunerWatermarks>) -> Arc<Self> {
        let tables = CheckpointStoreTables::new(path, "checkpoint", pruner_watermarks.clone());
        Self::from_tables(tables, pruner_watermarks)
    }

    /// Wait for tidehunter background threads to finish before allowing the
    /// caller to rename or discard the database directory. Consumes `Arc<Self>`
    /// so all internal `Arc<Database>` clones held by the tables are released.
    #[cfg(tidehunter)]
    pub fn wait_for_tidehunter_background_threads(self: Arc<Self>) -> anyhow::Result<()> {
        anyhow::ensure!(
            Arc::strong_count(&self) == 1,
            "cannot close Tidehunter while CheckpointStore owners remain"
        );
        let db = self.tables.certified_checkpoints.db.clone();
        drop(self);
        db.wait_for_tidehunter_background_threads()
    }

    pub fn new_for_tests() -> Arc<Self> {
        let ckpt_dir = mysten_common::tempdir().unwrap();
        CheckpointStore::new(ckpt_dir.path(), Arc::new(PrunerWatermarks::default()))
    }

    pub fn new_for_db_checkpoint_handler(path: &Path) -> Arc<Self> {
        let pruner_watermarks = Arc::new(PrunerWatermarks::default());
        let tables = CheckpointStoreTables::new(path, "db_checkpoint", pruner_watermarks.clone());
        Self::from_tables(tables, pruner_watermarks)
    }

    fn from_tables(
        tables: CheckpointStoreTables,
        pruner_watermarks: Arc<PrunerWatermarks>,
    ) -> Arc<Self> {
        let mut cache = control_cache::ControlCache::default();
        for watermark in [
            CheckpointWatermark::HighestVerified,
            CheckpointWatermark::HighestSynced,
            CheckpointWatermark::HighestExecuted,
            CheckpointWatermark::HighestPruned,
        ] {
            cache
                .read(watermark, || tables.watermarks.get(&watermark))
                .expect("loading durable checkpoint watermark");
        }
        let highest_verified = cache
            .read(CheckpointWatermark::HighestVerified, || {
                tables.watermarks.get(&CheckpointWatermark::HighestVerified)
            })
            .expect("loading durable checkpoint watermark")
            .map(|(seq, _)| seq)
            .unwrap_or_default();
        let store = Arc::new(Self {
            tables,
            highest_verified_checkpoint_tx: watch::channel(highest_verified).0,
            control_cache: Mutex::new(cache),
            sequence_read_cache: Mutex::new(control_cache::SequenceReadCache::default()),
            sequence_cache_hits: std::sync::atomic::AtomicU64::new(0),
            sequence_cache_misses: std::sync::atomic::AtomicU64::new(0),
            sequence_backend_gets: std::sync::atomic::AtomicU64::new(0),
            sequence_busy_bypasses: std::sync::atomic::AtomicU64::new(0),
            pruner_watermarks,
            synced_checkpoint_notify_read: NotifyRead::new(),
            executed_checkpoint_notify_read: NotifyRead::new(),
            binary_version: OnceLock::new(),
        });
        for watermark in [
            CheckpointWatermark::HighestVerified,
            CheckpointWatermark::HighestSynced,
            CheckpointWatermark::HighestExecuted,
        ] {
            store
                .highest_checkpoint(watermark)
                .expect("loading durable checkpoint watermark summary");
        }
        store
    }

    /// Watches the sequence number of the highest checkpoint whose summary is verified, which
    /// can run ahead of the checkpoints whose contents are synced or executed.
    pub fn subscribe_highest_verified_checkpoint(
        &self,
    ) -> watch::Receiver<CheckpointSequenceNumber> {
        self.highest_verified_checkpoint_tx.subscribe()
    }

    pub fn set_binary_version(&self, version: &str) {
        let _ = self.binary_version.set(version.to_string());
    }

    #[cfg(not(tidehunter))]
    pub fn open_readonly(path: &Path) -> CheckpointStoreTablesReadOnly {
        CheckpointStoreTables::open_readonly(path)
    }

    #[cfg(tidehunter)]
    pub fn open_readonly(path: &Path) -> CheckpointStoreTables {
        CheckpointStoreTables::open_readonly(path)
    }

    #[instrument(level = "info", skip_all)]
    pub fn insert_genesis_checkpoint(
        &self,
        checkpoint: VerifiedCheckpoint,
        contents: CheckpointContents,
        epoch_store: &AuthorityPerEpochStore,
    ) {
        assert_eq!(
            checkpoint.epoch(),
            0,
            "can't call insert_genesis_checkpoint with a checkpoint not in epoch 0"
        );
        assert_eq!(
            *checkpoint.sequence_number(),
            0,
            "can't call insert_genesis_checkpoint with a checkpoint that doesn't have a sequence number of 0"
        );

        // Only insert the genesis checkpoint if the DB is empty and doesn't have it already
        match self.get_checkpoint_by_sequence_number(0).unwrap() {
            Some(existing_checkpoint) => {
                assert_eq!(existing_checkpoint.digest(), checkpoint.digest())
            }
            None => {
                if epoch_store.epoch() == checkpoint.epoch {
                    epoch_store
                        .put_genesis_checkpoint_in_builder(checkpoint.data())
                        .unwrap();
                } else {
                    debug!(
                        validator_epoch =% epoch_store.epoch(),
                        genesis_epoch =% checkpoint.epoch(),
                        "Not inserting checkpoint builder data for genesis checkpoint",
                    );
                }
                self.insert_checkpoint_contents(contents).unwrap();
                self.insert_verified_checkpoint(&checkpoint).unwrap();
                self.update_highest_synced_checkpoint(&checkpoint).unwrap();
            }
        }
    }

    pub fn get_checkpoint_by_digest(
        &self,
        digest: &CheckpointDigest,
    ) -> Result<Option<VerifiedCheckpoint>, TypedStoreError> {
        let mut cache = self.control_cache.lock();
        self.cached_checkpoint_by_digest(&mut cache, digest)
    }

    fn validate_control_cache_read(&self) -> Result<(), TypedStoreError> {
        self.tables.watermarks.validate_cached_read()?;
        Ok(())
    }

    fn cached_watermark(
        &self,
        cache: &mut control_cache::ControlCache,
        watermark: CheckpointWatermark,
    ) -> Result<Option<control_cache::StoredWatermark>, TypedStoreError> {
        self.validate_control_cache_read()?;
        cache.read(watermark, || self.tables.watermarks.get(&watermark))
    }

    fn cached_checkpoint_by_digest(
        &self,
        cache: &mut control_cache::ControlCache,
        digest: &CheckpointDigest,
    ) -> Result<Option<VerifiedCheckpoint>, TypedStoreError> {
        self.validate_control_cache_read()?;
        self.invalidate_relocated_summaries(cache);
        if let Some(checkpoint) = cache.summary(digest) {
            return Ok(Some(checkpoint));
        }
        let checkpoint = self
            .tables
            .checkpoint_by_digest
            .get(digest)?
            .map(Into::into);
        if let Some(checkpoint) = &checkpoint {
            self.cache_certified_summary(cache, checkpoint);
        }
        Ok(checkpoint)
    }

    fn invalidate_relocated_summaries(&self, cache: &mut control_cache::ControlCache) {
        #[cfg(tidehunter)]
        {
            let epoch = self
                .pruner_watermarks
                .epoch_id
                .load(std::sync::atomic::Ordering::Relaxed);
            cache.remove_summaries_older_than_epoch(epoch);
        }
        #[cfg(not(tidehunter))]
        let _ = cache;
    }

    #[cfg(tidehunter)]
    pub(crate) fn update_pruning_epoch(&self, watermarks: &PrunerWatermarks, epoch: EpochId) {
        let mut cache = self.control_cache.lock();
        // Order eligibility publication with cache readers before relocation can
        // remove durable summaries. Eligible rows are never cached again.
        watermarks
            .epoch_id
            .store(epoch, std::sync::atomic::Ordering::Release);
        cache.clear_summaries();
        self.sequence_read_cache.lock().clear();
    }

    fn cache_certified_summary(
        &self,
        cache: &mut control_cache::ControlCache,
        checkpoint: &VerifiedCheckpoint,
    ) {
        #[cfg(tidehunter)]
        if checkpoint.epoch()
            < self
                .pruner_watermarks
                .epoch_id
                .load(std::sync::atomic::Ordering::Relaxed)
        {
            return;
        }
        cache.cache_summary(checkpoint);
    }

    fn highest_checkpoint(
        &self,
        watermark: CheckpointWatermark,
    ) -> Result<Option<VerifiedCheckpoint>, TypedStoreError> {
        let mut cache = self.control_cache.lock();
        match self.cached_watermark(&mut cache, watermark)? {
            Some((_, digest)) => self.cached_checkpoint_by_digest(&mut cache, &digest),
            None => Ok(None),
        }
    }

    fn highest_checkpoint_sequence(
        &self,
        watermark: CheckpointWatermark,
    ) -> Result<Option<CheckpointSequenceNumber>, TypedStoreError> {
        let mut cache = self.control_cache.lock();
        Ok(self
            .cached_watermark(&mut cache, watermark)?
            .map(|(seq, _)| seq))
    }

    pub fn get_checkpoint_by_sequence_number(
        &self,
        sequence_number: CheckpointSequenceNumber,
    ) -> Result<Option<VerifiedCheckpoint>, TypedStoreError> {
        self.get_checkpoint_by_sequence_number_with_loader(sequence_number, || {
            self.tables
                .certified_checkpoints
                .get(&sequence_number)
                .map(|value| value.map(Into::into))
        })
    }

    fn get_checkpoint_by_sequence_number_with_loader(
        &self,
        sequence_number: CheckpointSequenceNumber,
        load: impl FnOnce() -> Result<Option<VerifiedCheckpoint>, TypedStoreError>,
    ) -> Result<Option<VerifiedCheckpoint>, TypedStoreError> {
        self.validate_control_cache_read()?;
        let mut sequence_cache = self.sequence_read_cache.lock();
        let cached = sequence_cache.get(sequence_number);
        #[cfg(tidehunter)]
        let cached = match cached {
            Some(checkpoint)
                if checkpoint.epoch()
                    < self
                        .pruner_watermarks
                        .epoch_id
                        .load(std::sync::atomic::Ordering::Acquire) =>
            {
                sequence_cache.invalidate_sequence(sequence_number);
                None
            }
            cached => cached,
        };
        drop(sequence_cache);
        if let Some(checkpoint) = cached {
            self.validate_control_cache_read()?;
            self.sequence_cache_hits
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Ok(Some(checkpoint));
        }
        self.sequence_cache_misses
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let refill_token = self
            .sequence_read_cache
            .lock()
            .begin_refill(sequence_number);
        if refill_token.is_none() {
            self.sequence_busy_bypasses
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        self.sequence_backend_gets
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        let backend_result = load();
        let validation = self.validate_control_cache_read();
        let checkpoint = backend_result?;
        validation?;

        #[cfg(tidehunter)]
        let cacheable = checkpoint.as_ref().is_some_and(|checkpoint| {
            checkpoint.epoch()
                >= self
                    .pruner_watermarks
                    .epoch_id
                    .load(std::sync::atomic::Ordering::Acquire)
        });
        #[cfg(not(tidehunter))]
        let cacheable = checkpoint.is_some();
        if let (Some(token), Some(checkpoint)) = (refill_token, checkpoint.as_ref())
            && cacheable
            && let Some(bytes) = control_cache::SequenceReadCache::canonical_bytes(checkpoint)
        {
            let checkpoint = checkpoint.clone();
            self.sequence_read_cache.lock().cache_refill(
                sequence_number,
                &token,
                checkpoint,
                bytes,
            );
        }
        Ok(checkpoint)
    }

    /// Returns hits, misses, backend gets, and reads that bypass refill during a
    /// same-sequence durable mutation.
    pub fn checkpoint_sequence_lookup_cache_counts(&self) -> (u64, u64, u64, u64) {
        (
            self.sequence_cache_hits
                .load(std::sync::atomic::Ordering::Relaxed),
            self.sequence_cache_misses
                .load(std::sync::atomic::Ordering::Relaxed),
            self.sequence_backend_gets
                .load(std::sync::atomic::Ordering::Relaxed),
            self.sequence_busy_bypasses
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    pub fn get_locally_computed_checkpoint(
        &self,
        sequence_number: CheckpointSequenceNumber,
    ) -> Result<Option<CheckpointSummary>, TypedStoreError> {
        self.tables
            .locally_computed_checkpoints
            .get(&sequence_number)
    }

    pub fn multi_get_locally_computed_checkpoints(
        &self,
        sequence_numbers: &[CheckpointSequenceNumber],
    ) -> Result<Vec<Option<CheckpointSummary>>, TypedStoreError> {
        let checkpoints = self
            .tables
            .locally_computed_checkpoints
            .multi_get(sequence_numbers)?;

        Ok(checkpoints)
    }

    pub fn get_sequence_number_by_contents_digest(
        &self,
        digest: &CheckpointContentsDigest,
    ) -> Result<Option<CheckpointSequenceNumber>, TypedStoreError> {
        self.tables
            .checkpoint_sequence_by_contents_digest
            .get(digest)
    }

    pub fn delete_contents_digest_sequence_number_mapping(
        &self,
        digest: &CheckpointContentsDigest,
    ) -> Result<(), TypedStoreError> {
        self.tables
            .checkpoint_sequence_by_contents_digest
            .remove(digest)
    }

    pub fn get_latest_certified_checkpoint(
        &self,
    ) -> Result<Option<VerifiedCheckpoint>, TypedStoreError> {
        Ok(self
            .tables
            .certified_checkpoints
            .reversed_safe_iter_with_bounds(None, None)?
            .next()
            .transpose()?
            .map(|(_, v)| v.into()))
    }

    pub fn get_latest_locally_computed_checkpoint(
        &self,
    ) -> Result<Option<CheckpointSummary>, TypedStoreError> {
        Ok(self
            .tables
            .locally_computed_checkpoints
            .reversed_safe_iter_with_bounds(None, None)?
            .next()
            .transpose()?
            .map(|(_, v)| v))
    }

    pub fn multi_get_checkpoint_by_sequence_number(
        &self,
        sequence_numbers: &[CheckpointSequenceNumber],
    ) -> Result<Vec<Option<VerifiedCheckpoint>>, TypedStoreError> {
        let checkpoints = self
            .tables
            .certified_checkpoints
            .multi_get(sequence_numbers)?
            .into_iter()
            .map(|maybe_checkpoint| maybe_checkpoint.map(|c| c.into()))
            .collect();

        Ok(checkpoints)
    }

    pub fn multi_get_checkpoint_content(
        &self,
        contents_digest: &[CheckpointContentsDigest],
    ) -> Result<Vec<Option<CheckpointContents>>, TypedStoreError> {
        self.tables.checkpoint_content.multi_get(contents_digest)
    }

    pub fn get_highest_verified_checkpoint(
        &self,
    ) -> Result<Option<VerifiedCheckpoint>, TypedStoreError> {
        self.highest_checkpoint(CheckpointWatermark::HighestVerified)
    }

    pub fn get_highest_synced_checkpoint(
        &self,
    ) -> Result<Option<VerifiedCheckpoint>, TypedStoreError> {
        self.highest_checkpoint(CheckpointWatermark::HighestSynced)
    }

    pub fn get_highest_synced_checkpoint_seq_number(
        &self,
    ) -> Result<Option<CheckpointSequenceNumber>, TypedStoreError> {
        self.highest_checkpoint_sequence(CheckpointWatermark::HighestSynced)
    }

    pub fn get_highest_executed_checkpoint_seq_number(
        &self,
    ) -> Result<Option<CheckpointSequenceNumber>, TypedStoreError> {
        self.highest_checkpoint_sequence(CheckpointWatermark::HighestExecuted)
    }

    pub fn get_highest_executed_checkpoint(
        &self,
    ) -> Result<Option<VerifiedCheckpoint>, TypedStoreError> {
        self.highest_checkpoint(CheckpointWatermark::HighestExecuted)
    }

    pub fn get_highest_pruned_checkpoint_seq_number(
        &self,
    ) -> Result<Option<CheckpointSequenceNumber>, TypedStoreError> {
        self.highest_checkpoint_sequence(CheckpointWatermark::HighestPruned)
    }

    pub fn get_checkpoint_contents(
        &self,
        digest: &CheckpointContentsDigest,
    ) -> Result<Option<CheckpointContents>, TypedStoreError> {
        self.tables.checkpoint_content.get(digest)
    }

    pub fn get_full_checkpoint_contents_by_sequence_number(
        &self,
        seq: CheckpointSequenceNumber,
    ) -> Result<Option<VersionedFullCheckpointContents>, TypedStoreError> {
        self.tables.full_checkpoint_content_v2.get(&seq)
    }

    fn prune_local_summaries(&self) -> SuiResult {
        if let Some((last_local_summary, _)) = self
            .tables
            .locally_computed_checkpoints
            .reversed_safe_iter_with_bounds(None, None)?
            .next()
            .transpose()?
        {
            #[cfg(not(tidehunter))]
            {
                let mut batch = self.tables.locally_computed_checkpoints.batch();
                batch.schedule_delete_range(
                    &self.tables.locally_computed_checkpoints,
                    &0,
                    &last_local_summary,
                )?;
                batch.write()?;
            }
            #[cfg(tidehunter)]
            self.tables
                .locally_computed_checkpoints
                .delete_below_by_point(last_local_summary)?;
            info!("Pruned local summaries up to {:?}", last_local_summary);
        }
        Ok(())
    }

    pub fn clear_locally_computed_checkpoints_from(
        &self,
        from_seq: CheckpointSequenceNumber,
    ) -> SuiResult {
        let keys: Vec<_> = self
            .tables
            .locally_computed_checkpoints
            .safe_iter_with_bounds(Some(from_seq), None)
            .map(|r| r.map(|(k, _)| k))
            .collect::<Result<_, _>>()?;
        if let Some(&last_local_summary) = keys.last() {
            let mut batch = self.tables.locally_computed_checkpoints.batch();
            batch
                .delete_batch(&self.tables.locally_computed_checkpoints, keys.iter())
                .expect("Failed to delete locally computed checkpoints");
            batch
                .write()
                .expect("Failed to delete locally computed checkpoints");
            warn!(
                from_seq,
                last_local_summary,
                "Cleared locally_computed_checkpoints from {} (inclusive) through {} (inclusive)",
                from_seq,
                last_local_summary
            );
        }
        Ok(())
    }

    fn check_for_checkpoint_fork(
        &self,
        local_checkpoint: &CheckpointSummary,
        verified_checkpoint: &VerifiedCheckpoint,
    ) {
        if local_checkpoint != verified_checkpoint.data() {
            let verified_contents = self
                .get_checkpoint_contents(&verified_checkpoint.content_digest)
                .map(|opt_contents| {
                    opt_contents
                        .map(|contents| format!("{:?}", contents))
                        .unwrap_or_else(|| {
                            format!(
                                "Verified checkpoint contents not found, digest: {:?}",
                                verified_checkpoint.content_digest,
                            )
                        })
                })
                .map_err(|e| {
                    format!(
                        "Failed to get verified checkpoint contents, digest: {:?} error: {:?}",
                        verified_checkpoint.content_digest, e
                    )
                })
                .unwrap_or_else(|err_msg| err_msg);

            let local_contents = self
                .get_checkpoint_contents(&local_checkpoint.content_digest)
                .map(|opt_contents| {
                    opt_contents
                        .map(|contents| format!("{:?}", contents))
                        .unwrap_or_else(|| {
                            format!(
                                "Local checkpoint contents not found, digest: {:?}",
                                local_checkpoint.content_digest
                            )
                        })
                })
                .map_err(|e| {
                    format!(
                        "Failed to get local checkpoint contents, digest: {:?} error: {:?}",
                        local_checkpoint.content_digest, e
                    )
                })
                .unwrap_or_else(|err_msg| err_msg);

            // checkpoint contents may be too large for panic message.
            error!(
                verified_checkpoint = ?verified_checkpoint.data(),
                ?verified_contents,
                ?local_checkpoint,
                ?local_contents,
                "Local checkpoint fork detected!",
            );

            // Record the fork in the database before crashing
            if let Err(e) = self.record_checkpoint_fork_detected(
                *local_checkpoint.sequence_number(),
                local_checkpoint.digest(),
                Some(*verified_checkpoint.digest()),
            ) {
                error!("Failed to record checkpoint fork in database: {:?}", e);
            }

            #[cfg(msim)]
            fail_point_arg!(
                "kill_checkpoint_fork_node",
                |checkpoint_overrides: std::sync::Arc<
                    std::sync::Mutex<std::collections::BTreeMap<u64, String>>,
                >| {
                    {
                        if let Ok(mut overrides) = checkpoint_overrides.lock() {
                            overrides.insert(
                                local_checkpoint.sequence_number,
                                verified_checkpoint.digest().to_string(),
                            );
                        }
                        tracing::error!(
                            fatal = true,
                            "Fork recovery test: killing node due to checkpoint fork for sequence number: {}, using verified digest: {}",
                            local_checkpoint.sequence_number(),
                            verified_checkpoint.digest()
                        );
                        sui_simulator::task::shutdown_current_node();
                    }
                }
            );

            fatal!(
                "Local checkpoint fork detected for sequence number: {}",
                local_checkpoint.sequence_number()
            );
        }
    }

    // Called by consensus (ConsensusAggregator).
    // Different from `insert_verified_checkpoint`, it does not touch
    // the highest_verified_checkpoint watermark such that state sync
    // will have a chance to process this checkpoint and perform some
    // state-sync only things.
    pub fn insert_certified_checkpoint(
        &self,
        checkpoint: &VerifiedCheckpoint,
    ) -> Result<(), TypedStoreError> {
        debug!(
            checkpoint_seq = checkpoint.sequence_number(),
            "Inserting certified checkpoint",
        );
        let mut cache = self.control_cache.lock();
        let mut batch = self.tables.certified_checkpoints.batch();
        batch
            .insert_batch(
                &self.tables.certified_checkpoints,
                [(checkpoint.sequence_number(), checkpoint.serializable_ref())],
            )?
            .insert_batch(
                &self.tables.checkpoint_by_digest,
                [(checkpoint.digest(), checkpoint.serializable_ref())],
            )?;
        if checkpoint.next_epoch_committee().is_some() {
            batch.insert_batch(
                &self.tables.epoch_last_checkpoint_map,
                [(&checkpoint.epoch(), checkpoint.sequence_number())],
            )?;
        }
        let sequence_number = *checkpoint.sequence_number();
        self.sequence_read_cache
            .lock()
            .begin_mutation(sequence_number);
        if let Err(error) = batch.write() {
            cache.clear_summaries();
            self.sequence_read_cache.lock().clear();
            return Err(error);
        }
        self.sequence_read_cache
            .lock()
            .finish_mutation(sequence_number);
        cache.remove_summary(checkpoint.digest());
        self.cache_certified_summary(&mut cache, checkpoint);
        drop(cache);

        if let Some(local_checkpoint) = self
            .tables
            .locally_computed_checkpoints
            .get(checkpoint.sequence_number())?
        {
            self.check_for_checkpoint_fork(&local_checkpoint, checkpoint);
        }

        Ok(())
    }

    // Called by state sync, apart from inserting the checkpoint and updating
    // related tables, it also bumps the highest_verified_checkpoint watermark.
    #[instrument(level = "debug", skip_all)]
    pub fn insert_verified_checkpoint(
        &self,
        checkpoint: &VerifiedCheckpoint,
    ) -> Result<(), TypedStoreError> {
        self.insert_certified_checkpoint(checkpoint)?;
        self.update_highest_verified_checkpoint(checkpoint)
    }

    pub fn update_highest_verified_checkpoint(
        &self,
        checkpoint: &VerifiedCheckpoint,
    ) -> Result<(), TypedStoreError> {
        let mut cache = self.control_cache.lock();
        let previous =
            match self.cached_watermark(&mut cache, CheckpointWatermark::HighestVerified)? {
                Some((_, digest)) => self
                    .cached_checkpoint_by_digest(&mut cache, &digest)?
                    .map(|checkpoint| *checkpoint.sequence_number()),
                None => None,
            };
        if Some(*checkpoint.sequence_number()) > previous {
            debug!(
                checkpoint_seq = checkpoint.sequence_number(),
                "Updating highest verified checkpoint",
            );
            self.persist_watermark(&mut cache, CheckpointWatermark::HighestVerified, checkpoint)?;
            self.highest_verified_checkpoint_tx
                .send_if_modified(|highest| {
                    if *checkpoint.sequence_number() > *highest {
                        *highest = *checkpoint.sequence_number();
                        true
                    } else {
                        false
                    }
                });
        }

        Ok(())
    }

    pub fn update_highest_synced_checkpoint(
        &self,
        checkpoint: &VerifiedCheckpoint,
    ) -> Result<(), TypedStoreError> {
        let seq = *checkpoint.sequence_number();
        debug!(checkpoint_seq = seq, "Updating highest synced checkpoint",);
        {
            let mut cache = self.control_cache.lock();
            self.persist_watermark(&mut cache, CheckpointWatermark::HighestSynced, checkpoint)?;
        }
        self.synced_checkpoint_notify_read.notify(&seq, checkpoint);
        Ok(())
    }

    async fn notify_read_checkpoint_watermark<F, G>(
        &self,
        notify_read: &NotifyRead<CheckpointSequenceNumber, VerifiedCheckpoint>,
        seq: CheckpointSequenceNumber,
        get_watermark: F,
        get_highest_checkpoint: G,
    ) -> VerifiedCheckpoint
    where
        F: Fn() -> Option<CheckpointSequenceNumber>,
        G: Fn() -> Option<VerifiedCheckpoint>,
    {
        notify_read
            .read("notify_read_checkpoint_watermark", &[seq], |seqs| {
                let seq = seqs[0];
                let Some(highest) = get_watermark() else {
                    return vec![None];
                };
                if highest < seq {
                    return vec![None];
                }
                // A concurrent reset may have changed the watermark since
                // the first read; only use a summary for the requested row.
                if highest == seq
                    && let Some(checkpoint) = get_highest_checkpoint()
                    && *checkpoint.sequence_number() == seq
                {
                    return vec![Some(checkpoint)];
                }
                let checkpoint = self
                    .get_checkpoint_by_sequence_number(seq)
                    .expect("db error")
                    .expect("checkpoint not found");
                vec![Some(checkpoint)]
            })
            .await
            .into_iter()
            .next()
            .unwrap()
    }

    pub async fn notify_read_synced_checkpoint(
        &self,
        seq: CheckpointSequenceNumber,
    ) -> VerifiedCheckpoint {
        self.notify_read_checkpoint_watermark(
            &self.synced_checkpoint_notify_read,
            seq,
            || {
                self.get_highest_synced_checkpoint_seq_number()
                    .expect("db error")
            },
            || self.get_highest_synced_checkpoint().expect("db error"),
        )
        .await
    }

    pub async fn notify_read_executed_checkpoint(
        &self,
        seq: CheckpointSequenceNumber,
    ) -> VerifiedCheckpoint {
        self.notify_read_checkpoint_watermark(
            &self.executed_checkpoint_notify_read,
            seq,
            || {
                self.get_highest_executed_checkpoint_seq_number()
                    .expect("db error")
            },
            || self.get_highest_executed_checkpoint().expect("db error"),
        )
        .await
    }

    pub fn update_highest_executed_checkpoint(
        &self,
        checkpoint: &VerifiedCheckpoint,
    ) -> Result<(), TypedStoreError> {
        let mut cache = self.control_cache.lock();
        if let Some((seq_number, _)) =
            self.cached_watermark(&mut cache, CheckpointWatermark::HighestExecuted)?
        {
            if seq_number >= *checkpoint.sequence_number() {
                return Ok(());
            }
            assert_eq!(
                seq_number + 1,
                *checkpoint.sequence_number(),
                "Cannot update highest executed checkpoint to {} when current highest executed checkpoint is {}",
                checkpoint.sequence_number(),
                seq_number
            );
        }
        let seq = *checkpoint.sequence_number();
        debug!(checkpoint_seq = seq, "Updating highest executed checkpoint",);
        self.persist_watermark(&mut cache, CheckpointWatermark::HighestExecuted, checkpoint)?;
        drop(cache);
        self.executed_checkpoint_notify_read
            .notify(&seq, checkpoint);
        Ok(())
    }

    pub fn update_highest_pruned_checkpoint(
        &self,
        checkpoint: &VerifiedCheckpoint,
    ) -> Result<(), TypedStoreError> {
        let mut cache = self.control_cache.lock();
        self.persist_watermark(&mut cache, CheckpointWatermark::HighestPruned, checkpoint)
    }

    /// Sets highest executed checkpoint to any value.
    ///
    /// WARNING: This method is very subtle and can corrupt the database if used incorrectly.
    /// It should only be used in one-off cases or tests after fully understanding the risk.
    pub fn set_highest_executed_checkpoint_subtle(
        &self,
        checkpoint: &VerifiedCheckpoint,
    ) -> Result<(), TypedStoreError> {
        let mut cache = self.control_cache.lock();
        self.persist_watermark(&mut cache, CheckpointWatermark::HighestExecuted, checkpoint)
    }

    fn persist_watermark(
        &self,
        cache: &mut control_cache::ControlCache,
        watermark: CheckpointWatermark,
        checkpoint: &VerifiedCheckpoint,
    ) -> Result<(), TypedStoreError> {
        let value = (*checkpoint.sequence_number(), *checkpoint.digest());
        self.persist_watermark_with(cache, watermark, Some(value), || {
            self.tables.watermarks.insert(&watermark, &value)
        })
    }

    fn persist_watermark_with(
        &self,
        cache: &mut control_cache::ControlCache,
        watermark: CheckpointWatermark,
        value: Option<control_cache::StoredWatermark>,
        write: impl FnOnce() -> Result<(), TypedStoreError>,
    ) -> Result<(), TypedStoreError> {
        let result = cache.persist(watermark, value, write);
        if result.is_err() {
            self.sequence_read_cache.lock().clear();
        }
        result
    }

    /// The batch that deletes the pruned checkpoints' data and advances
    /// `HighestPruned`. Nothing happens until [`CheckpointPruneBatch::write`].
    pub(crate) fn checkpoint_prune_batch(
        &self,
        checkpoint_number: CheckpointSequenceNumber,
        checkpoints: Vec<CheckpointDigest>,
        contents: &[CheckpointContents],
    ) -> Result<CheckpointPruneBatch<'_>, TypedStoreError> {
        let mut batch = self.tables.certified_checkpoints.batch();
        let content_digests = contents.iter().map(|content| content.digest());
        batch.delete_batch(&self.tables.checkpoint_content, content_digests.clone())?;
        batch.delete_batch(
            &self.tables.checkpoint_sequence_by_contents_digest,
            content_digests,
        )?;
        batch.delete_batch(&self.tables.checkpoint_by_digest, &checkpoints)?;
        let highest_pruned = (checkpoint_number, CheckpointDigest::random());
        batch.insert_batch(
            &self.tables.watermarks,
            [(CheckpointWatermark::HighestPruned, highest_pruned)],
        )?;
        Ok(CheckpointPruneBatch {
            store: self,
            batch,
            highest_pruned,
            checkpoints,
        })
    }

    pub fn insert_checkpoint_contents(
        &self,
        contents: CheckpointContents,
    ) -> Result<(), TypedStoreError> {
        debug!(
            checkpoint_seq = ?contents.digest(),
            "Inserting checkpoint contents",
        );
        self.tables
            .checkpoint_content
            .insert(contents.digest(), &contents)
    }

    pub fn insert_verified_checkpoint_contents(
        &self,
        checkpoint: &VerifiedCheckpoint,
        full_contents: VerifiedCheckpointContents,
    ) -> Result<(), TypedStoreError> {
        let mut batch = self.tables.full_checkpoint_content_v2.batch();
        batch.insert_batch(
            &self.tables.checkpoint_sequence_by_contents_digest,
            [(&checkpoint.content_digest, checkpoint.sequence_number())],
        )?;
        let full_contents = full_contents.into_inner();
        batch.insert_batch(
            &self.tables.full_checkpoint_content_v2,
            [(checkpoint.sequence_number(), &full_contents)],
        )?;

        let contents = full_contents.into_checkpoint_contents();
        assert_eq!(&checkpoint.content_digest, contents.digest());

        batch.insert_batch(
            &self.tables.checkpoint_content,
            [(contents.digest(), &contents)],
        )?;

        batch.write()
    }

    /// Like [`Self::insert_verified_checkpoint_contents`], but does not store full contents.
    pub fn insert_checkpoint_contents_digests(
        &self,
        checkpoint: &VerifiedCheckpoint,
        contents: &CheckpointContents,
    ) -> Result<(), TypedStoreError> {
        assert_eq!(&checkpoint.content_digest, contents.digest());
        let mut batch = self.tables.checkpoint_content.batch();
        batch.insert_batch(
            &self.tables.checkpoint_sequence_by_contents_digest,
            [(&checkpoint.content_digest, checkpoint.sequence_number())],
        )?;
        batch.insert_batch(
            &self.tables.checkpoint_content,
            [(contents.digest(), contents)],
        )?;
        batch.write()
    }

    pub fn delete_full_checkpoint_contents(
        &self,
        seq: CheckpointSequenceNumber,
    ) -> Result<(), TypedStoreError> {
        self.tables.full_checkpoint_content.remove(&seq)?;
        self.tables.full_checkpoint_content_v2.remove(&seq)
    }

    pub fn get_epoch_last_checkpoint(
        &self,
        epoch_id: EpochId,
    ) -> SuiResult<Option<VerifiedCheckpoint>> {
        let seq = self.get_epoch_last_checkpoint_seq_number(epoch_id)?;
        let checkpoint = match seq {
            Some(seq) => self.get_checkpoint_by_sequence_number(seq)?,
            None => None,
        };
        Ok(checkpoint)
    }

    pub fn get_epoch_last_checkpoint_seq_number(
        &self,
        epoch_id: EpochId,
    ) -> SuiResult<Option<CheckpointSequenceNumber>> {
        let seq = self.tables.epoch_last_checkpoint_map.get(&epoch_id)?;
        Ok(seq)
    }

    /// Returns the sequence number of the first checkpoint in the given epoch.
    /// For epoch 0 this is always 0; for epoch N > 0 it is last_checkpoint(N-1) + 1.
    pub fn get_epoch_first_checkpoint_seq(
        &self,
        epoch: EpochId,
    ) -> SuiResult<Option<CheckpointSequenceNumber>> {
        if epoch == 0 {
            return Ok(Some(0));
        }
        Ok(self
            .tables
            .epoch_last_checkpoint_map
            .get(&(epoch - 1))?
            .map(|s| s + 1))
    }

    /// Iterate certified checkpoints starting at `start` (inclusive), up to `limit`.
    pub fn list_checkpoints_from_seq(
        &self,
        start: Option<CheckpointSequenceNumber>,
        limit: usize,
    ) -> Result<Vec<(CheckpointSequenceNumber, VerifiedCheckpoint)>, TypedStoreError> {
        self.tables
            .certified_checkpoints
            .safe_iter_with_bounds(start, None)
            .take(limit)
            .map(|r| r.map(|(seq, cp)| (seq, cp.into())))
            .collect()
    }

    /// Iterate epoch→last-checkpoint-seq entries starting at `start` epoch, up to `limit`.
    pub fn list_epoch_last_checkpoints(
        &self,
        start: Option<EpochId>,
        limit: usize,
    ) -> Result<Vec<(EpochId, CheckpointSequenceNumber)>, TypedStoreError> {
        self.tables
            .epoch_last_checkpoint_map
            .safe_iter_with_bounds(start, None)
            .take(limit)
            .collect()
    }

    /// Iterate checkpoint digests from `checkpoint_by_digest`, starting at `start`, up to `limit`.
    pub fn list_checkpoint_digests(
        &self,
        start: Option<CheckpointDigest>,
        limit: usize,
    ) -> Result<Vec<CheckpointDigest>, TypedStoreError> {
        self.tables
            .checkpoint_by_digest
            .safe_iter_with_bounds(start, None)
            .take(limit)
            .map(|r| r.map(|(d, _)| d))
            .collect()
    }

    /// Iterate checkpoint contents digests, starting at `start`, up to `limit`.
    pub fn list_checkpoint_contents_digests(
        &self,
        start: Option<CheckpointContentsDigest>,
        limit: usize,
    ) -> Result<Vec<CheckpointContentsDigest>, TypedStoreError> {
        self.tables
            .checkpoint_content
            .safe_iter_with_bounds(start, None)
            .take(limit)
            .map(|r| r.map(|(d, _)| d))
            .collect()
    }

    /// Iterate certified checkpoints belonging to `epoch`, starting at `start_seq`, up to `limit`.
    pub fn list_epoch_checkpoints(
        &self,
        epoch: EpochId,
        start_seq: Option<CheckpointSequenceNumber>,
        limit: usize,
    ) -> Result<Vec<(CheckpointSequenceNumber, VerifiedCheckpoint)>, TypedStoreError> {
        let Some(last_seq) = self.tables.epoch_last_checkpoint_map.get(&epoch)? else {
            return Ok(vec![]);
        };
        // Compute first seq directly to stay within TypedStoreError.
        let first_seq = if epoch == 0 {
            0
        } else {
            self.tables
                .epoch_last_checkpoint_map
                .get(&(epoch - 1))?
                .map(|s| s + 1)
                .unwrap_or(0)
        };
        let start = start_seq.map(|s| s.max(first_seq)).unwrap_or(first_seq);
        self.tables
            .certified_checkpoints
            .safe_iter_with_bounds(Some(start), Some(last_seq + 1))
            .take(limit)
            .map(|r| r.map(|(seq, cp)| (seq, cp.into())))
            .collect()
    }

    pub fn insert_epoch_last_checkpoint(
        &self,
        epoch_id: EpochId,
        checkpoint: &VerifiedCheckpoint,
    ) -> SuiResult {
        self.tables
            .epoch_last_checkpoint_map
            .insert(&epoch_id, checkpoint.sequence_number())?;
        Ok(())
    }

    pub fn get_epoch_state_commitments(
        &self,
        epoch: EpochId,
    ) -> SuiResult<Option<Vec<CheckpointCommitment>>> {
        let commitments = self.get_epoch_last_checkpoint(epoch)?.map(|checkpoint| {
            checkpoint
                .end_of_epoch_data
                .as_ref()
                .expect("Last checkpoint of epoch expected to have EndOfEpochData")
                .epoch_commitments
                .clone()
        });
        Ok(commitments)
    }

    /// Given the epoch ID, and the last checkpoint of the epoch, derive a few statistics of the epoch.
    pub fn get_epoch_stats(
        &self,
        epoch: EpochId,
        last_checkpoint: &CheckpointSummary,
    ) -> Option<EpochStats> {
        let (first_checkpoint, prev_epoch_network_transactions) = if epoch == 0 {
            (0, 0)
        } else if let Ok(Some(checkpoint)) = self.get_epoch_last_checkpoint(epoch - 1) {
            (
                checkpoint.sequence_number + 1,
                checkpoint.network_total_transactions,
            )
        } else {
            return None;
        };
        Some(EpochStats {
            checkpoint_count: last_checkpoint.sequence_number - first_checkpoint + 1,
            transaction_count: last_checkpoint.network_total_transactions
                - prev_epoch_network_transactions,
            total_gas_reward: last_checkpoint
                .epoch_rolling_gas_cost_summary
                .computation_cost,
        })
    }

    pub fn checkpoint_db(&self, path: &Path) -> SuiResult {
        // This checkpoints the entire db and not one column family
        self.tables
            .checkpoint_content
            .checkpoint_db(path)
            .map_err(Into::into)
    }

    pub fn delete_highest_executed_checkpoint_test_only(&self) -> Result<(), TypedStoreError> {
        let mut cache = self.control_cache.lock();
        let mut wb = self.tables.watermarks.batch();
        wb.delete_batch(
            &self.tables.watermarks,
            std::iter::once(CheckpointWatermark::HighestExecuted),
        )?;
        if let Err(error) = cache.persist(CheckpointWatermark::HighestExecuted, None, || wb.write())
        {
            self.sequence_read_cache.lock().clear();
            return Err(error);
        }
        cache.clear_summaries();
        self.sequence_read_cache.lock().clear();
        Ok(())
    }

    pub fn reset_db_for_execution_since_genesis(&self) -> SuiResult {
        self.delete_highest_executed_checkpoint_test_only()?;
        Ok(())
    }

    pub fn record_checkpoint_fork_detected(
        &self,
        checkpoint_seq: CheckpointSequenceNumber,
        checkpoint_digest: CheckpointDigest,
        certified_checkpoint_digest: Option<CheckpointDigest>,
    ) -> Result<(), TypedStoreError> {
        let binary_version = self.binary_version.get().cloned().unwrap_or_default();
        info!(
            checkpoint_seq = checkpoint_seq,
            checkpoint_digest = ?checkpoint_digest,
            certified_checkpoint_digest = ?certified_checkpoint_digest,
            binary_version,
            "Recording checkpoint fork detection in database"
        );
        self.tables.checkpoint_fork_detected.insert(
            &CHECKPOINT_FORK_DETECTED_KEY,
            &CheckpointForkInfo {
                checkpoint_seq,
                checkpoint_digest,
                certified_checkpoint_digest,
                binary_version,
            },
        )
    }

    pub fn get_checkpoint_fork_detected(
        &self,
    ) -> Result<Option<CheckpointForkInfo>, TypedStoreError> {
        self.tables
            .checkpoint_fork_detected
            .get(&CHECKPOINT_FORK_DETECTED_KEY)
    }

    pub fn clear_checkpoint_fork_detected(&self) -> Result<(), TypedStoreError> {
        self.tables
            .checkpoint_fork_detected
            .remove(&CHECKPOINT_FORK_DETECTED_KEY)
    }

    pub fn record_transaction_fork_detected(
        &self,
        tx_digest: TransactionDigest,
        expected_effects_digest: TransactionEffectsDigest,
        actual_effects_digest: TransactionEffectsDigest,
        certified_checkpoint_seq: Option<CheckpointSequenceNumber>,
    ) -> Result<(), TypedStoreError> {
        let binary_version = self.binary_version.get().cloned().unwrap_or_default();
        info!(
            tx_digest = ?tx_digest,
            expected_effects_digest = ?expected_effects_digest,
            actual_effects_digest = ?actual_effects_digest,
            certified_checkpoint_seq = ?certified_checkpoint_seq,
            binary_version,
            "Recording transaction fork detection in database"
        );
        self.tables.transaction_fork_detected_v2.insert(
            &TRANSACTION_FORK_DETECTED_KEY,
            &TransactionForkInfo {
                tx_digest,
                expected_effects_digest,
                actual_effects_digest,
                certified_checkpoint_seq,
                binary_version,
            },
        )
    }

    pub fn get_transaction_fork_detected(
        &self,
    ) -> Result<Option<TransactionForkInfo>, TypedStoreError> {
        self.tables
            .transaction_fork_detected_v2
            .get(&TRANSACTION_FORK_DETECTED_KEY)
    }

    pub fn clear_transaction_fork_detected(&self) -> Result<(), TypedStoreError> {
        self.tables
            .transaction_fork_detected_v2
            .remove(&TRANSACTION_FORK_DETECTED_KEY)
    }
}

#[derive(Copy, Clone, Debug, Serialize, Deserialize)]
pub enum CheckpointWatermark {
    HighestVerified,
    HighestSynced,
    HighestExecuted,
    HighestPruned,
    /// Retired: checkpoint fork markers now live in the `checkpoint_fork_detected` table. Kept
    /// because existing databases may hold this key.
    CheckpointForkDetected,
}

struct CheckpointStateHasher {
    epoch_store: Arc<AuthorityPerEpochStore>,
    hasher: Weak<GlobalStateHasher>,
    receive_from_builder: mpsc::Receiver<(CheckpointSequenceNumber, Vec<TransactionEffects>)>,
}

impl CheckpointStateHasher {
    fn new(
        epoch_store: Arc<AuthorityPerEpochStore>,
        hasher: Weak<GlobalStateHasher>,
        receive_from_builder: mpsc::Receiver<(CheckpointSequenceNumber, Vec<TransactionEffects>)>,
    ) -> Self {
        Self {
            epoch_store,
            hasher,
            receive_from_builder,
        }
    }

    async fn run(self) {
        let Self {
            epoch_store,
            hasher,
            mut receive_from_builder,
        } = self;
        while let Some((seq, effects)) = receive_from_builder.recv().await {
            let Some(hasher) = hasher.upgrade() else {
                info!("Object state hasher was dropped, stopping checkpoint accumulation");
                break;
            };
            hasher.accumulate_checkpoint(&effects, seq, &epoch_store);
        }
    }
}

#[derive(Debug)]
pub enum CheckpointBuilderError {
    ChangeEpochTxAlreadyExecuted,
    SystemPackagesMissing,
    Retry(anyhow::Error),
}

impl<SuiError: std::error::Error + Send + Sync + 'static> From<SuiError>
    for CheckpointBuilderError
{
    fn from(e: SuiError) -> Self {
        Self::Retry(e.into())
    }
}

pub type CheckpointBuilderResult<T = ()> = Result<T, CheckpointBuilderError>;

pub struct CheckpointBuilder {
    state: Arc<AuthorityState>,
    store: Arc<CheckpointStore>,
    epoch_store: Arc<AuthorityPerEpochStore>,
    notify: Arc<Notify>,
    notify_aggregator: Arc<Notify>,
    last_built: watch::Sender<CheckpointSequenceNumber>,
    effects_store: Arc<dyn TransactionCacheRead>,
    global_state_hasher: Weak<GlobalStateHasher>,
    send_to_hasher: mpsc::Sender<(CheckpointSequenceNumber, Vec<TransactionEffects>)>,
    output: Box<dyn CheckpointOutput>,
    metrics: Arc<CheckpointMetrics>,
}

pub struct CheckpointAggregator {
    store: Arc<CheckpointStore>,
    epoch_store: Arc<AuthorityPerEpochStore>,
    notify: Arc<Notify>,
    receiver: mpsc::UnboundedReceiver<CheckpointSignatureMessage>,
    pending: BTreeMap<CheckpointSequenceNumber, Vec<CheckpointSignatureMessage>>,
    current: Option<CheckpointSignatureAggregator>,
    output: Box<dyn CertifiedCheckpointOutput>,
    state: Arc<AuthorityState>,
    metrics: Arc<CheckpointMetrics>,
}

// This holds information to aggregate signatures for one checkpoint
pub struct CheckpointSignatureAggregator {
    summary: CheckpointSummary,
    digest: CheckpointDigest,
    /// Aggregates voting stake for each signed checkpoint proposal by authority
    signatures_by_digest: MultiStakeAggregator<CheckpointDigest, CheckpointSummary, true>,
    store: Arc<CheckpointStore>,
    state: Arc<AuthorityState>,
    metrics: Arc<CheckpointMetrics>,
}

impl CheckpointBuilder {
    fn new(
        state: Arc<AuthorityState>,
        store: Arc<CheckpointStore>,
        epoch_store: Arc<AuthorityPerEpochStore>,
        notify: Arc<Notify>,
        effects_store: Arc<dyn TransactionCacheRead>,
        // for synchronous accumulation of end-of-epoch checkpoint
        global_state_hasher: Weak<GlobalStateHasher>,
        // for asynchronous/concurrent accumulation of regular checkpoints
        send_to_hasher: mpsc::Sender<(CheckpointSequenceNumber, Vec<TransactionEffects>)>,
        output: Box<dyn CheckpointOutput>,
        notify_aggregator: Arc<Notify>,
        last_built: watch::Sender<CheckpointSequenceNumber>,
        metrics: Arc<CheckpointMetrics>,
    ) -> Self {
        Self {
            state,
            store,
            epoch_store,
            notify,
            effects_store,
            global_state_hasher,
            send_to_hasher,
            output,
            notify_aggregator,
            last_built,
            metrics,
        }
    }

    /// This function first waits for ConsensusCommitHandler to finish reprocessing
    /// commits that have been processed before the last restart, if consensus_replay_waiter
    /// is supplied. Then it starts building checkpoints in a loop.
    ///
    /// It is optional to pass in consensus_replay_waiter, to make it easier to attribute
    /// if slow recovery of previously built checkpoints is due to consensus replay or
    /// checkpoint building.
    async fn run(mut self, consensus_replay_waiter: Option<ReplayWaiter>) {
        if let Some(replay_waiter) = consensus_replay_waiter {
            info!("Waiting for consensus commits to replay ...");
            replay_waiter.wait_for_replay().await;
            info!("Consensus commits finished replaying");
        }
        info!("Starting CheckpointBuilder");
        loop {
            match self.maybe_build_checkpoints().await {
                Ok(()) => {}
                err @ Err(
                    CheckpointBuilderError::ChangeEpochTxAlreadyExecuted
                    | CheckpointBuilderError::SystemPackagesMissing,
                ) => {
                    info!("CheckpointBuilder stopping: {:?}", err);
                    return;
                }
                Err(CheckpointBuilderError::Retry(inner)) => {
                    let msg = format!("{:?}", inner);
                    debug_fatal!("Error while making checkpoint, will retry in 1s: {}", msg);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    self.metrics.checkpoint_errors.inc();
                    continue;
                }
            }

            self.notify.notified().await;
        }
    }

    async fn maybe_build_checkpoints(&mut self) -> CheckpointBuilderResult {
        let _scope = monitored_scope("BuildCheckpoints");

        // Collect info about the most recently built checkpoint.
        let last_height = self
            .epoch_store
            .last_built_checkpoint_builder_summary()
            .expect("epoch should not have ended")
            .and_then(|s| s.checkpoint_height);

        for (height, pending) in self.epoch_store.get_pending_checkpoints(last_height) {
            debug!(checkpoint_commit_height = height, "Making checkpoint");

            let seq = self.make_checkpoint(pending).await?;

            self.last_built.send_if_modified(|cur| {
                // when rebuilding checkpoints at startup, seq can be for an old checkpoint
                if seq > *cur {
                    *cur = seq;
                    true
                } else {
                    false
                }
            });

            // ensure that the task can be cancelled at end of epoch, even if no other await yields
            // execution.
            tokio::task::yield_now().await;
        }

        Ok(())
    }

    #[instrument(level = "debug", skip_all, fields(height = pending.details.checkpoint_height))]
    async fn make_checkpoint(
        &mut self,
        pending: PendingCheckpoint,
    ) -> CheckpointBuilderResult<CheckpointSequenceNumber> {
        let _scope = monitored_scope("CheckpointBuilder::make_checkpoint");

        let details = pending.details.clone();

        let highest_executed_sequence = self
            .store
            .get_highest_executed_checkpoint_seq_number()
            .expect("db error")
            .unwrap_or(0);

        let (poll_count, result) = poll_count(self.resolve_checkpoint_transactions(pending)).await;
        let (sorted_tx_effects_included_in_checkpoint, all_roots) = result?;

        let new_checkpoint = self
            .create_checkpoint(
                sorted_tx_effects_included_in_checkpoint,
                &details,
                &all_roots,
            )
            .await?;
        let sequence = *new_checkpoint.0.sequence_number();
        let digest = new_checkpoint.0.digest();
        if sequence <= highest_executed_sequence && poll_count > 1 {
            debug_fatal!(
                "resolve_checkpoint_transactions should be instantaneous when executed checkpoint is ahead of checkpoint builder"
            );
        }

        self.write_checkpoint(details.checkpoint_height, new_checkpoint)
            .await?;
        info!(
            seq = sequence,
            %digest,
            height = details.checkpoint_height,
            commit = %details.consensus_commit_ref,
            "Made new checkpoint"
        );

        Ok(sequence)
    }

    // Given the root transactions of a pending checkpoint, resolve the transactions should be included in
    // the checkpoint, and return them in the order they should be included in the checkpoint.
    #[instrument(level = "debug", skip_all)]
    async fn resolve_checkpoint_transactions(
        &self,
        pending: PendingCheckpoint,
    ) -> SuiResult<(Vec<TransactionEffects>, HashSet<TransactionDigest>)> {
        let _scope = monitored_scope("CheckpointBuilder::resolve_checkpoint_transactions");

        debug!(
            checkpoint_commit_height = pending.details.checkpoint_height,
            "Resolving checkpoint transactions for pending checkpoint.",
        );

        trace!(
            "roots for pending checkpoint {:?}: {:?}",
            pending.details.checkpoint_height, pending.roots,
        );

        assert!(
            self.epoch_store
                .protocol_config()
                .prepend_prologue_tx_in_consensus_commit_in_checkpoints()
        );

        let mut all_effects: Vec<TransactionEffects> = Vec::new();
        let mut all_root_digests: Vec<TransactionDigest> = Vec::new();

        for checkpoint_roots in &pending.roots {
            let tx_roots = &checkpoint_roots.tx_roots;

            self.metrics
                .checkpoint_roots_count
                .inc_by(tx_roots.len() as u64);

            let root_digests = self
                .epoch_store
                .notify_read_tx_key_to_digest(tx_roots)
                .in_monitored_scope("CheckpointNotifyDigests")
                .await?;

            all_root_digests.extend(root_digests.iter().cloned());

            let root_effects = self
                .effects_store
                .notify_read_executed_effects(
                    CHECKPOINT_BUILDER_NOTIFY_READ_TASK_NAME,
                    &root_digests,
                )
                .in_monitored_scope("CheckpointNotifyRead")
                .await;
            let consensus_commit_prologue =
                self.extract_consensus_commit_prologue(&root_digests, &root_effects)?;

            let _scope = monitored_scope("CheckpointBuilder::causal_sort");
            let ccp_digest = consensus_commit_prologue.map(|(d, _)| d);
            let mut sorted = CausalOrder::order_for_checkpoint(
                root_effects,
                ccp_digest,
                self.epoch_store.protocol_config(),
            );

            if let Some(settlement_key) = &checkpoint_roots.settlement_root {
                let checkpoint_seq = pending.details.checkpoint_seq;
                let tx_index_offset = all_effects.len() as u64;
                let effects = self
                    .resolve_settlement_effects(
                        *settlement_key,
                        &sorted,
                        checkpoint_roots.height,
                        checkpoint_seq,
                        tx_index_offset,
                    )
                    .await;
                sorted.extend(effects);
            }

            #[cfg(msim)]
            {
                self.expensive_consensus_commit_prologue_invariants_check(&root_digests, &sorted);
            }

            all_effects.extend(sorted);
        }
        Ok((all_effects, all_root_digests.into_iter().collect()))
    }

    /// Constructs settlement transactions to compute their digests, then reads effects
    /// directly from the cache. If execution is ahead of the checkpoint builder, the
    /// effects are already cached and this returns instantly. Otherwise it waits for
    /// the execution scheduler's queue worker to execute them.
    async fn resolve_settlement_effects(
        &self,
        settlement_key: TransactionKey,
        sorted_root_effects: &[TransactionEffects],
        checkpoint_height: CheckpointHeight,
        checkpoint_seq: CheckpointSequenceNumber,
        tx_index_offset: u64,
    ) -> Vec<TransactionEffects> {
        let epoch = self.epoch_store.epoch();
        let accumulator_root_obj_initial_shared_version = self
            .epoch_store
            .epoch_start_config()
            .accumulator_root_obj_initial_shared_version()
            .expect("accumulator root object must exist");

        let builder = AccumulatorSettlementTxBuilder::new(
            None,
            sorted_root_effects,
            checkpoint_seq,
            tx_index_offset,
        );

        let settlement_digests: Vec<_> = builder
            .build_tx(
                self.epoch_store.protocol_config(),
                epoch,
                accumulator_root_obj_initial_shared_version,
                checkpoint_height,
                checkpoint_seq,
            )
            .into_iter()
            .map(|tx| *VerifiedTransaction::new_system_transaction(tx).digest())
            .collect();

        debug!(
            ?settlement_digests,
            ?settlement_key,
            "reading settlement effects from cache"
        );

        let settlement_effects = wait_for_effects_with_retry(
            self.effects_store.as_ref(),
            "CheckpointBuilder::settlement_effects",
            &settlement_digests,
            settlement_key,
        )
        .await;
        let (accounts_created, accounts_deleted) =
            accumulators::count_accumulator_object_changes(&settlement_effects);
        self.metrics
            .report_accumulator_account_changes(accounts_created, accounts_deleted);

        let barrier_digest = *VerifiedTransaction::new_system_transaction(
            accumulators::build_accumulator_barrier_tx(
                epoch,
                accumulator_root_obj_initial_shared_version,
                checkpoint_height,
                &settlement_effects,
            ),
        )
        .digest();

        let barrier_effects = wait_for_effects_with_retry(
            self.effects_store.as_ref(),
            "CheckpointBuilder::barrier_effects",
            &[barrier_digest],
            settlement_key,
        )
        .await;

        // Assert success here, in the builder task, before these effects are included in
        // the checkpoint. The settlement scheduler also asserts this, but it runs in a
        // separate task, so its assertion does not order against checkpoint persistence -
        // checking it here is what prevents a checkpoint from being built over the effects
        // of a failed settlement transaction.
        for fx in settlement_effects.iter().chain(barrier_effects.iter()) {
            assert!(
                fx.status().is_ok(),
                "settlement transaction cannot fail (digest: {:?}) {:#?}",
                fx.transaction_digest(),
                fx
            );
        }

        settlement_effects
            .into_iter()
            .chain(barrier_effects)
            .collect()
    }

    // Extracts the consensus commit prologue digest and effects from the root transactions.
    // The consensus commit prologue is expected to be the first transaction in the roots.
    fn extract_consensus_commit_prologue(
        &self,
        root_digests: &[TransactionDigest],
        root_effects: &[TransactionEffects],
    ) -> SuiResult<Option<(TransactionDigest, TransactionEffects)>> {
        let _scope = monitored_scope("CheckpointBuilder::extract_consensus_commit_prologue");
        if root_digests.is_empty() {
            return Ok(None);
        }

        // Reads the first transaction in the roots, and checks whether it is a consensus commit
        // prologue transaction. The consensus commit prologue transaction should be the first
        // transaction in the roots written by the consensus handler.
        let first_tx = self
            .state
            .get_transaction_cache_reader()
            .get_transaction_block(&root_digests[0])
            .expect("Transaction block must exist");

        Ok(first_tx
            .transaction_data()
            .is_consensus_commit_prologue()
            .then(|| {
                assert_eq!(first_tx.digest(), root_effects[0].transaction_digest());
                (*first_tx.digest(), root_effects[0].clone())
            }))
    }

    #[instrument(level = "debug", skip_all)]
    async fn write_checkpoint(
        &mut self,
        height: CheckpointHeight,
        new_checkpoint: (CheckpointSummary, CheckpointContents),
    ) -> SuiResult {
        let _scope = monitored_scope("CheckpointBuilder::write_checkpoint");
        let mut batch = self.store.tables.checkpoint_content.batch();

        let (summary, contents) = &new_checkpoint;
        debug!(
            checkpoint_commit_height = height,
            checkpoint_seq = summary.sequence_number,
            contents_digest = ?contents.digest(),
            "writing checkpoint",
        );

        if let Some(previously_computed_summary) = self
            .store
            .tables
            .locally_computed_checkpoints
            .get(&summary.sequence_number)?
            && previously_computed_summary.digest() != summary.digest()
        {
            // The builder re-derived this sequence with a different result than a previous run
            // (e.g. after a binary upgrade), which may already have signed and sent its result
            // to consensus. No certified checkpoint proves which result is canonical, so the
            // marker carries no certified digest and is never cleared automatically.
            if let Err(e) = self.store.record_checkpoint_fork_detected(
                summary.sequence_number,
                previously_computed_summary.digest(),
                None,
            ) {
                error!("Failed to record checkpoint fork in database: {:?}", e);
            }
            fatal!(
                "Checkpoint {} was previously built with a different result: previously_computed_summary {:?} vs current_summary {:?}",
                summary.sequence_number,
                previously_computed_summary.digest(),
                summary.digest()
            );
        }

        self.metrics
            .transactions_included_in_checkpoint
            .inc_by(contents.size() as u64);
        let sequence_number = summary.sequence_number;
        self.metrics
            .last_constructed_checkpoint
            .set(sequence_number as i64);

        batch.insert_batch(
            &self.store.tables.checkpoint_content,
            [(contents.digest(), contents)],
        )?;

        batch.insert_batch(
            &self.store.tables.locally_computed_checkpoints,
            [(sequence_number, summary)],
        )?;

        batch.write()?;

        // Send checkpoint sigs to consensus.
        self.output
            .checkpoint_created(summary, contents, &self.epoch_store, &self.store)
            .await?;

        if let Some(certified_checkpoint) = self
            .store
            .tables
            .certified_checkpoints
            .get(summary.sequence_number())?
        {
            self.store
                .check_for_checkpoint_fork(summary, &certified_checkpoint.into());
        }

        self.notify_aggregator.notify_one();
        self.epoch_store
            .process_constructed_checkpoint(height, new_checkpoint.0);
        Ok(())
    }

    fn load_last_built_checkpoint_summary(
        epoch_store: &AuthorityPerEpochStore,
        store: &CheckpointStore,
    ) -> SuiResult<Option<(CheckpointSequenceNumber, CheckpointSummary)>> {
        let mut last_checkpoint = epoch_store.last_built_checkpoint_summary()?;
        if last_checkpoint.is_none() {
            let epoch = epoch_store.epoch();
            if epoch > 0 {
                let previous_epoch = epoch - 1;
                let last_verified = store.get_epoch_last_checkpoint(previous_epoch)?;
                last_checkpoint = last_verified.map(VerifiedCheckpoint::into_summary_and_sequence);
                if let Some((ref seq, _)) = last_checkpoint {
                    debug!(
                        "No checkpoints in builder DB, taking checkpoint from previous epoch with sequence {seq}"
                    );
                } else {
                    // This is some serious bug with when CheckpointBuilder started so surfacing it via panic
                    panic!("Can not find last checkpoint for previous epoch {previous_epoch}");
                }
            }
        }
        Ok(last_checkpoint)
    }

    #[instrument(level = "debug", skip_all)]
    async fn create_checkpoint(
        &self,
        all_effects: Vec<TransactionEffects>,
        details: &PendingCheckpointInfo,
        all_roots: &HashSet<TransactionDigest>,
    ) -> CheckpointBuilderResult<(CheckpointSummary, CheckpointContents)> {
        let _scope = monitored_scope("CheckpointBuilder::create_checkpoint");

        let last_checkpoint =
            Self::load_last_built_checkpoint_summary(&self.epoch_store, &self.store)?;
        let last_checkpoint_seq = last_checkpoint.as_ref().map(|(seq, _)| *seq);
        debug!(
            checkpoint_commit_height = details.checkpoint_height,
            next_checkpoint_seq = last_checkpoint_seq.unwrap_or_default() + 1,
            checkpoint_timestamp = details.timestamp_ms,
            "Creating checkpoint for {} transactions",
            all_effects.len(),
        );

        let all_digests: Vec<_> = all_effects
            .iter()
            .map(|effect| *effect.transaction_digest())
            .collect();
        let transaction_blocks = self
            .state
            .get_transaction_cache_reader()
            .multi_get_transaction_blocks(&all_digests);
        let mut transactions = Vec::with_capacity(all_effects.len());
        let mut transaction_keys = Vec::with_capacity(all_effects.len());
        let mut randomness_rounds = BTreeMap::new();
        {
            let _guard = monitored_scope("CheckpointBuilder::wait_for_transactions_sequenced");
            debug!(
                ?last_checkpoint_seq,
                "Waiting for {:?} certificates to appear in consensus",
                all_effects.len()
            );

            for (effects, transaction) in all_effects
                .iter()
                .zip_debug_eq(transaction_blocks.into_iter())
            {
                let transaction = transaction
                    .unwrap_or_else(|| panic!("Could not find executed transaction {:?}", effects));
                match transaction.inner().transaction_data().kind() {
                    TransactionKind::ConsensusCommitPrologue(_)
                    | TransactionKind::ConsensusCommitPrologueV2(_)
                    | TransactionKind::ConsensusCommitPrologueV3(_)
                    | TransactionKind::ConsensusCommitPrologueV4(_)
                    | TransactionKind::AuthenticatorStateUpdate(_) => {
                        // ConsensusCommitPrologue and AuthenticatorStateUpdate are guaranteed to be
                        // processed before we reach here.
                    }
                    TransactionKind::ProgrammableSystemTransaction(_) => {
                        // settlement transactions are added by checkpoint builder
                    }
                    TransactionKind::ChangeEpoch(_)
                    | TransactionKind::Genesis(_)
                    | TransactionKind::EndOfEpochTransaction(_) => {
                        fatal!(
                            "unexpected transaction in checkpoint effects: {:?}",
                            transaction
                        );
                    }
                    TransactionKind::RandomnessStateUpdate(rsu) => {
                        randomness_rounds
                            .insert(*effects.transaction_digest(), rsu.randomness_round);
                    }
                    TransactionKind::ProgrammableTransaction(_) => {
                        // Only transactions that are not roots should be included in the call to
                        // `consensus_messages_processed_notify`. roots come directly from the consensus
                        // commit and so are known to be processed already.
                        let digest = *effects.transaction_digest();
                        if !all_roots.contains(&digest) {
                            transaction_keys.push(SequencedConsensusTransactionKey::External(
                                ConsensusTransactionKey::Certificate(digest),
                            ));
                        }
                    }
                }
                transactions.push((*transaction).clone());
            }

            self.epoch_store
                .consensus_messages_processed_notify(transaction_keys)
                .await;
        }

        let signatures = self
            .epoch_store
            .user_signatures_for_checkpoint(&transactions, &all_digests);
        debug!(
            ?last_checkpoint_seq,
            "Received {} checkpoint user signatures from consensus",
            signatures.len()
        );

        let end_of_epoch_observation_keys: Option<Vec<_>> = if details.last_of_epoch {
            Some(
                transactions
                    .iter()
                    .flat_map(|tx| {
                        if let TransactionKind::ProgrammableTransaction(ptb) =
                            tx.transaction_data().kind()
                        {
                            itertools::Either::Left(
                                ptb.commands
                                    .iter()
                                    .map(ExecutionTimeObservationKey::from_command),
                            )
                        } else {
                            itertools::Either::Right(std::iter::empty())
                        }
                    })
                    .collect(),
            )
        } else {
            None
        };

        let epoch = self.epoch_store.epoch();
        let first_checkpoint_of_epoch = last_checkpoint
            .as_ref()
            .map(|(_, c)| c.epoch != epoch)
            .unwrap_or(true);
        if first_checkpoint_of_epoch {
            self.epoch_store
                .record_epoch_first_checkpoint_creation_time_metric();
        }
        let last_checkpoint_of_epoch = details.last_of_epoch;

        let sequence_number = details.checkpoint_seq;
        let timestamp_ms = details.timestamp_ms;
        if let Some((_, last_checkpoint)) = &last_checkpoint
            && last_checkpoint.timestamp_ms > timestamp_ms
        {
            debug_fatal!(
                "Decrease of checkpoint timestamp. Sequence: {}, previous: {}, current: {}",
                sequence_number,
                last_checkpoint.timestamp_ms,
                timestamp_ms
            );
        }

        let mut effects = all_effects;
        let mut signatures = signatures;
        let epoch_rolling_gas_cost_summary =
            self.get_epoch_total_gas_cost(last_checkpoint.as_ref().map(|(_, c)| c), &effects);

        let end_of_epoch_data = if last_checkpoint_of_epoch {
            let system_state_obj = self
                .augment_epoch_last_checkpoint(
                    &epoch_rolling_gas_cost_summary,
                    timestamp_ms,
                    &mut effects,
                    &mut signatures,
                    sequence_number,
                    end_of_epoch_observation_keys.expect(
                        "end_of_epoch_observation_keys must be populated for the last checkpoint",
                    ),
                    last_checkpoint_seq.unwrap_or_default(),
                )
                .await?;

            let committee = system_state_obj
                .get_current_epoch_committee()
                .committee()
                .clone();

            // This must happen after the call to augment_epoch_last_checkpoint,
            // otherwise we will not capture the change_epoch tx.
            let root_state_digest = {
                let state_acc = self
                    .global_state_hasher
                    .upgrade()
                    .expect("No checkpoints should be getting built after local configuration");
                let acc =
                    state_acc.accumulate_checkpoint(&effects, sequence_number, &self.epoch_store);

                state_acc
                    .wait_for_previous_running_root(&self.epoch_store, sequence_number)
                    .await?;

                state_acc.accumulate_running_root(&self.epoch_store, sequence_number, Some(acc))?;
                state_acc
                    .digest_epoch(self.epoch_store.clone(), sequence_number)
                    .await?
            };
            self.metrics.highest_accumulated_epoch.set(epoch as i64);
            info!("Epoch {epoch} root state hash digest: {root_state_digest:?}");

            let epoch_commitments = if self
                .epoch_store
                .protocol_config()
                .commit_root_state_digest()
            {
                vec![root_state_digest.into()]
            } else {
                vec![]
            };

            Some(EndOfEpochData {
                next_epoch_committee: committee.voting_rights,
                next_epoch_protocol_version: ProtocolVersion::new(
                    system_state_obj.protocol_version(),
                ),
                epoch_commitments,
            })
        } else {
            self.send_to_hasher
                .send((sequence_number, effects.clone()))
                .await?;

            None
        };
        let contents = if self.epoch_store.protocol_config().address_aliases() {
            CheckpointContents::new_v2(&effects, signatures)
        } else {
            CheckpointContents::new_with_digests_and_signatures(
                effects.iter().map(TransactionEffects::execution_digests),
                signatures
                    .into_iter()
                    .map(|sigs| sigs.into_iter().map(|(s, _)| s).collect())
                    .collect(),
            )
        };

        let num_txns = contents.size() as u64;

        let network_total_transactions = last_checkpoint
            .as_ref()
            .map(|(_, c)| c.network_total_transactions + num_txns)
            .unwrap_or(num_txns);

        let previous_digest = last_checkpoint.as_ref().map(|(_, c)| c.digest());

        let matching_randomness_rounds: Vec<_> = effects
            .iter()
            .filter_map(|e| randomness_rounds.get(e.transaction_digest()))
            .copied()
            .collect();

        let checkpoint_commitments = if self
            .epoch_store
            .protocol_config()
            .include_checkpoint_artifacts_digest_in_summary()
        {
            let artifacts = CheckpointArtifacts::from(&effects[..]);
            let artifacts_digest = artifacts.digest()?;
            vec![artifacts_digest.into()]
        } else {
            Default::default()
        };

        let summary = CheckpointSummary::new(
            self.epoch_store.protocol_config(),
            epoch,
            sequence_number,
            network_total_transactions,
            &contents,
            previous_digest,
            epoch_rolling_gas_cost_summary,
            end_of_epoch_data,
            timestamp_ms,
            matching_randomness_rounds,
            checkpoint_commitments,
        );
        summary.report_checkpoint_age(
            &self.metrics.last_created_checkpoint_age,
            &self.metrics.last_created_checkpoint_age_ms,
        );
        if last_checkpoint_of_epoch {
            info!(
                checkpoint_seq = sequence_number,
                "creating last checkpoint of epoch {}", epoch
            );
            if let Some(stats) = self.store.get_epoch_stats(epoch, &summary) {
                self.epoch_store
                    .report_epoch_metrics_at_last_checkpoint(stats);
            }
        }

        Ok((summary, contents))
    }

    fn get_epoch_total_gas_cost(
        &self,
        last_checkpoint: Option<&CheckpointSummary>,
        cur_checkpoint_effects: &[TransactionEffects],
    ) -> GasCostSummary {
        let (previous_epoch, previous_gas_costs) = last_checkpoint
            .map(|c| (c.epoch, c.epoch_rolling_gas_cost_summary.clone()))
            .unwrap_or_default();
        let current_gas_costs = GasCostSummary::new_from_txn_effects(cur_checkpoint_effects.iter());
        if previous_epoch == self.epoch_store.epoch() {
            // sum only when we are within the same epoch
            GasCostSummary::new(
                previous_gas_costs.computation_cost + current_gas_costs.computation_cost,
                previous_gas_costs.storage_cost + current_gas_costs.storage_cost,
                previous_gas_costs.storage_rebate + current_gas_costs.storage_rebate,
                previous_gas_costs.non_refundable_storage_fee
                    + current_gas_costs.non_refundable_storage_fee,
            )
        } else {
            current_gas_costs
        }
    }

    #[instrument(level = "error", skip_all)]
    async fn augment_epoch_last_checkpoint(
        &self,
        epoch_total_gas_cost: &GasCostSummary,
        epoch_start_timestamp_ms: CheckpointTimestamp,
        checkpoint_effects: &mut Vec<TransactionEffects>,
        signatures: &mut Vec<Vec<(GenericSignature, Option<SequenceNumber>)>>,
        checkpoint: CheckpointSequenceNumber,
        end_of_epoch_observation_keys: Vec<ExecutionTimeObservationKey>,
        // This may be less than `checkpoint - 1` if the end-of-epoch PendingCheckpoint produced
        // >1 checkpoint.
        last_checkpoint: CheckpointSequenceNumber,
    ) -> CheckpointBuilderResult<SuiSystemState> {
        let (system_state, effects) = self
            .state
            .create_and_execute_advance_epoch_tx(
                &self.epoch_store,
                epoch_total_gas_cost,
                checkpoint,
                epoch_start_timestamp_ms,
                end_of_epoch_observation_keys,
                last_checkpoint,
            )
            .await?;
        checkpoint_effects.push(effects);
        signatures.push(vec![]);
        Ok(system_state)
    }

    // Checks the invariants of the consensus commit prologue transactions in the checkpoint
    // in simtest.
    #[cfg(msim)]
    fn expensive_consensus_commit_prologue_invariants_check(
        &self,
        root_digests: &[TransactionDigest],
        sorted: &[TransactionEffects],
    ) {
        // Gets all the consensus commit prologue transactions from the roots.
        let root_txs = self
            .state
            .get_transaction_cache_reader()
            .multi_get_transaction_blocks(root_digests);
        let ccps = root_txs
            .iter()
            .filter_map(|tx| {
                if let Some(tx) = tx {
                    if tx.transaction_data().is_consensus_commit_prologue() {
                        Some(tx)
                    } else {
                        None
                    }
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();

        // There should be at most one consensus commit prologue transaction in the roots.
        assert!(ccps.len() <= 1);

        // Get all the transactions in the checkpoint.
        let txs = self
            .state
            .get_transaction_cache_reader()
            .multi_get_transaction_blocks(
                &sorted
                    .iter()
                    .map(|tx| tx.transaction_digest().clone())
                    .collect::<Vec<_>>(),
            );

        if ccps.len() == 0 {
            // If there is no consensus commit prologue transaction in the roots, then there should be no
            // consensus commit prologue transaction in the checkpoint.
            for tx in txs.iter() {
                if let Some(tx) = tx {
                    assert!(!tx.transaction_data().is_consensus_commit_prologue());
                }
            }
        } else {
            // If there is one consensus commit prologue, it must be the first one in the checkpoint.
            assert!(
                txs[0]
                    .as_ref()
                    .unwrap()
                    .transaction_data()
                    .is_consensus_commit_prologue()
            );

            assert_eq!(ccps[0].digest(), txs[0].as_ref().unwrap().digest());

            for tx in txs.iter().skip(1) {
                if let Some(tx) = tx {
                    assert!(!tx.transaction_data().is_consensus_commit_prologue());
                }
            }
        }
    }
}

async fn wait_for_effects_with_retry(
    effects_store: &dyn TransactionCacheRead,
    task_name: &'static str,
    digests: &[TransactionDigest],
    tx_key: TransactionKey,
) -> Vec<TransactionEffects> {
    let delay = if in_antithesis() {
        // antithesis pauses containers and threads for tens of seconds, so shorter
        // timeouts produce false positives
        60
    } else {
        5
    };
    loop {
        match tokio::time::timeout(Duration::from_secs(delay), async {
            effects_store
                .notify_read_executed_effects(task_name, digests)
                .await
        })
        .await
        {
            Ok(effects) => break effects,
            Err(_) => {
                debug_fatal!(
                    "Timeout waiting for transactions to be executed {:?}, retrying...",
                    tx_key
                );
            }
        }
    }
}

impl CheckpointAggregator {
    fn new(
        tables: Arc<CheckpointStore>,
        epoch_store: Arc<AuthorityPerEpochStore>,
        notify: Arc<Notify>,
        receiver: mpsc::UnboundedReceiver<CheckpointSignatureMessage>,
        output: Box<dyn CertifiedCheckpointOutput>,
        state: Arc<AuthorityState>,
        metrics: Arc<CheckpointMetrics>,
    ) -> Self {
        Self {
            store: tables,
            epoch_store,
            notify,
            receiver,
            pending: BTreeMap::new(),
            current: None,
            output,
            state,
            metrics,
        }
    }

    async fn run(mut self) {
        info!("Starting CheckpointAggregator");
        loop {
            // Drain all signatures that arrived since the last iteration into the pending buffer
            while let Ok(sig) = self.receiver.try_recv() {
                self.pending
                    .entry(sig.summary.sequence_number)
                    .or_default()
                    .push(sig);
            }

            if let Err(e) = self.run_and_notify().await {
                error!(
                    "Error while aggregating checkpoint, will retry in 1s: {:?}",
                    e
                );
                self.metrics.checkpoint_errors.inc();
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }

            tokio::select! {
                Some(sig) = self.receiver.recv() => {
                    self.pending
                        .entry(sig.summary.sequence_number)
                        .or_default()
                        .push(sig);
                }
                _ = self.notify.notified() => {}
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
        }
    }

    async fn run_and_notify(&mut self) -> SuiResult {
        let summaries = self.run_inner()?;
        for summary in summaries {
            self.output.certified_checkpoint_created(&summary).await?;
        }
        Ok(())
    }

    fn run_inner(&mut self) -> SuiResult<Vec<CertifiedCheckpointSummary>> {
        let _scope = monitored_scope("CheckpointAggregator");
        let mut result = vec![];
        'outer: loop {
            let next_to_certify = self.next_checkpoint_to_certify()?;
            // Discard buffered signatures for checkpoints already certified
            // (e.g. certified via StateSync before local aggregation completed).
            self.pending.retain(|&seq, _| seq >= next_to_certify);
            let current = if let Some(current) = &mut self.current {
                // It's possible that the checkpoint was already certified by
                // the rest of the network and we've already received the
                // certified checkpoint via StateSync. In this case, we reset
                // the current signature aggregator to the next checkpoint to
                // be certified
                if current.summary.sequence_number < next_to_certify {
                    assert_reachable!("skip checkpoint certification");
                    self.current = None;
                    continue;
                }
                current
            } else {
                let Some(summary) = self
                    .epoch_store
                    .get_built_checkpoint_summary(next_to_certify)?
                else {
                    return Ok(result);
                };
                self.current = Some(CheckpointSignatureAggregator {
                    digest: summary.digest(),
                    summary,
                    signatures_by_digest: MultiStakeAggregator::new(
                        self.epoch_store.committee().clone(),
                    ),
                    store: self.store.clone(),
                    state: self.state.clone(),
                    metrics: self.metrics.clone(),
                });
                self.current.as_mut().unwrap()
            };

            let seq = current.summary.sequence_number;
            let sigs = self.pending.remove(&seq).unwrap_or_default();
            if sigs.is_empty() {
                trace!(
                    checkpoint_seq =? seq,
                    "Not enough checkpoint signatures",
                );
                return Ok(result);
            }
            for data in sigs {
                trace!(
                    checkpoint_seq = seq,
                    "Processing signature for checkpoint (digest: {:?}) from {:?}",
                    current.summary.digest(),
                    data.summary.auth_sig().authority.concise()
                );
                self.metrics
                    .checkpoint_participation
                    .with_label_values(&[&format!(
                        "{:?}",
                        data.summary.auth_sig().authority.concise()
                    )])
                    .inc();
                if let Ok(auth_signature) = current.try_aggregate(data) {
                    debug!(
                        checkpoint_seq = seq,
                        "Successfully aggregated signatures for checkpoint (digest: {:?})",
                        current.summary.digest(),
                    );
                    let summary = VerifiedCheckpoint::new_unchecked(
                        CertifiedCheckpointSummary::new_from_data_and_sig(
                            current.summary.clone(),
                            auth_signature,
                        ),
                    );

                    self.store.insert_certified_checkpoint(&summary)?;
                    self.metrics.last_certified_checkpoint.set(seq as i64);
                    current.summary.report_checkpoint_age(
                        &self.metrics.last_certified_checkpoint_age,
                        &self.metrics.last_certified_checkpoint_age_ms,
                    );
                    result.push(summary.into_inner());
                    self.current = None;
                    continue 'outer;
                }
            }
            break;
        }
        Ok(result)
    }

    fn next_checkpoint_to_certify(&self) -> SuiResult<CheckpointSequenceNumber> {
        Ok(self
            .store
            .tables
            .certified_checkpoints
            .reversed_safe_iter_with_bounds(None, None)?
            .next()
            .transpose()?
            .map(|(seq, _)| seq + 1)
            .unwrap_or_default())
    }
}

impl CheckpointSignatureAggregator {
    #[allow(clippy::result_unit_err)]
    pub fn try_aggregate(
        &mut self,
        data: CheckpointSignatureMessage,
    ) -> Result<AuthorityStrongQuorumSignInfo, ()> {
        let their_digest = *data.summary.digest();
        let (_, signature) = data.summary.into_data_and_sig();
        let author = signature.authority;
        let envelope =
            SignedCheckpointSummary::new_from_data_and_sig(self.summary.clone(), signature);
        match self.signatures_by_digest.insert(their_digest, envelope) {
            // ignore repeated signatures
            InsertResult::Failed { error }
                if matches!(
                    error.as_inner(),
                    SuiErrorKind::StakeAggregatorRepeatedSigner {
                        conflicting_sig: false,
                        ..
                    },
                ) =>
            {
                Err(())
            }
            InsertResult::Failed { error } => {
                warn!(
                    checkpoint_seq = self.summary.sequence_number,
                    "Failed to aggregate new signature from validator {:?}: {:?}",
                    author.concise(),
                    error
                );
                self.check_for_split_brain();
                Err(())
            }
            InsertResult::QuorumReached(cert) => {
                // It is not guaranteed that signature.authority == narwhal_cert.author, but we do verify
                // the signature so we know that the author signed the message at some point.
                if their_digest != self.digest {
                    self.metrics.remote_checkpoint_forks.inc();
                    warn!(
                        checkpoint_seq = self.summary.sequence_number,
                        "Validator {:?} has mismatching checkpoint digest {}, we have digest {}",
                        author.concise(),
                        their_digest,
                        self.digest
                    );
                    return Err(());
                }
                Ok(cert)
            }
            InsertResult::NotEnoughVotes {
                bad_votes: _,
                bad_authorities: _,
            } => {
                self.check_for_split_brain();
                Err(())
            }
        }
    }

    /// Check if there is a split brain condition in checkpoint signature aggregation, defined
    /// as any state wherein it is no longer possible to achieve quorum on a checkpoint proposal,
    /// irrespective of the outcome of any outstanding votes.
    fn check_for_split_brain(&self) {
        debug!(
            checkpoint_seq = self.summary.sequence_number,
            "Checking for split brain condition"
        );
        if self.signatures_by_digest.quorum_unreachable() {
            // TODO: at this point we should immediately halt processing
            // of new transaction certificates to avoid building on top of
            // forked output
            // self.halt_all_execution();

            let all_unique_values = self.signatures_by_digest.get_all_unique_values();
            let digests_by_stake_messages = all_unique_values
                .iter()
                .sorted_by_key(|(_, (_, stake))| -(*stake as i64))
                .map(|(digest, (_authorities, total_stake))| {
                    format!("{:?} (total stake: {})", digest, total_stake)
                })
                .collect::<Vec<String>>();
            #[cfg(msim)]
            fail_point_arg!("kill_split_brain_node", |(
                checkpoint_overrides,
                forked_authorities,
            ): (
                std::sync::Arc<std::sync::Mutex<std::collections::BTreeMap<u64, String>>>,
                std::sync::Arc<std::sync::Mutex<std::collections::HashSet<AuthorityName>>>,
            )| {
                {
                    if let (Ok(mut overrides), Ok(forked_authorities_set)) =
                        (checkpoint_overrides.lock(), forked_authorities.lock())
                    {
                        // Find the digest produced by non-forked authorities
                        let correct_digest = all_unique_values
                            .iter()
                            .find(|(_, (authorities, _))| {
                                // Check if any authority that produced this digest is NOT in the forked set
                                authorities
                                    .iter()
                                    .any(|auth| !forked_authorities_set.contains(auth))
                            })
                            .map(|(digest, _)| digest.to_string())
                            .unwrap_or_else(|| {
                                // Fallback: use the digest with the highest stake
                                all_unique_values
                                    .iter()
                                    .max_by_key(|(_, (_, stake))| *stake)
                                    .map(|(digest, _)| digest.to_string())
                                    .unwrap_or_else(|| self.digest.to_string())
                            });

                        overrides.insert(self.summary.sequence_number, correct_digest.clone());

                        tracing::error!(
                            fatal = true,
                            "Fork recovery test: detected split-brain for sequence number: {}, using digest: {}",
                            self.summary.sequence_number,
                            correct_digest
                        );
                    }
                }
            });

            debug_fatal!(
                "Split brain detected in checkpoint signature aggregation for checkpoint {:?}. Remaining stake: {:?}, Digests by stake: {:?}",
                self.summary.sequence_number,
                self.signatures_by_digest.uncommitted_stake(),
                digests_by_stake_messages
            );
            self.metrics.split_brain_checkpoint_forks.inc();

            let all_unique_values = self.signatures_by_digest.get_all_unique_values();
            let local_summary = self.summary.clone();
            let state = self.state.clone();
            let tables = self.store.clone();

            tokio::spawn(async move {
                diagnose_split_brain(all_unique_values, local_summary, state, tables).await;
            });
        }
    }
}

/// Create data dump containing relevant data for diagnosing cause of the
/// split brain by querying one disagreeing validator for full checkpoint contents.
/// To minimize peer chatter, we only query one validator at random from each
/// disagreeing faction, as all honest validators that participated in this round may
/// inevitably run the same process.
async fn diagnose_split_brain(
    all_unique_values: BTreeMap<CheckpointDigest, (Vec<AuthorityName>, StakeUnit)>,
    local_summary: CheckpointSummary,
    state: Arc<AuthorityState>,
    tables: Arc<CheckpointStore>,
) {
    debug!(
        checkpoint_seq = local_summary.sequence_number,
        "Running split brain diagnostics..."
    );
    let time = SystemTime::now();
    // collect one random disagreeing validator per differing digest
    let digest_to_validator = all_unique_values
        .iter()
        .filter_map(|(digest, (validators, _))| {
            if *digest != local_summary.digest() {
                let random_validator = validators.choose(&mut get_rng()).unwrap();
                Some((*digest, *random_validator))
            } else {
                None
            }
        })
        .collect::<HashMap<_, _>>();
    if digest_to_validator.is_empty() {
        panic!(
            "Given split brain condition, there should be at \
                least one validator that disagrees with local signature"
        );
    }

    let epoch_store = state.load_epoch_store_one_call_per_task();
    let committee = epoch_store
        .epoch_start_state()
        .get_sui_committee_with_network_metadata();
    let network_config = default_mysten_network_config();
    let network_clients =
        make_network_authority_clients_with_network_config(&committee, &network_config);

    // Query all disagreeing validators
    let response_futures = digest_to_validator
        .values()
        .cloned()
        .map(|validator| {
            let client = network_clients
                .get(&validator)
                .expect("Failed to get network client");
            let request = CheckpointRequestV2 {
                sequence_number: Some(local_summary.sequence_number),
                request_content: true,
                certified: false,
            };
            client.handle_checkpoint_v2(request)
        })
        .collect::<Vec<_>>();

    let digest_name_pair = digest_to_validator.iter();
    let response_data = futures::future::join_all(response_futures)
        .await
        .into_iter()
        .zip_debug_eq(digest_name_pair)
        .filter_map(|(response, (digest, name))| match response {
            Ok(response) => match response {
                CheckpointResponseV2 {
                    checkpoint: Some(CheckpointSummaryResponse::Pending(summary)),
                    contents: Some(contents),
                } => Some((*name, *digest, summary, contents)),
                CheckpointResponseV2 {
                    checkpoint: Some(CheckpointSummaryResponse::Certified(_)),
                    contents: _,
                } => {
                    panic!("Expected pending checkpoint, but got certified checkpoint");
                }
                CheckpointResponseV2 {
                    checkpoint: None,
                    contents: _,
                } => {
                    error!(
                        "Summary for checkpoint {:?} not found on validator {:?}",
                        local_summary.sequence_number, name
                    );
                    None
                }
                CheckpointResponseV2 {
                    checkpoint: _,
                    contents: None,
                } => {
                    error!(
                        "Contents for checkpoint {:?} not found on validator {:?}",
                        local_summary.sequence_number, name
                    );
                    None
                }
            },
            Err(e) => {
                error!(
                    "Failed to get checkpoint contents from validator for fork diagnostics: {:?}",
                    e
                );
                None
            }
        })
        .collect::<Vec<_>>();

    let local_checkpoint_contents = tables
        .get_checkpoint_contents(&local_summary.content_digest)
        .unwrap_or_else(|_| {
            panic!(
                "Could not find checkpoint contents for digest {:?}",
                local_summary.digest()
            )
        })
        .unwrap_or_else(|| {
            panic!(
                "Could not find local full checkpoint contents for checkpoint {:?}, digest {:?}",
                local_summary.sequence_number,
                local_summary.digest()
            )
        });
    let local_contents_text = format!("{local_checkpoint_contents:?}");

    let local_summary_text = format!("{local_summary:?}");
    let local_validator = state.name.concise();
    let diff_patches = response_data
        .iter()
        .map(|(name, other_digest, other_summary, contents)| {
            let other_contents_text = format!("{contents:?}");
            let other_summary_text = format!("{other_summary:?}");
            let (local_transactions, local_effects): (Vec<_>, Vec<_>) = local_checkpoint_contents
                .enumerate_transactions(&local_summary)
                .map(|(_, exec_digest)| (exec_digest.transaction, exec_digest.effects))
                .unzip();
            let (other_transactions, other_effects): (Vec<_>, Vec<_>) = contents
                .enumerate_transactions(other_summary)
                .map(|(_, exec_digest)| (exec_digest.transaction, exec_digest.effects))
                .unzip();
            let summary_patch = create_patch(&local_summary_text, &other_summary_text);
            let contents_patch = create_patch(&local_contents_text, &other_contents_text);
            let local_transactions_text = format!("{local_transactions:#?}");
            let other_transactions_text = format!("{other_transactions:#?}");
            let transactions_patch =
                create_patch(&local_transactions_text, &other_transactions_text);
            let local_effects_text = format!("{local_effects:#?}");
            let other_effects_text = format!("{other_effects:#?}");
            let effects_patch = create_patch(&local_effects_text, &other_effects_text);
            let seq_number = local_summary.sequence_number;
            let local_digest = local_summary.digest();
            let other_validator = name.concise();
            format!(
                "Checkpoint: {seq_number:?}\n\
                Local validator (original): {local_validator:?}, digest: {local_digest:?}\n\
                Other validator (modified): {other_validator:?}, digest: {other_digest:?}\n\n\
                Summary Diff: \n{summary_patch}\n\n\
                Contents Diff: \n{contents_patch}\n\n\
                Transactions Diff: \n{transactions_patch}\n\n\
                Effects Diff: \n{effects_patch}",
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n\n");

    let header = format!(
        "Checkpoint Fork Dump - Authority {local_validator:?}: \n\
        Datetime: {:?}",
        time
    );
    let fork_logs_text = format!("{header}\n\n{diff_patches}\n\n");
    let path = tempfile::tempdir()
        .expect("Failed to create tempdir")
        .keep()
        .join(Path::new("checkpoint_fork_dump.txt"));
    let mut file = File::create(path).unwrap();
    write!(file, "{}", fork_logs_text).unwrap();
    debug!("{}", fork_logs_text);
}

pub trait CheckpointServiceNotify {
    fn notify_checkpoint_signature(&self, info: &CheckpointSignatureMessage) -> SuiResult;

    fn notify_checkpoint(&self) -> SuiResult;
}

#[allow(clippy::large_enum_variant)]
enum CheckpointServiceState {
    Unstarted(
        (
            CheckpointBuilder,
            CheckpointAggregator,
            CheckpointStateHasher,
        ),
    ),
    Started,
}

impl CheckpointServiceState {
    fn take_unstarted(
        &mut self,
    ) -> (
        CheckpointBuilder,
        CheckpointAggregator,
        CheckpointStateHasher,
    ) {
        let mut state = CheckpointServiceState::Started;
        std::mem::swap(self, &mut state);

        match state {
            CheckpointServiceState::Unstarted((builder, aggregator, hasher)) => {
                (builder, aggregator, hasher)
            }
            CheckpointServiceState::Started => panic!("CheckpointServiceState is already started"),
        }
    }
}

pub struct CheckpointService {
    tables: Arc<CheckpointStore>,
    notify_builder: Arc<Notify>,
    signature_sender: mpsc::UnboundedSender<CheckpointSignatureMessage>,
    // A notification for the current highest built sequence number.
    highest_currently_built_seq_tx: watch::Sender<CheckpointSequenceNumber>,
    // The highest sequence number that had already been built at the time CheckpointService
    // was constructed
    highest_previously_built_seq: CheckpointSequenceNumber,
    metrics: Arc<CheckpointMetrics>,
    state: Mutex<CheckpointServiceState>,
}

impl CheckpointService {
    /// Constructs a new CheckpointService in an un-started state.
    // The signature channel is unbounded because notify_checkpoint_signature is called from a
    // sync context (consensus_validator.rs implements a sync external trait) and cannot block.
    // The channel is consumed by a single async aggregator task that drains it continuously, so
    // unbounded growth is not a concern in practice.
    #[allow(clippy::disallowed_methods)]
    pub fn build(
        state: Arc<AuthorityState>,
        checkpoint_store: Arc<CheckpointStore>,
        epoch_store: Arc<AuthorityPerEpochStore>,
        effects_store: Arc<dyn TransactionCacheRead>,
        global_state_hasher: Weak<GlobalStateHasher>,
        checkpoint_output: Box<dyn CheckpointOutput>,
        certified_checkpoint_output: Box<dyn CertifiedCheckpointOutput>,
        metrics: Arc<CheckpointMetrics>,
    ) -> Arc<Self> {
        info!("Starting checkpoint service");
        Self::initialize_accumulator_account_metrics(&state, &epoch_store, &metrics);
        let notify_builder = Arc::new(Notify::new());
        let notify_aggregator = Arc::new(Notify::new());

        // We may have built higher checkpoint numbers before restarting.
        let highest_previously_built_seq = checkpoint_store
            .get_latest_locally_computed_checkpoint()
            .expect("failed to get latest locally computed checkpoint")
            .map(|s| s.sequence_number)
            .unwrap_or(0);

        let highest_currently_built_seq =
            CheckpointBuilder::load_last_built_checkpoint_summary(&epoch_store, &checkpoint_store)
                .expect("epoch should not have ended")
                .map(|(seq, _)| seq)
                .unwrap_or(0);

        let (highest_currently_built_seq_tx, _) = watch::channel(highest_currently_built_seq);

        let (signature_sender, signature_receiver) = mpsc::unbounded_channel();

        let aggregator = CheckpointAggregator::new(
            checkpoint_store.clone(),
            epoch_store.clone(),
            notify_aggregator.clone(),
            signature_receiver,
            certified_checkpoint_output,
            state.clone(),
            metrics.clone(),
        );

        let (send_to_hasher, receive_from_builder) = mpsc::channel(16);

        let ckpt_state_hasher = CheckpointStateHasher::new(
            epoch_store.clone(),
            global_state_hasher.clone(),
            receive_from_builder,
        );

        let builder = CheckpointBuilder::new(
            state.clone(),
            checkpoint_store.clone(),
            epoch_store.clone(),
            notify_builder.clone(),
            effects_store,
            global_state_hasher,
            send_to_hasher,
            checkpoint_output,
            notify_aggregator.clone(),
            highest_currently_built_seq_tx.clone(),
            metrics.clone(),
        );

        Arc::new(Self {
            tables: checkpoint_store,
            notify_builder,
            signature_sender,
            highest_currently_built_seq_tx,
            highest_previously_built_seq,
            metrics,
            state: Mutex::new(CheckpointServiceState::Unstarted((
                builder,
                aggregator,
                ckpt_state_hasher,
            ))),
        })
    }

    fn initialize_accumulator_account_metrics(
        state: &AuthorityState,
        epoch_store: &AuthorityPerEpochStore,
        metrics: &CheckpointMetrics,
    ) {
        if !epoch_store.protocol_config().enable_accumulators() {
            return;
        }

        let object_store = state.get_object_store();
        match accumulator_metadata::get_accumulator_object_count(object_store.as_ref()) {
            Ok(Some(count)) => metrics.initialize_accumulator_accounts_live(count),
            Ok(None) => {}
            Err(e) => fatal!("failed to initialize accumulator account metrics: {e}"),
        }
    }

    /// Starts the CheckpointService.
    ///
    /// This function blocks until the CheckpointBuilder re-builds all checkpoints that had
    /// been built before the most recent restart. You can think of this as a WAL replay
    /// operation. Upon startup, we may have a number of consensus commits and resulting
    /// checkpoints that were built but not committed to disk. We want to reprocess the
    /// commits and rebuild the checkpoints before starting normal operation.
    pub async fn spawn(
        &self,
        epoch_store: Arc<AuthorityPerEpochStore>,
        consensus_replay_waiter: Option<ReplayWaiter>,
    ) {
        let (builder, aggregator, state_hasher) = self.state.lock().take_unstarted();

        // Clean up state hashes computed after the last built checkpoint
        // This prevents ECMH divergence after fork recovery restarts

        // Note: there is a rare crash recovery edge case where we write the builder
        // summary, but crash before we can bump the highest executed checkpoint.
        // If we committed the builder summary, it was certified and unforked, so there
        // is no need to clear that state hash. If we do clear it, then checkpoint executor
        // will wait forever for checkpoint builder to produce the state hash, which will
        // never happen.
        let last_persisted_builder_seq = epoch_store
            .last_persisted_checkpoint_builder_summary()
            .expect("epoch should not have ended")
            .map(|s| s.summary.sequence_number);

        let last_executed_seq = self
            .tables
            .get_highest_executed_checkpoint()
            .expect("Failed to get highest executed checkpoint")
            .map(|checkpoint| *checkpoint.sequence_number());

        if let Some(last_committed_seq) = last_persisted_builder_seq.max(last_executed_seq) {
            if let Err(e) = builder
                .epoch_store
                .clear_state_hashes_after_checkpoint(last_committed_seq)
            {
                error!(
                    "Failed to clear state hashes after checkpoint {}: {:?}",
                    last_committed_seq, e
                );
            } else {
                info!(
                    "Cleared state hashes after checkpoint {} to ensure consistent ECMH computation",
                    last_committed_seq
                );
            }
        }

        let (builder_finished_tx, builder_finished_rx) = tokio::sync::oneshot::channel();

        let state_hasher_task = spawn_monitored_task!(state_hasher.run());
        let aggregator_task = spawn_monitored_task!(aggregator.run());

        spawn_monitored_task!(async move {
            epoch_store
                .within_alive_epoch(async move {
                    builder.run(consensus_replay_waiter).await;
                    builder_finished_tx.send(()).ok();
                })
                .await
                .ok();

            // state hasher will terminate as soon as it has finished processing all messages from builder
            state_hasher_task
                .await
                .expect("state hasher should exit normally");

            // builder must shut down before aggregator and state_hasher, since it sends
            // messages to them
            aggregator_task.abort();
            aggregator_task.await.ok();
        });

        // If this times out, the validator may still start up. The worst that can
        // happen is that we will crash later on instead of immediately. The eventual
        // crash would occur because we may be missing transactions that are below the
        // highest_synced_checkpoint watermark, which can cause a crash in
        // `CheckpointExecutor::extract_randomness_rounds`.
        let rebuild_timeout = if mysten_common::in_antithesis() {
            // Antithesis can pause nodes and executor threads throughout restart recovery.
            Duration::from_secs(240)
        } else {
            Duration::from_secs(120)
        };
        if tokio::time::timeout(rebuild_timeout, async move {
            tokio::select! {
                _ = builder_finished_rx => { debug!("CheckpointBuilder finished"); }
                _ = self.wait_for_rebuilt_checkpoints() => (),
            }
        })
        .await
        .is_err()
        {
            debug_fatal!("Timed out waiting for checkpoints to be rebuilt");
        }
    }
}

impl CheckpointService {
    /// Waits until all checkpoints had been built before the node restarted
    /// are rebuilt. This is required to preserve the invariant that all checkpoints
    /// (and their transactions) below the highest_synced_checkpoint watermark are
    /// available. Once the checkpoints are constructed, we can be sure that the
    /// transactions have also been executed.
    pub async fn wait_for_rebuilt_checkpoints(&self) {
        let highest_previously_built_seq = self.highest_previously_built_seq;
        let mut rx = self.highest_currently_built_seq_tx.subscribe();
        let mut highest_currently_built_seq = *rx.borrow_and_update();
        info!(
            "Waiting for checkpoints to be rebuilt, previously built seq: {highest_previously_built_seq}, currently built seq: {highest_currently_built_seq}"
        );
        loop {
            if highest_currently_built_seq >= highest_previously_built_seq {
                info!("Checkpoint rebuild complete");
                break;
            }
            rx.changed().await.unwrap();
            highest_currently_built_seq = *rx.borrow_and_update();
        }
    }

    #[cfg(test)]
    fn write_and_notify_checkpoint_for_testing(
        &self,
        epoch_store: &AuthorityPerEpochStore,
        checkpoint: PendingCheckpoint,
    ) -> SuiResult {
        use crate::authority::authority_per_epoch_store::consensus_quarantine::ConsensusCommitOutput;

        let mut output = ConsensusCommitOutput::new(0);
        epoch_store.write_pending_checkpoint(&mut output, &checkpoint);
        output.set_default_commit_stats_for_testing();
        epoch_store.push_consensus_output_for_tests(output);
        self.notify_checkpoint()?;
        Ok(())
    }
}

impl CheckpointServiceNotify for CheckpointService {
    fn notify_checkpoint_signature(&self, info: &CheckpointSignatureMessage) -> SuiResult {
        let sequence = info.summary.sequence_number;
        let signer = info.summary.auth_sig().authority.concise();

        if let Some(highest_verified_checkpoint) = self
            .tables
            .get_highest_verified_checkpoint()?
            .map(|x| *x.sequence_number())
            && sequence <= highest_verified_checkpoint
        {
            trace!(
                checkpoint_seq = sequence,
                "Ignore checkpoint signature from {} - already certified", signer,
            );
            self.metrics
                .last_ignored_checkpoint_signature_received
                .set(sequence as i64);
            return Ok(());
        }
        trace!(
            checkpoint_seq = sequence,
            "Received checkpoint signature, digest {} from {}",
            info.summary.digest(),
            signer,
        );
        self.metrics
            .last_received_checkpoint_signatures
            .with_label_values(&[&signer.to_string()])
            .set(sequence as i64);
        self.signature_sender.send(info.clone()).ok();
        Ok(())
    }

    fn notify_checkpoint(&self) -> SuiResult {
        self.notify_builder.notify_one();
        Ok(())
    }
}

// test helper
pub struct CheckpointServiceNoop {}
impl CheckpointServiceNotify for CheckpointServiceNoop {
    fn notify_checkpoint_signature(&self, _: &CheckpointSignatureMessage) -> SuiResult {
        Ok(())
    }

    fn notify_checkpoint(&self) -> SuiResult {
        Ok(())
    }
}

impl PendingCheckpoint {
    pub fn height(&self) -> CheckpointHeight {
        self.details.checkpoint_height
    }

    pub(crate) fn num_roots(&self) -> usize {
        self.roots.iter().map(|r| r.tx_roots.len()).sum()
    }
}

pin_project! {
    pub struct PollCounter<Fut> {
        #[pin]
        future: Fut,
        count: usize,
    }
}

impl<Fut> PollCounter<Fut> {
    pub fn new(future: Fut) -> Self {
        Self { future, count: 0 }
    }

    pub fn count(&self) -> usize {
        self.count
    }
}

impl<Fut: Future> Future for PollCounter<Fut> {
    type Output = (usize, Fut::Output);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        *this.count += 1;
        match this.future.poll(cx) {
            Poll::Ready(output) => Poll::Ready((*this.count, output)),
            Poll::Pending => Poll::Pending,
        }
    }
}

fn poll_count<Fut>(future: Fut) -> PollCounter<Fut> {
    PollCounter::new(future)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::authority::test_authority_builder::TestAuthorityBuilder;
    use futures::FutureExt as _;
    use futures::future::BoxFuture;
    use std::collections::HashMap;
    use std::ops::Deref;
    use sui_macros::sim_test;
    use sui_protocol_config::{Chain, ProtocolConfig};
    use sui_types::accumulator_event::AccumulatorEvent;
    use sui_types::base_types::{SequenceNumber, TransactionEffectsDigest};
    use sui_types::crypto::{KeypairTraits, Signature};
    use sui_types::effects::{TransactionEffects, TransactionEvents};
    use sui_types::messages_checkpoint::SignedCheckpointSummary;
    use sui_types::transaction::VerifiedTransaction;
    use tokio::sync::mpsc;

    fn control_cache_store() -> (tempfile::TempDir, Arc<CheckpointStore>) {
        // Synchronous TideHunter writes sync the containing directory as well;
        // keep the directory alive until the store has finished using it.
        let directory = tempfile::tempdir().unwrap();
        let store = CheckpointStore::new(directory.path(), Arc::new(PrunerWatermarks::default()));
        (directory, store)
    }

    fn control_cache_checkpoint(sequence: u64) -> VerifiedCheckpoint {
        control_cache_checkpoint_with_data(sequence, Vec::new())
    }

    fn control_cache_checkpoint_with_data(
        sequence: u64,
        version_specific_data: Vec<u8>,
    ) -> VerifiedCheckpoint {
        let (committee, keys) =
            sui_types::committee::Committee::new_simple_test_committee_of_size(1);
        let contents = CheckpointContents::new_with_digests_only_for_tests([
            sui_types::base_types::ExecutionDigests::random(),
        ]);
        let mut summary = CheckpointSummary::new(
            &ProtocolConfig::get_for_max_version_UNSAFE(),
            committee.epoch,
            sequence,
            1,
            &contents,
            None,
            GasCostSummary::default(),
            None,
            0,
            Vec::new(),
            Vec::new(),
        );
        summary.version_specific_data = version_specific_data;
        let signed = SignedCheckpointSummary::new(
            committee.epoch,
            summary.clone(),
            &keys[0],
            keys[0].public().into(),
        );
        VerifiedCheckpoint::new_unchecked(
            CertifiedCheckpointSummary::new(summary, vec![signed.into_sig()], &committee).unwrap(),
        )
    }

    // RocksDB reads ignore range deletions until compaction.
    #[cfg(tidehunter)]
    #[tokio::test]
    async fn prune_local_summaries_keeps_only_the_last_one() {
        let (_directory, store) = control_cache_store();
        let table = &store.tables.locally_computed_checkpoints;
        // More rows than one delete batch, and a first row above zero.
        let sequences = 5..1200;
        let summary = control_cache_checkpoint(0).data().clone();
        let mut batch = table.batch();
        batch
            .insert_batch(table, sequences.clone().map(|seq| (seq, summary.clone())))
            .unwrap();
        batch.write().unwrap();

        store.prune_local_summaries().unwrap();

        let left: Vec<u64> = table
            .safe_iter_with_bounds(None, None)
            .map(|row| row.unwrap().0)
            .collect();
        assert_eq!(left, vec![sequences.end - 1]);
    }

    #[tokio::test]
    async fn test_checkpoint_control_cache_mutations_and_reset() {
        let (_directory, store) = control_cache_store();
        assert_eq!(
            store.get_highest_executed_checkpoint_seq_number().unwrap(),
            None
        );
        let first = control_cache_checkpoint(0);
        let second = control_cache_checkpoint(1);
        store.insert_verified_checkpoint(&first).unwrap();
        store.insert_verified_checkpoint(&second).unwrap();
        store.update_highest_verified_checkpoint(&first).unwrap();
        assert_eq!(
            store
                .get_highest_verified_checkpoint()
                .unwrap()
                .unwrap()
                .digest(),
            second.digest()
        );
        store.update_highest_synced_checkpoint(&second).unwrap();
        store.update_highest_executed_checkpoint(&first).unwrap();
        store.update_highest_executed_checkpoint(&second).unwrap();
        assert_eq!(
            store.notify_read_executed_checkpoint(1).await.digest(),
            second.digest()
        );
        assert_eq!(
            store.notify_read_synced_checkpoint(1).await.digest(),
            second.digest()
        );
        store
            .set_highest_executed_checkpoint_subtle(&first)
            .unwrap();
        store.update_highest_synced_checkpoint(&first).unwrap();
        assert_eq!(
            store.get_highest_executed_checkpoint_seq_number().unwrap(),
            Some(0)
        );
        assert_eq!(
            store.get_highest_synced_checkpoint_seq_number().unwrap(),
            Some(0)
        );
        assert_eq!(
            store
                .get_checkpoint_by_sequence_number(0)
                .unwrap()
                .unwrap()
                .digest(),
            first.digest()
        );
        assert_eq!(store.sequence_read_cache.lock().len(), 1);
        store.reset_db_for_execution_since_genesis().unwrap();
        assert!(store.get_highest_executed_checkpoint().unwrap().is_none());
        assert_eq!(store.sequence_read_cache.lock().len(), 0);
        assert_eq!(
            store
                .get_checkpoint_by_sequence_number(0)
                .unwrap()
                .unwrap()
                .digest(),
            first.digest()
        );
        assert_eq!(
            store.checkpoint_sequence_lookup_cache_counts(),
            (0, 2, 2, 0)
        );
        store.update_highest_executed_checkpoint(&first).unwrap();
        assert_eq!(
            store
                .get_highest_executed_checkpoint()
                .unwrap()
                .unwrap()
                .digest(),
            first.digest()
        );
    }

    #[tokio::test]
    async fn test_checkpoint_control_cache_recovery_both_constructors() {
        for checkpoint_handler in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let checkpoint = control_cache_checkpoint(9);
            {
                let store =
                    CheckpointStore::new(directory.path(), Arc::new(PrunerWatermarks::default()));
                store.insert_verified_checkpoint(&checkpoint).unwrap();
                store.update_highest_synced_checkpoint(&checkpoint).unwrap();
                store
                    .set_highest_executed_checkpoint_subtle(&checkpoint)
                    .unwrap();
                store.update_highest_pruned_checkpoint(&checkpoint).unwrap();
                #[cfg(tidehunter)]
                {
                    let database = store.tables.certified_checkpoints.db.clone();
                    drop(store);
                    database.wait_for_tidehunter_background_threads().unwrap();
                }
            }
            let reopened = if checkpoint_handler {
                CheckpointStore::new_for_db_checkpoint_handler(directory.path())
            } else {
                CheckpointStore::new(directory.path(), Arc::new(PrunerWatermarks::default()))
            };
            assert!(
                reopened
                    .control_cache
                    .lock()
                    .contains_summary(checkpoint.digest())
            );
            assert_eq!(
                reopened
                    .get_highest_verified_checkpoint()
                    .unwrap()
                    .unwrap()
                    .digest(),
                checkpoint.digest()
            );
            assert_eq!(
                reopened
                    .get_highest_synced_checkpoint()
                    .unwrap()
                    .unwrap()
                    .digest(),
                checkpoint.digest()
            );
            assert_eq!(
                reopened
                    .get_highest_executed_checkpoint()
                    .unwrap()
                    .unwrap()
                    .digest(),
                checkpoint.digest()
            );
            assert_eq!(
                reopened.get_highest_pruned_checkpoint_seq_number().unwrap(),
                Some(9)
            );
        }
    }

    #[tokio::test]
    async fn test_checkpoint_control_cache_pruning_and_missing_summary() {
        let (_directory, store) = control_cache_store();
        let checkpoint = control_cache_checkpoint(7);
        store
            .set_highest_executed_checkpoint_subtle(&checkpoint)
            .unwrap();
        assert!(store.get_highest_executed_checkpoint().unwrap().is_none());
        store.insert_certified_checkpoint(&checkpoint).unwrap();
        assert_eq!(
            store
                .get_checkpoint_by_sequence_number(7)
                .unwrap()
                .unwrap()
                .digest(),
            checkpoint.digest()
        );
        assert!(
            store
                .get_checkpoint_by_sequence_number(8)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store
                .get_highest_executed_checkpoint()
                .unwrap()
                .unwrap()
                .digest(),
            checkpoint.digest()
        );
        store
            .checkpoint_prune_batch(7, vec![*checkpoint.digest()], &[])
            .unwrap()
            .write()
            .unwrap();
        assert!(
            store
                .get_checkpoint_by_digest(checkpoint.digest())
                .unwrap()
                .is_none()
        );
        assert!(store.get_highest_executed_checkpoint().unwrap().is_none());
        assert_eq!(
            store.get_highest_pruned_checkpoint_seq_number().unwrap(),
            Some(7)
        );
        assert!(
            store
                .get_checkpoint_by_sequence_number(7)
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .get_checkpoint_by_digest(checkpoint.digest())
                .unwrap()
                .is_none()
        );
        let notified = tokio::time::timeout(
            Duration::from_secs(10),
            store.notify_read_executed_checkpoint(7),
        )
        .await
        .expect("notification must retain the certified-sequence fallback after digest pruning");
        assert_eq!(notified.digest(), checkpoint.digest());
        for sequence in 8..24 {
            store
                .insert_certified_checkpoint(&control_cache_checkpoint(sequence))
                .unwrap();
        }
        assert_eq!(store.control_cache.lock().summary_count(), 8);
        assert!(store.control_cache.lock().summary_bytes() <= 1024 * 1024);
    }

    #[tokio::test]
    async fn test_checkpoint_sequence_cache_byte_eviction_and_oversize_rejection() {
        let first = control_cache_checkpoint_with_data(30, vec![0; 400 * 1024]);
        let second = control_cache_checkpoint_with_data(31, vec![1; 400 * 1024]);
        let third = control_cache_checkpoint_with_data(32, vec![2; 400 * 1024]);
        let mut cache = control_cache::ControlCache::default();
        for checkpoint in [&first, &second, &third] {
            cache.cache_summary(checkpoint);
        }

        assert_eq!(cache.summary_count(), 2);
        assert!(cache.summary_bytes() <= 1024 * 1024);
        assert!(!cache.contains_summary(first.digest()));
        assert!(cache.contains_summary(third.digest()));

        let oversized = control_cache_checkpoint_with_data(33, vec![3; 1024 * 1024 + 1]);
        let mut oversized_cache = control_cache::ControlCache::default();
        oversized_cache.cache_summary(&oversized);
        assert_eq!(oversized_cache.summary_count(), 0);
        assert_eq!(oversized_cache.summary_bytes(), 0);
        assert!(!oversized_cache.contains_summary(oversized.digest()));
        let mut read_cache = control_cache::SequenceReadCache::default();
        for checkpoint in [&first, &second, &third] {
            let token = read_cache
                .begin_refill(*checkpoint.sequence_number())
                .unwrap();
            let bytes = control_cache::SequenceReadCache::canonical_bytes(checkpoint).unwrap();
            read_cache.cache_refill(
                *checkpoint.sequence_number(),
                &token,
                checkpoint.clone(),
                bytes,
            );
        }
        assert_eq!(read_cache.len(), 2);
        assert!(read_cache.bytes() <= 1024 * 1024);
        assert!(read_cache.get(30).is_none());

        assert!(control_cache::SequenceReadCache::canonical_bytes(&oversized).is_none());
        assert_eq!(read_cache.len(), 2);
        assert!(read_cache.bytes() <= 1024 * 1024);
    }

    #[test]
    fn sequence_read_cache_reuses_summaries_within_byte_budget() {
        const BYTE_LIMIT: usize = 1024 * 1024;
        let target_bytes = BYTE_LIMIT / 8;
        let mut cache = control_cache::SequenceReadCache::default();
        let mut checkpoints = Vec::new();
        let mut charged_bytes = 0;

        for sequence in 0..u64::try_from(target_bytes).unwrap() {
            if charged_bytes >= target_bytes {
                break;
            }
            let checkpoint = control_cache_checkpoint(sequence);
            let bytes = control_cache::SequenceReadCache::canonical_bytes(&checkpoint).unwrap();
            assert!(bytes > 0);
            assert!(charged_bytes + bytes <= BYTE_LIMIT);
            let token = cache.begin_refill(sequence).unwrap();
            cache.cache_refill(sequence, &token, checkpoint.clone(), bytes);
            charged_bytes += bytes;
            checkpoints.push(checkpoint);
        }

        assert!(charged_bytes >= target_bytes);
        assert_eq!(cache.bytes(), charged_bytes);
        assert_eq!(cache.len(), checkpoints.len());
        for checkpoint in &checkpoints {
            assert_eq!(
                cache.get(*checkpoint.sequence_number()).unwrap().digest(),
                checkpoint.digest()
            );
        }
    }
    #[tokio::test]
    async fn test_sequence_cache_refill_tokens_are_key_scoped_and_mutation_fenced() {
        let checkpoint = control_cache_checkpoint(34);
        let sequence = *checkpoint.sequence_number();
        let mut cache = control_cache::SequenceReadCache::default();
        let stale_token = cache.begin_refill(sequence).unwrap();
        let _parallel_refill = cache.begin_refill(sequence).unwrap();
        let bytes = control_cache::SequenceReadCache::canonical_bytes(&checkpoint).unwrap();
        cache.cache_refill(sequence, &stale_token, checkpoint.clone(), bytes);
        assert_eq!(cache.get(sequence).unwrap().digest(), checkpoint.digest());

        cache.begin_mutation(sequence);
        assert!(cache.begin_refill(sequence).is_none());
        cache.cache_refill(sequence, &stale_token, checkpoint.clone(), bytes);
        assert_eq!(cache.len(), 0);
        cache.finish_mutation(sequence);

        let other_sequence = sequence + 1;
        let other_checkpoint = control_cache_checkpoint(other_sequence);
        let other_token = cache.begin_refill(other_sequence).unwrap();
        cache.begin_mutation(sequence);
        let other_bytes =
            control_cache::SequenceReadCache::canonical_bytes(&other_checkpoint).unwrap();
        cache.cache_refill(
            other_sequence,
            &other_token,
            other_checkpoint.clone(),
            other_bytes,
        );
        assert_eq!(
            cache.get(other_sequence).unwrap().digest(),
            other_checkpoint.digest()
        );
        cache.finish_mutation(sequence);
    }

    #[tokio::test]
    async fn test_sequence_read_cache_survives_unrelated_producer_inserts() {
        let (_directory, store) = control_cache_store();
        let checkpoint = control_cache_checkpoint(100);
        store.insert_certified_checkpoint(&checkpoint).unwrap();
        assert_eq!(
            store
                .get_checkpoint_by_sequence_number(100)
                .unwrap()
                .unwrap()
                .digest(),
            checkpoint.digest()
        );

        for sequence in 101..=125 {
            store
                .insert_certified_checkpoint(&control_cache_checkpoint(sequence))
                .unwrap();
        }

        assert_eq!(
            store
                .get_checkpoint_by_sequence_number(100)
                .unwrap()
                .unwrap()
                .digest(),
            checkpoint.digest()
        );
        assert_eq!(
            store.checkpoint_sequence_lookup_cache_counts(),
            (1, 1, 1, 0)
        );
        assert_eq!(store.sequence_read_cache.lock().len(), 1);
    }

    #[tokio::test]
    async fn test_checkpoint_sequence_cache_observes_overwrite() {
        let (_directory, store) = control_cache_store();
        let original = control_cache_checkpoint(12);
        let replacement = control_cache_checkpoint(12);
        store.insert_certified_checkpoint(&original).unwrap();
        store.insert_certified_checkpoint(&replacement).unwrap();
        assert_ne!(original.digest(), replacement.digest());
        assert_eq!(
            store
                .get_checkpoint_by_sequence_number(12)
                .unwrap()
                .unwrap()
                .digest(),
            replacement.digest()
        );
        assert_eq!(
            store
                .get_checkpoint_by_digest(original.digest())
                .unwrap()
                .unwrap()
                .digest(),
            original.digest()
        );
        assert_eq!(
            store
                .get_checkpoint_by_sequence_number(12)
                .unwrap()
                .unwrap()
                .digest(),
            replacement.digest()
        );
    }

    #[tokio::test]
    async fn test_sequence_lookup_does_not_refill_overwritten_checkpoint() {
        let (_directory, store) = control_cache_store();
        let old = control_cache_checkpoint(40);
        let replacement = control_cache_checkpoint(40);
        store.insert_certified_checkpoint(&old).unwrap();
        store.control_cache.lock().clear_summaries();

        let loader_started = Arc::new(std::sync::Barrier::new(2));
        let allow_loader_return = Arc::new(std::sync::Barrier::new(2));
        let worker_store = store.clone();
        let worker_started = loader_started.clone();
        let worker_return = allow_loader_return.clone();
        let worker_old = old.clone();
        let worker = std::thread::spawn(move || {
            worker_store
                .get_checkpoint_by_sequence_number_with_loader(40, || {
                    worker_started.wait();
                    worker_return.wait();
                    Ok(Some(worker_old))
                })
                .unwrap()
                .unwrap()
        });

        loader_started.wait();
        store.insert_certified_checkpoint(&replacement).unwrap();
        allow_loader_return.wait();
        assert_eq!(worker.join().unwrap().digest(), old.digest());
        assert_eq!(store.sequence_read_cache.lock().len(), 0);
        assert_eq!(store.control_cache.lock().summary_count(), 1);
        assert_eq!(
            store
                .get_checkpoint_by_sequence_number(40)
                .unwrap()
                .unwrap()
                .digest(),
            replacement.digest()
        );
        assert_eq!(store.sequence_read_cache.lock().len(), 1);
    }

    #[tokio::test]
    async fn test_sequence_lookup_does_not_refill_pruned_digest() {
        let (_directory, store) = control_cache_store();
        let checkpoint = control_cache_checkpoint(41);
        store.insert_certified_checkpoint(&checkpoint).unwrap();
        store.control_cache.lock().clear_summaries();

        let loader_started = Arc::new(std::sync::Barrier::new(2));
        let allow_loader_return = Arc::new(std::sync::Barrier::new(2));
        let worker_store = store.clone();
        let worker_started = loader_started.clone();
        let worker_return = allow_loader_return.clone();
        let worker_checkpoint = checkpoint.clone();
        let worker = std::thread::spawn(move || {
            worker_store
                .get_checkpoint_by_sequence_number_with_loader(41, || {
                    worker_started.wait();
                    worker_return.wait();
                    Ok(Some(worker_checkpoint))
                })
                .unwrap()
                .unwrap()
        });

        loader_started.wait();
        store
            .checkpoint_prune_batch(41, vec![*checkpoint.digest()], &[])
            .unwrap()
            .write()
            .unwrap();
        allow_loader_return.wait();
        assert_eq!(worker.join().unwrap().digest(), checkpoint.digest());
        assert_eq!(store.control_cache.lock().summary_count(), 0);
        assert!(
            store
                .get_checkpoint_by_digest(checkpoint.digest())
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store
                .get_checkpoint_by_sequence_number(41)
                .unwrap()
                .unwrap()
                .digest(),
            checkpoint.digest()
        );
        assert_eq!(
            store.checkpoint_sequence_lookup_cache_counts(),
            (1, 1, 1, 0)
        );
        assert!(
            store
                .get_checkpoint_by_digest(checkpoint.digest())
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_checkpoint_sequence_lookup_does_not_wait_for_control_cache() {
        let (_directory, store) = control_cache_store();
        let checkpoint = control_cache_checkpoint(14);
        store.insert_certified_checkpoint(&checkpoint).unwrap();

        assert_eq!(
            store
                .get_checkpoint_by_sequence_number(14)
                .unwrap()
                .unwrap()
                .digest(),
            checkpoint.digest()
        );
        let cache_guard = store.control_cache.lock();
        let worker_store = store.clone();
        let (sender, receiver) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let result = worker_store
                .get_checkpoint_by_sequence_number(14)
                .ok()
                .flatten()
                .map(|checkpoint| *checkpoint.digest());
            sender.send(result).unwrap();
        });
        let result = receiver.recv_timeout(Duration::from_secs(5));
        drop(cache_guard);
        worker.join().unwrap();
        assert_eq!(result.unwrap(), Some(*checkpoint.digest()));
        assert_eq!(
            store.checkpoint_sequence_lookup_cache_counts(),
            (1, 1, 1, 0)
        );
    }

    #[tokio::test]
    async fn test_checkpoint_control_write_failure_clears_summary_cache() {
        let (_directory, store) = control_cache_store();
        let checkpoint = control_cache_checkpoint(42);
        store.insert_certified_checkpoint(&checkpoint).unwrap();
        store
            .get_checkpoint_by_sequence_number(*checkpoint.sequence_number())
            .unwrap();
        assert_eq!(store.sequence_read_cache.lock().len(), 1);
        {
            let mut cache = store.control_cache.lock();
            assert!(cache.contains_summary(checkpoint.digest()));
            assert!(
                store
                    .persist_watermark_with(
                        &mut cache,
                        CheckpointWatermark::HighestSynced,
                        Some((*checkpoint.sequence_number(), *checkpoint.digest())),
                        || Err(TypedStoreError::SerializationError(
                            "injected durable failure".to_owned(),
                        )),
                    )
                    .is_err()
            );
            assert_eq!(cache.summary_count(), 0);
            assert_eq!(store.sequence_read_cache.lock().len(), 0);
        }
        assert_eq!(
            store
                .get_checkpoint_by_digest(checkpoint.digest())
                .unwrap()
                .unwrap()
                .digest(),
            checkpoint.digest()
        );
    }

    #[tokio::test]
    async fn test_checkpoint_control_cache_concurrent_verified_updates() {
        let (_directory, store) = control_cache_store();
        let checkpoints: Vec<_> = (0..16).map(control_cache_checkpoint).collect();
        for checkpoint in &checkpoints {
            store.insert_certified_checkpoint(checkpoint).unwrap();
        }
        let barrier = Arc::new(std::sync::Barrier::new(checkpoints.len()));
        let threads: Vec<_> = checkpoints
            .into_iter()
            .map(|checkpoint| {
                let store = store.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    store
                        .update_highest_verified_checkpoint(&checkpoint)
                        .unwrap();
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(
            *store
                .get_highest_verified_checkpoint()
                .unwrap()
                .unwrap()
                .sequence_number(),
            15
        );
        assert_eq!(
            store
                .tables
                .watermarks
                .get(&CheckpointWatermark::HighestVerified)
                .unwrap()
                .unwrap()
                .0,
            15
        );
    }

    #[cfg(tidehunter)]
    #[tokio::test]
    async fn test_checkpoint_control_cache_epoch_relocation_invalidation() {
        let (_directory, store) = control_cache_store();
        let checkpoint = control_cache_checkpoint(1);
        store.insert_verified_checkpoint(&checkpoint).unwrap();
        assert!(
            store
                .control_cache
                .lock()
                .contains_summary(checkpoint.digest())
        );
        store.get_checkpoint_by_sequence_number(1).unwrap().unwrap();
        assert_eq!(store.sequence_read_cache.lock().len(), 1);
        store
            .pruner_watermarks
            .epoch_id
            .store(1, std::sync::atomic::Ordering::Relaxed);
        // Relocation may not yet have removed the durable row, but an eligible
        // old summary must be checked in storage on each read.
        assert!(
            store
                .get_checkpoint_by_sequence_number(1)
                .unwrap()
                .is_some()
        );
        assert_eq!(store.sequence_read_cache.lock().len(), 0);
        store.get_highest_verified_checkpoint().unwrap();
        assert!(
            !store
                .control_cache
                .lock()
                .contains_summary(checkpoint.digest())
        );
    }

    #[tokio::test]
    async fn test_clear_locally_computed_checkpoints_from_deletes_inclusive_range() {
        let store = CheckpointStore::new_for_tests();
        let protocol = sui_protocol_config::ProtocolConfig::get_for_max_version_UNSAFE();
        for seq in 70u64..=80u64 {
            let contents =
                sui_types::messages_checkpoint::CheckpointContents::new_with_digests_only_for_tests(
                    [sui_types::base_types::ExecutionDigests::new(
                        sui_types::digests::TransactionDigest::random(),
                        sui_types::digests::TransactionEffectsDigest::ZERO,
                    )],
                );
            let summary = sui_types::messages_checkpoint::CheckpointSummary::new(
                &protocol,
                0,
                seq,
                0,
                &contents,
                None,
                sui_types::gas::GasCostSummary::default(),
                None,
                0,
                Vec::new(),
                Vec::new(),
            );
            store
                .tables
                .locally_computed_checkpoints
                .insert(&seq, &summary)
                .unwrap();
        }

        store
            .clear_locally_computed_checkpoints_from(76)
            .expect("clear should succeed");

        // Explicit boundary checks: 75 must remain, 76 must be deleted
        assert!(
            store
                .tables
                .locally_computed_checkpoints
                .get(&75)
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .tables
                .locally_computed_checkpoints
                .get(&76)
                .unwrap()
                .is_none()
        );

        for seq in 70u64..76u64 {
            assert!(
                store
                    .tables
                    .locally_computed_checkpoints
                    .get(&seq)
                    .unwrap()
                    .is_some()
            );
        }
        for seq in 76u64..=80u64 {
            assert!(
                store
                    .tables
                    .locally_computed_checkpoints
                    .get(&seq)
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn test_fork_detection_storage() {
        let store = CheckpointStore::new_for_tests();
        store.set_binary_version("v1");
        // checkpoint fork
        let seq_num = 42;
        let digest = CheckpointDigest::random();
        let certified_digest = CheckpointDigest::random();

        assert!(store.get_checkpoint_fork_detected().unwrap().is_none());

        store
            .record_checkpoint_fork_detected(seq_num, digest, Some(certified_digest))
            .unwrap();

        let retrieved = store.get_checkpoint_fork_detected().unwrap();
        assert!(retrieved.is_some());
        let info = retrieved.unwrap();
        assert_eq!(info.checkpoint_seq, seq_num);
        assert_eq!(info.checkpoint_digest, digest);
        assert_eq!(info.certified_checkpoint_digest, Some(certified_digest));
        assert_eq!(info.binary_version, "v1");

        store.clear_checkpoint_fork_detected().unwrap();
        assert!(store.get_checkpoint_fork_detected().unwrap().is_none());

        // txn fork
        let tx_digest = TransactionDigest::random();
        let expected_effects = TransactionEffectsDigest::random();
        let actual_effects = TransactionEffectsDigest::random();

        assert!(store.get_transaction_fork_detected().unwrap().is_none());

        store
            .record_transaction_fork_detected(tx_digest, expected_effects, actual_effects, Some(7))
            .unwrap();

        let retrieved = store.get_transaction_fork_detected().unwrap();
        assert!(retrieved.is_some());
        let info = retrieved.unwrap();
        assert_eq!(info.tx_digest, tx_digest);
        assert_eq!(info.expected_effects_digest, expected_effects);
        assert_eq!(info.actual_effects_digest, actual_effects);
        assert_eq!(info.certified_checkpoint_seq, Some(7));
        assert_eq!(info.binary_version, "v1");

        store.clear_transaction_fork_detected().unwrap();
        assert!(store.get_transaction_fork_detected().unwrap().is_none());
    }

    #[sim_test]
    pub async fn checkpoint_builder_test() {
        telemetry_subscribers::init_for_testing();

        let mut protocol_config = ProtocolConfig::get_for_version(140.into(), Chain::Unknown);
        protocol_config.disable_accumulators_for_testing();
        // This fixture supplies historical effects dependencies rather than consensus input order.
        protocol_config.set_disable_effects_tx_dependencies_for_testing(false);
        let state = TestAuthorityBuilder::new()
            .with_protocol_config(protocol_config)
            .build()
            .await;

        let dummy_tx = VerifiedTransaction::new_authenticator_state_update(
            0,
            0,
            vec![],
            SequenceNumber::new(),
        );

        for i in 0..20 {
            state
                .database_for_testing()
                .perpetual_tables
                .transactions
                .insert(&d(i), dummy_tx.serializable_ref())
                .unwrap();
        }

        let mut store = HashMap::<TransactionDigest, TransactionEffects>::new();
        commit_cert_for_test(
            &mut store,
            state.clone(),
            d(1),
            vec![d(2), d(3)],
            GasCostSummary::new(11, 12, 11, 1),
        );
        commit_cert_for_test(
            &mut store,
            state.clone(),
            d(2),
            vec![d(3), d(4)],
            GasCostSummary::new(21, 22, 21, 1),
        );
        commit_cert_for_test(
            &mut store,
            state.clone(),
            d(3),
            vec![],
            GasCostSummary::new(31, 32, 31, 1),
        );
        commit_cert_for_test(
            &mut store,
            state.clone(),
            d(4),
            vec![],
            GasCostSummary::new(41, 42, 41, 1),
        );
        for i in [5, 6, 7, 10, 11, 12, 13] {
            commit_cert_for_test(
                &mut store,
                state.clone(),
                d(i),
                vec![],
                GasCostSummary::new(41, 42, 41, 1),
            );
        }
        for i in [15, 16, 17] {
            commit_cert_for_test(
                &mut store,
                state.clone(),
                d(i),
                vec![],
                GasCostSummary::new(51, 52, 51, 1),
            );
        }
        let all_digests: Vec<_> = store.keys().copied().collect();
        for digest in all_digests {
            let signature = Signature::Ed25519SuiSignature(Default::default()).into();
            state
                .epoch_store_for_testing()
                .test_insert_user_signature(digest, vec![(signature, None)]);
        }

        let (output, mut result) = mpsc::channel::<(CheckpointContents, CheckpointSummary)>(10);
        let (certified_output, mut certified_result) =
            mpsc::channel::<CertifiedCheckpointSummary>(10);
        let store = Arc::new(store);

        let ckpt_dir = tempfile::tempdir().unwrap();
        let checkpoint_store =
            CheckpointStore::new(ckpt_dir.path(), Arc::new(PrunerWatermarks::default()));
        let epoch_store = state.epoch_store_for_testing();

        let global_state_hasher = Arc::new(GlobalStateHasher::new_for_tests(
            state.get_global_state_hash_store().clone(),
        ));

        let checkpoint_service = CheckpointService::build(
            state.clone(),
            checkpoint_store,
            epoch_store.clone(),
            store,
            Arc::downgrade(&global_state_hasher),
            Box::new(output),
            Box::new(certified_output),
            CheckpointMetrics::new_for_tests(),
        );
        checkpoint_service.spawn(epoch_store.clone(), None).await;

        checkpoint_service
            .write_and_notify_checkpoint_for_testing(&epoch_store, p(0, vec![4], 0))
            .unwrap();
        checkpoint_service
            .write_and_notify_checkpoint_for_testing(&epoch_store, p(1, vec![1, 3], 2000))
            .unwrap();
        checkpoint_service
            .write_and_notify_checkpoint_for_testing(&epoch_store, p(2, vec![10, 11, 12, 13], 3000))
            .unwrap();
        checkpoint_service
            .write_and_notify_checkpoint_for_testing(&epoch_store, p(3, vec![15, 16, 17], 4000))
            .unwrap();
        checkpoint_service
            .write_and_notify_checkpoint_for_testing(&epoch_store, p(4, vec![5], 4001))
            .unwrap();
        checkpoint_service
            .write_and_notify_checkpoint_for_testing(&epoch_store, p(5, vec![6], 5000))
            .unwrap();

        let (c1c, c1s) = result.recv().await.unwrap();
        let (c2c, c2s) = result.recv().await.unwrap();

        let c1t = c1c.iter().map(|d| d.transaction).collect::<Vec<_>>();
        let c2t = c2c.iter().map(|d| d.transaction).collect::<Vec<_>>();
        assert_eq!(c1t, vec![d(4)]);
        assert_eq!(c1s.previous_digest, None);
        assert_eq!(c1s.sequence_number, 0);
        assert_eq!(
            c1s.epoch_rolling_gas_cost_summary,
            GasCostSummary::new(41, 42, 41, 1)
        );

        // Causal order places d(3) before d(1), which depends on it.
        assert_eq!(c2t, vec![d(3), d(1)]);
        assert_eq!(c2s.previous_digest, Some(c1s.digest()));
        assert_eq!(c2s.sequence_number, 1);
        assert_eq!(
            c2s.epoch_rolling_gas_cost_summary,
            GasCostSummary::new(83, 86, 83, 3)
        );

        // Each pending checkpoint produces exactly one checkpoint; splitting is
        // done in the consensus handler.
        let (c3c, c3s) = result.recv().await.unwrap();
        let c3t = c3c.iter().map(|d| d.transaction).collect::<Vec<_>>();
        assert_eq!(c3s.sequence_number, 2);
        assert_eq!(c3s.previous_digest, Some(c2s.digest()));
        assert_eq!(c3t, vec![d(10), d(11), d(12), d(13)]);

        let (c4c, c4s) = result.recv().await.unwrap();
        let c4t = c4c.iter().map(|d| d.transaction).collect::<Vec<_>>();
        assert_eq!(c4s.sequence_number, 3);
        assert_eq!(c4s.previous_digest, Some(c3s.digest()));
        assert_eq!(c4t, vec![d(15), d(16), d(17)]);

        let (c5c, c5s) = result.recv().await.unwrap();
        let c5t = c5c.iter().map(|d| d.transaction).collect::<Vec<_>>();
        assert_eq!(c5s.sequence_number, 4);
        assert_eq!(c5s.previous_digest, Some(c4s.digest()));
        assert_eq!(c5t, vec![d(5)]);

        let (c6c, c6s) = result.recv().await.unwrap();
        let c6t = c6c.iter().map(|d| d.transaction).collect::<Vec<_>>();
        assert_eq!(c6s.sequence_number, 5);
        assert_eq!(c6s.previous_digest, Some(c5s.digest()));
        assert_eq!(c6t, vec![d(6)]);

        let c1ss = SignedCheckpointSummary::new(c1s.epoch, c1s, state.secret.deref(), state.name);
        let c2ss = SignedCheckpointSummary::new(c2s.epoch, c2s, state.secret.deref(), state.name);

        checkpoint_service
            .notify_checkpoint_signature(&CheckpointSignatureMessage { summary: c2ss })
            .unwrap();
        checkpoint_service
            .notify_checkpoint_signature(&CheckpointSignatureMessage { summary: c1ss })
            .unwrap();

        let c1sc = certified_result.recv().await.unwrap();
        let c2sc = certified_result.recv().await.unwrap();
        assert_eq!(c1sc.sequence_number, 0);
        assert_eq!(c2sc.sequence_number, 1);
    }

    impl TransactionCacheRead for HashMap<TransactionDigest, TransactionEffects> {
        fn notify_read_executed_effects_may_fail(
            &self,
            _: &str,
            digests: &[TransactionDigest],
        ) -> BoxFuture<'_, SuiResult<Vec<TransactionEffects>>> {
            std::future::ready(Ok(digests
                .iter()
                .map(|d| self.get(d).expect("effects not found").clone())
                .collect()))
            .boxed()
        }

        fn notify_read_executed_effects_digests(
            &self,
            _: &str,
            digests: &[TransactionDigest],
        ) -> BoxFuture<'_, Vec<TransactionEffectsDigest>> {
            std::future::ready(
                digests
                    .iter()
                    .map(|d| {
                        self.get(d)
                            .map(|fx| fx.digest())
                            .expect("effects not found")
                    })
                    .collect(),
            )
            .boxed()
        }

        fn multi_get_executed_effects(
            &self,
            digests: &[TransactionDigest],
        ) -> Vec<Option<TransactionEffects>> {
            digests.iter().map(|d| self.get(d).cloned()).collect()
        }

        // Unimplemented methods - its unfortunate to have this big blob of useless code, but it wasn't
        // worth it to keep EffectsNotifyRead around just for these tests, as it caused a ton of
        // complication in non-test code. (e.g. had to implement EFfectsNotifyRead for all
        // ExecutionCacheRead implementors).

        fn multi_get_transaction_blocks(
            &self,
            _: &[TransactionDigest],
        ) -> Vec<Option<Arc<VerifiedTransaction>>> {
            unimplemented!()
        }

        fn multi_get_executed_effects_digests(
            &self,
            _: &[TransactionDigest],
        ) -> Vec<Option<TransactionEffectsDigest>> {
            unimplemented!()
        }

        fn multi_get_effects(
            &self,
            _: &[TransactionEffectsDigest],
        ) -> Vec<Option<TransactionEffects>> {
            unimplemented!()
        }

        fn multi_get_events(&self, _: &[TransactionDigest]) -> Vec<Option<TransactionEvents>> {
            unimplemented!()
        }

        fn take_accumulator_events(&self, _: &TransactionDigest) -> Option<Vec<AccumulatorEvent>> {
            unimplemented!()
        }

        fn get_unchanged_loaded_runtime_objects(
            &self,
            _digest: &TransactionDigest,
        ) -> Option<Vec<sui_types::storage::ObjectKey>> {
            unimplemented!()
        }

        fn transaction_executed_in_last_epoch(&self, _: &TransactionDigest, _: EpochId) -> bool {
            unimplemented!()
        }

        fn get_highest_pruned_effects_checkpoint(&self) -> Option<CheckpointSequenceNumber> {
            unimplemented!()
        }
    }

    #[async_trait::async_trait]
    impl CheckpointOutput for mpsc::Sender<(CheckpointContents, CheckpointSummary)> {
        async fn checkpoint_created(
            &self,
            summary: &CheckpointSummary,
            contents: &CheckpointContents,
            _epoch_store: &Arc<AuthorityPerEpochStore>,
            _checkpoint_store: &Arc<CheckpointStore>,
        ) -> SuiResult {
            self.try_send((contents.clone(), summary.clone())).unwrap();
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl CertifiedCheckpointOutput for mpsc::Sender<CertifiedCheckpointSummary> {
        async fn certified_checkpoint_created(
            &self,
            summary: &CertifiedCheckpointSummary,
        ) -> SuiResult {
            self.try_send(summary.clone()).unwrap();
            Ok(())
        }
    }

    fn p(i: u64, t: Vec<u8>, timestamp_ms: u64) -> PendingCheckpoint {
        PendingCheckpoint {
            roots: vec![CheckpointRoots {
                tx_roots: t
                    .into_iter()
                    .map(|t| TransactionKey::Digest(d(t)))
                    .collect(),
                settlement_root: None,
                height: i,
            }],
            details: PendingCheckpointInfo {
                timestamp_ms,
                last_of_epoch: false,
                checkpoint_height: i,
                consensus_commit_ref: CommitRef::default(),
                rejected_transactions_digest: Digest::default(),
                checkpoint_seq: i,
            },
        }
    }

    fn d(i: u8) -> TransactionDigest {
        let mut bytes: [u8; 32] = Default::default();
        bytes[0] = i;
        TransactionDigest::new(bytes)
    }

    fn e(
        transaction_digest: TransactionDigest,
        dependencies: Vec<TransactionDigest>,
        gas_used: GasCostSummary,
    ) -> TransactionEffects {
        let mut effects = TransactionEffects::default();
        *effects.transaction_digest_mut_for_testing() = transaction_digest;
        *effects.dependencies_mut_for_testing() = dependencies;
        *effects.gas_cost_summary_mut_for_testing() = gas_used;
        effects
    }

    fn commit_cert_for_test(
        store: &mut HashMap<TransactionDigest, TransactionEffects>,
        state: Arc<AuthorityState>,
        digest: TransactionDigest,
        dependencies: Vec<TransactionDigest>,
        gas_used: GasCostSummary,
    ) {
        let epoch_store = state.epoch_store_for_testing();
        let effects = e(digest, dependencies, gas_used);
        store.insert(digest, effects.clone());
        epoch_store.insert_executed_in_epoch(&digest);
    }
}
