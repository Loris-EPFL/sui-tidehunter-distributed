// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn highest_pruned(store: &CheckpointStore) -> (CheckpointSequenceNumber, CheckpointDigest) {
    store
        .tables
        .watermarks
        .get(&CheckpointWatermark::HighestPruned)
        .expect("read the highest-pruned watermark")
        .expect("pruning must publish the highest-pruned watermark")
}

/// The pruned watermark's digest is informational, but two stores that prune the
/// same checkpoint must publish the same watermark. A random digest fails here.
///
/// `CheckpointStore::new_for_tests` starts typed-store metrics that need a Tokio
/// runtime, so these tests are async even though their bodies do not await.
#[tokio::test]
async fn prune_checkpoint_data_publishes_the_last_pruned_digest() {
    let first = CheckpointDigest::new([1; 32]);
    let last = CheckpointDigest::new([2; 32]);

    let prune = || {
        let store = CheckpointStore::new_for_tests();
        store
            .prune_checkpoint_data(7, vec![first, last], vec![])
            .expect("prune checkpoint data");
        highest_pruned(&store)
    };

    let watermark = prune();
    assert_eq!(
        watermark,
        (7, last),
        "the pruned watermark must carry the last pruned digest"
    );
    assert_eq!(
        watermark,
        prune(),
        "the same pruning outcome must publish the same watermark in a new store"
    );
}

#[tokio::test]
async fn prune_checkpoint_data_without_digests_publishes_the_default_digest() {
    let store = CheckpointStore::new_for_tests();
    store
        .prune_checkpoint_data(9, vec![], vec![])
        .expect("prune checkpoint data");
    assert_eq!(
        highest_pruned(&store),
        (9, CheckpointDigest::default()),
        "a batch that pruned no digest must publish the default digest"
    );
}

/// A remote checkpoint database refuses a range tombstone, so the prune deletes
/// the summaries below the last one in bounded point-delete batches. The batch
/// bound is crossed here, so this case covers both the full batch and the short
/// last batch.
#[cfg(tidehunter)]
#[tokio::test]
async fn prune_local_summaries_by_point_delete_keeps_the_last_summary() {
    const LAST: CheckpointSequenceNumber = 8_200;
    let store = CheckpointStore::new_for_tests();
    let protocol = sui_protocol_config::ProtocolConfig::get_for_max_version_UNSAFE();
    let contents =
        sui_types::messages_checkpoint::CheckpointContents::new_with_digests_only_for_tests([
            sui_types::base_types::ExecutionDigests::new(
                sui_types::digests::TransactionDigest::random(),
                sui_types::digests::TransactionEffectsDigest::ZERO,
            ),
        ]);
    let summary = |seq| {
        sui_types::messages_checkpoint::CheckpointSummary::new(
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
        )
    };
    let rows: Vec<_> = (1..=CheckpointStore::LOCAL_SUMMARY_PRUNE_BATCH as u64 + 1)
        .map(|seq| (seq, summary(seq)))
        .chain(std::iter::once((LAST, summary(LAST))))
        .collect();
    let rows_to_prune = rows.len() as u64 - 1;
    store
        .tables
        .locally_computed_checkpoints
        .multi_insert(rows)
        .expect("insert the local summaries");
    assert!(
        !store
            .tables
            .locally_computed_checkpoints
            .is_remote_tidehunter(),
        "the fixture is native, so the store keeps its existing prune branch"
    );

    let pruned = store
        .prune_local_summaries_by_point_delete(LAST)
        .expect("point deletes must prune every summary below the last one");

    assert_eq!(
        pruned, rows_to_prune,
        "every row below the last summary must be pruned exactly once"
    );
    let remaining: Vec<_> = store
        .tables
        .locally_computed_checkpoints
        .safe_iter_with_bounds(None, None)
        .map(|row| row.expect("read the remaining summaries").0)
        .collect();
    assert_eq!(
        remaining,
        vec![LAST],
        "only the last summary must remain after the prune"
    );
}

/// A page that returns the same lowest key twice means the delete was not
/// visible to the next scan, so the drain fails instead of looping forever.
#[cfg(tidehunter)]
#[test]
fn a_summary_drain_that_makes_no_progress_returns_an_error() {
    let mut deleted = 0;
    let error = drain_summary_pages(
        2,
        |_| Ok(vec![7, 8]),
        |_| {
            deleted += 1;
            Ok(())
        },
    )
    .expect_err("a repeated lowest key must fail the drain");
    assert!(
        error.to_string().contains("made no progress at key 7"),
        "the error must name the stalled key: {error}"
    );
    assert_eq!(
        deleted, 1,
        "the first page is deleted before its lowest key repeats"
    );
}

/// The drain has a hard pass cap, so a source that never ends cannot run
/// forever and the failure is visible.
#[cfg(tidehunter)]
#[test]
fn a_summary_drain_stops_at_the_pass_cap() {
    let mut next = 0u64;
    let error = drain_summary_pages(
        1,
        |limit| {
            let keys = (next..next + limit as u64).collect();
            next += limit as u64;
            Ok(keys)
        },
        |_| Ok(()),
    )
    .expect_err("an endless source must hit the pass cap");
    assert!(
        error.to_string().contains("exceeded 4096 passes"),
        "the error must name the pass cap: {error}"
    );
}
