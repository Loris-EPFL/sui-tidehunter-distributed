// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Tests for the `TH_*` rows of [`super::thdb_config`]. They exercise the pure parsers,
//! because the process environment cannot be mutated safely from a parallel test run.

use super::{
    check_index_blob_cache_pair, parse_index_blob_cache_bytes, parse_index_blob_cache_min_bytes,
};

#[cfg(feature = "sharded-wal")]
use super::{StoreBackend, path_matches, resolve_store};

#[cfg(all(feature = "sharded-wal", feature = "distributed-tidehunter-session"))]
use super::{consensus_policy_error, epoch_child};

/// Unset must keep upstream Sui's behaviour: `None` disables the engine's index blob
/// cache, so an unpaced, un-tuned arm measures exactly what it measured before the row.
#[test]
fn absent_index_blob_cache_row_keeps_upstream_default() {
    assert_eq!(
        parse_index_blob_cache_bytes(None),
        None,
        "an absent TH_INDEX_BLOB_CACHE_BYTES must leave the cache disabled"
    );
}

#[test]
fn index_blob_cache_row_parses_a_byte_count() {
    assert_eq!(
        parse_index_blob_cache_bytes(Some("67108864")),
        Some(64 * 1024 * 1024),
        "TH_INDEX_BLOB_CACHE_BYTES must parse as a byte count"
    );
    assert_eq!(
        parse_index_blob_cache_bytes(Some("1")),
        Some(1),
        "any non-zero byte count is a valid budget"
    );
}

/// Zero is not "off": the engine's `validate` rejects it, so the row refuses it with the
/// same instruction rather than failing later at open.
#[test]
#[should_panic(expected = "TH_INDEX_BLOB_CACHE_BYTES must be non-zero")]
fn zero_index_blob_cache_row_is_refused() {
    parse_index_blob_cache_bytes(Some("0"));
}

#[test]
#[should_panic(expected = "Failed to parse TH_INDEX_BLOB_CACHE_BYTES")]
fn non_numeric_index_blob_cache_row_is_refused() {
    parse_index_blob_cache_bytes(Some("64MiB"));
}

/// Unset must keep the engine's 64 MiB admission floor, which is what the M4 cell
/// overrides; leaving it unset must change nothing.
#[test]
fn absent_index_blob_cache_floor_keeps_engine_default() {
    assert_eq!(
        parse_index_blob_cache_min_bytes(None),
        None,
        "an absent TH_INDEX_BLOB_CACHE_MIN_BYTES must leave the engine's 64 MiB floor"
    );
}

/// The M4 cell is a 51 MB replay, so its floor must be settable below the blob sizes it
/// produces; zero is the engine's "admit every blob that fits the budget" value.
#[test]
fn index_blob_cache_floor_parses_a_byte_count_including_zero() {
    assert_eq!(
        parse_index_blob_cache_min_bytes(Some("0")),
        Some(0),
        "zero is the engine's admit-everything floor and must be accepted"
    );
    assert_eq!(
        parse_index_blob_cache_min_bytes(Some("1048576")),
        Some(1024 * 1024),
        "TH_INDEX_BLOB_CACHE_MIN_BYTES must parse as a byte count"
    );
}

#[test]
#[should_panic(expected = "Failed to parse TH_INDEX_BLOB_CACHE_MIN_BYTES")]
fn non_numeric_index_blob_cache_floor_is_refused() {
    parse_index_blob_cache_min_bytes(Some("64MiB"));
}

/// The engine rejects a floor above the budget because every blob that qualified would be
/// rejected as oversized; the rows refuse the same pair, naming both.
#[test]
#[should_panic(expected = "TH_INDEX_BLOB_CACHE_MIN_BYTES")]
fn floor_above_budget_is_refused() {
    check_index_blob_cache_pair(Some(1024), Some(2048));
}

#[test]
fn floor_at_or_below_budget_is_accepted() {
    // The engine accepts a floor equal to the budget, and no pair check applies while the
    // budget is unset (the cache is disabled, so the floor is unused).
    check_index_blob_cache_pair(Some(2048), Some(2048));
    check_index_blob_cache_pair(Some(2048), Some(0));
    check_index_blob_cache_pair(None, Some(2048));
}

// Per-store backend policy. These tests are pure functions over the loaded
// document, because the process environment cannot be mutated safely from a
// parallel test run.

#[cfg(feature = "sharded-wal")]
fn local(patterns: &[&str]) -> Vec<String> {
    patterns
        .iter()
        .map(|pattern| (*pattern).to_owned())
        .collect()
}

#[cfg(feature = "sharded-wal")]
#[test]
fn a_star_matches_within_one_directory_only() {
    assert!(
        path_matches("live/store/epoch_*", "live/store/epoch_7"),
        "a trailing star must match the rest of the last segment"
    );
    assert!(
        path_matches("live/store/epoch_*", "live/store/epoch_100"),
        "a star must match a multi-digit epoch"
    );
    assert!(
        !path_matches("consensus_db/*", "consensus_db/7/cell"),
        "a star must not match a directory separator"
    );
    assert!(
        path_matches("live/*/perpetual", "live/store/perpetual"),
        "a star inside a pattern must match one segment"
    );
    assert!(
        !path_matches("live/store/epoch_*", "live/store/perpetual"),
        "a pattern must not match a different store"
    );
}

#[cfg(feature = "sharded-wal")]
#[test]
fn a_distributed_name_resolves_to_the_distributed_backend() {
    let resolved = resolve_store(
        ["live/checkpoints"],
        &local(&["live/store/epoch_*"]),
        "live/checkpoints",
    );
    assert_eq!(
        resolved,
        Ok(StoreBackend::Distributed),
        "a name in databases must open distributed"
    );
}

#[cfg(feature = "sharded-wal")]
#[test]
fn a_local_pattern_resolves_to_the_native_backend() {
    let resolved = resolve_store(
        ["live/checkpoints"],
        &local(&["live/store/epoch_*", "consensus_db/*"]),
        "live/store/epoch_3",
    );
    assert_eq!(
        resolved,
        Ok(StoreBackend::Native),
        "a name matched by local_paths must open native"
    );
}

#[cfg(feature = "sharded-wal")]
#[test]
fn a_name_in_both_sources_is_a_config_error() {
    let error = resolve_store(
        ["live/store/epoch_3"],
        &local(&["live/store/epoch_*"]),
        "live/store/epoch_3",
    )
    .expect_err("a name in both sources must be ambiguous");
    assert!(
        error.contains("ambiguous"),
        "the error must state that the backend is ambiguous: {error}"
    );
}

#[cfg(feature = "sharded-wal")]
#[test]
fn an_unnamed_store_is_a_config_error() {
    let error = resolve_store(
        ["live/checkpoints"],
        &local(&["live/store/epoch_*"]),
        "live/store/perpetual",
    )
    .expect_err("a name in neither source must be refused");
    assert!(
        error.contains("neither"),
        "the error must state that the store has no backend: {error}"
    );
}

#[cfg(all(feature = "sharded-wal", feature = "distributed-tidehunter-session"))]
#[test]
fn a_consensus_node_admits_local_epoch_and_consensus_families() {
    let error = consensus_policy_error(
        ["live/store/perpetual", "live/checkpoints"],
        &local(&["live/store/epoch_*", "consensus_db/*"]),
        "live/store",
        "consensus_db",
    );
    assert_eq!(
        error, None,
        "a consensus node with both per-epoch stores local must start"
    );
}

#[cfg(all(feature = "sharded-wal", feature = "distributed-tidehunter-session"))]
#[test]
fn a_consensus_node_refuses_a_distributed_epoch_store() {
    let error = consensus_policy_error(
        ["live/store/epoch_3"],
        &local(&["live/store/epoch_*", "consensus_db/*"]),
        "live/store",
        "consensus_db",
    )
    .expect("a distributed epoch store must refuse a consensus node");
    assert!(
        error.contains("live/store/epoch_3"),
        "the error must name the distributed store: {error}"
    );
}

#[cfg(all(feature = "sharded-wal", feature = "distributed-tidehunter-session"))]
#[test]
fn a_consensus_node_refuses_a_distributed_consensus_store() {
    let error = consensus_policy_error(
        ["consensus_db/0"],
        &local(&["live/store/epoch_*", "consensus_db/*"]),
        "live/store",
        "consensus_db",
    )
    .expect("a distributed consensus store must refuse a consensus node");
    assert!(
        error.contains("consensus_db/0"),
        "the error must name the distributed store: {error}"
    );
}

#[cfg(all(feature = "sharded-wal", feature = "distributed-tidehunter-session"))]
#[test]
fn a_consensus_node_refuses_a_missing_local_pattern() {
    let error = consensus_policy_error(
        std::iter::empty(),
        &local(&["live/store/epoch_*"]),
        "live/store",
        "consensus_db",
    )
    .expect("a consensus store without a local pattern must refuse the node");
    assert!(
        error.contains("consensus_db/0"),
        "the error must name the store without a backend: {error}"
    );
}

#[cfg(all(feature = "sharded-wal", feature = "distributed-tidehunter-session"))]
#[test]
fn a_local_pattern_that_misses_later_epochs_refuses_the_node() {
    let error = consensus_policy_error(
        std::iter::empty(),
        &local(&["live/store/epoch_0", "consensus_db/*"]),
        "live/store",
        "consensus_db",
    )
    .expect("a pattern for one epoch must not cover the family");
    assert!(
        error.contains("live/store/epoch_1"),
        "the error must name an epoch the pattern misses: {error}"
    );
}

/// The consensus directory is the configured consensus `db-path`, not a fixed
/// name. A nested default (`consensus_db/<key>/<epoch>`) needs a pattern that
/// names the nesting, because one star never crosses `/`.
#[cfg(all(feature = "sharded-wal", feature = "distributed-tidehunter-session"))]
#[test]
fn a_nested_consensus_directory_needs_a_matching_pattern() {
    let error = consensus_policy_error(
        ["live/store/perpetual"],
        &local(&["live/store/epoch_*", "consensus_db/*"]),
        "live/store",
        "consensus_db/node-7",
    )
    .expect("a flat consensus pattern must not cover a nested directory");
    assert!(
        error.contains("consensus_db/node-7/0"),
        "the error must name the real consensus directory: {error}"
    );
    let admitted = consensus_policy_error(
        ["live/store/perpetual"],
        &local(&["live/store/epoch_*", "consensus_db/node-7/*"]),
        "live/store",
        "consensus_db/node-7",
    );
    assert_eq!(
        admitted, None,
        "a pattern that names the nesting must admit the node"
    );
}

#[cfg(all(feature = "sharded-wal", feature = "distributed-tidehunter-session"))]
#[test]
fn epoch_child_recognises_only_numeric_epoch_suffixes() {
    assert!(
        epoch_child("live/store/epoch_12", "live/store"),
        "the epoch-store shape must be recognised"
    );
    assert!(
        epoch_child("consensus_db/0", "consensus_db"),
        "the consensus-store shape must be recognised"
    );
    assert!(
        !epoch_child("live/store/epoch_backup", "live/store"),
        "a non-numeric suffix is not an epoch directory"
    );
    assert!(
        !epoch_child("live/store/perpetual", "live/store"),
        "the perpetual store is not per epoch"
    );
}

/// A native open must refuse a directory that holds a remote authority, in the
/// plain build and through the local-pattern branch of a sharded-wal build.
#[cfg(not(feature = "sharded-wal"))]
#[tokio::test]
#[should_panic(expected = "native control cannot open a sharded-wal authority")]
async fn a_native_open_refuses_a_sharded_wal_authority_directory() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("tcp-database-authority-v1"), b"").unwrap();
    let mut builder = super::KeyShapeBuilder::new();
    super::add_key_space(
        &mut builder,
        "refused",
        &super::ThConfig::new(8, 16, super::KeyType::uniform(1)),
    );
    let _ = super::open(
        directory.path(),
        builder.build(),
        &crate::rocks::MetricConf::new("refuse_native"),
    );
}
