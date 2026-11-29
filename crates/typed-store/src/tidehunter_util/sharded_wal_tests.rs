// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Tests for the per-store backend policy of `SUI_SHARDED_WAL_CONFIG`. They
//! exercise the pure resolvers, because the process environment cannot be
//! mutated safely from a parallel test run.

use super::{StoreBackend, consensus_policy_error, path_matches, per_epoch_store, resolve_store};

fn local(patterns: &[&str]) -> Vec<String> {
    patterns
        .iter()
        .map(|pattern| (*pattern).to_owned())
        .collect()
}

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

#[test]
fn a_distributed_name_resolves_to_the_distributed_backend() {
    let resolved = resolve_store(
        ["live/checkpoints"].into_iter(),
        &local(&["live/store/epoch_*"]),
        "live/checkpoints",
    );
    assert_eq!(
        resolved,
        Ok(StoreBackend::Distributed),
        "a name in databases must open distributed"
    );
}

#[test]
fn a_local_pattern_resolves_to_the_native_backend() {
    let resolved = resolve_store(
        ["live/checkpoints"].into_iter(),
        &local(&["live/store/epoch_*", "consensus_db/*"]),
        "live/store/epoch_3",
    );
    assert_eq!(
        resolved,
        Ok(StoreBackend::Native),
        "a name matched by local_paths must open native"
    );
}

#[test]
fn a_name_in_both_sources_is_a_config_error() {
    let error = resolve_store(
        ["live/store/epoch_3"].into_iter(),
        &local(&["live/store/epoch_*"]),
        "live/store/epoch_3",
    )
    .expect_err("a name in both sources must be ambiguous");
    assert!(
        error.contains("ambiguous"),
        "the error must state that the backend is ambiguous: {error}"
    );
}

#[test]
fn an_unnamed_store_is_a_config_error() {
    let error = resolve_store(
        ["live/checkpoints"].into_iter(),
        &local(&["live/store/epoch_*"]),
        "live/store/perpetual",
    )
    .expect_err("a name in neither source must be refused");
    assert!(
        error.contains("neither"),
        "the error must state that the store has no backend: {error}"
    );
}

#[test]
fn a_consensus_node_admits_local_epoch_and_consensus_families() {
    let error = consensus_policy_error(
        ["live/store/perpetual", "live/checkpoints"].into_iter(),
        &local(&["live/store/epoch_*", "consensus_db/*"]),
    );
    assert_eq!(
        error, None,
        "a consensus node with both per-epoch stores local must start"
    );
}

#[test]
fn a_consensus_node_refuses_a_distributed_epoch_store() {
    let error = consensus_policy_error(
        ["live/store/epoch_3"].into_iter(),
        &local(&["live/store/epoch_*", "consensus_db/*"]),
    )
    .expect("a distributed epoch store must refuse a consensus node");
    assert!(
        error.contains("live/store/epoch_3"),
        "the error must name the distributed store: {error}"
    );
}

#[test]
fn a_consensus_node_refuses_a_distributed_consensus_store() {
    let error = consensus_policy_error(
        ["consensus_db/0"].into_iter(),
        &local(&["live/store/epoch_*", "consensus_db/*"]),
    )
    .expect("a distributed consensus store must refuse a consensus node");
    assert!(
        error.contains("consensus_db/0"),
        "the error must name the distributed store: {error}"
    );
}

#[test]
fn a_consensus_node_refuses_a_missing_local_pattern() {
    let error = consensus_policy_error(
        std::iter::empty(),
        &local(&["live/store/epoch_*"]),
    )
    .expect("a consensus store without a local pattern must refuse the node");
    assert!(
        error.contains("consensus_db/0"),
        "the error must name the store without a backend: {error}"
    );
}

#[test]
fn a_local_pattern_that_misses_later_epochs_refuses_the_node() {
    let error = consensus_policy_error(
        std::iter::empty(),
        &local(&["live/store/epoch_0", "consensus_db/*"]),
    )
    .expect("a pattern for one epoch must not cover the family");
    assert!(
        error.contains("live/store/epoch_1"),
        "the error must name an epoch the pattern misses: {error}"
    );
}

#[test]
fn per_epoch_store_recognises_only_numeric_epoch_suffixes() {
    assert!(
        per_epoch_store("live/store/epoch_12"),
        "the epoch-store shape must be recognised"
    );
    assert!(
        per_epoch_store("consensus_db/0"),
        "the consensus-store shape must be recognised"
    );
    assert!(
        !per_epoch_store("live/store/perpetual"),
        "the perpetual store is not per epoch"
    );
    assert!(
        !per_epoch_store("live/store/epoch_backup"),
        "a non-numeric suffix is not an epoch directory"
    );
}
