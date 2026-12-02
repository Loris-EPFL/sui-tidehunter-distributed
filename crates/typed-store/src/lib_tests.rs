// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Role-gate tests for the distributed store policy.

use crate::tidehunter_util::policy_error;

const VALIDATOR_STORES: [&str; 2] = ["live/store/perpetual", "live/checkpoints"];

#[test]
fn a_validator_may_distribute_the_unbounded_stores() {
    assert_eq!(
        policy_error(VALIDATOR_STORES, true, false),
        None,
        "a validator may distribute {VALIDATOR_STORES:?} and need not be bounded"
    );
    assert_eq!(
        policy_error(VALIDATOR_STORES, true, true),
        None,
        "a bounded replay is also allowed for the unbounded stores"
    );
    for spelling in [
        ["store/perpetual", "checkpoints"],
        ["live/store/perpetual", "checkpoints"],
    ] {
        assert_eq!(
            policy_error(spelling, true, false),
            None,
            "{spelling:?} names the same stores under the other root spelling"
        );
    }
}

#[test]
fn a_validator_may_distribute_no_store() {
    assert_eq!(
        policy_error(std::iter::empty::<&str>(), true, false),
        None,
        "an all-native validator needs no distributed placement"
    );
}

#[test]
fn a_validator_refuses_a_per_epoch_store() {
    let error = policy_error(["live/store/perpetual", "live/store/epoch_0"], true, false)
        .expect("a distributed per-epoch store must be refused");
    assert!(
        error.contains("owner WAL reclaim on epoch drop"),
        "the refusal must name the unreclaimed owner WAL, got {error:?}"
    );
}

#[test]
fn a_validator_refuses_a_store_outside_the_allowlist() {
    for name in [
        "live/indexes",
        "consensus_db/0xabc",
        "live/checkpoints_archive",
    ] {
        let error = policy_error([name], true, false)
            .expect("a validator must refuse a store outside the allowlist");
        assert!(
            error.contains("may distribute only"),
            "{name:?} must be refused by the allowlist rule, got {error:?}"
        );
    }
}

#[test]
fn a_non_consensus_node_needs_a_bound_for_other_remote_stores() {
    for name in ["live/indexes", "live/store/epoch_0"] {
        let error = policy_error([name], false, false)
            .expect("an unbounded remote placement outside the allowlist must be refused");
        assert!(
            error.contains("bounded checkpoint replay"),
            "{name:?} must be refused for the missing bound, got {error:?}"
        );
        assert_eq!(
            policy_error([name], false, true),
            None,
            "{name:?} is allowed for the bounded replay role"
        );
    }
}

#[test]
fn the_bounded_replay_role_may_distribute_its_per_epoch_store() {
    assert_eq!(
        policy_error(
            [
                "live/store/perpetual",
                "live/checkpoints",
                "live/store/epoch_0"
            ],
            false,
            true
        ),
        None,
        "the pre-existing bounded replay role may name the epoch store it opens"
    );
}

#[test]
fn a_non_consensus_node_may_distribute_the_unbounded_stores_unbounded() {
    assert_eq!(
        policy_error(VALIDATOR_STORES, false, false),
        None,
        "the mixed fullnode placement needs no replay bound"
    );
}
