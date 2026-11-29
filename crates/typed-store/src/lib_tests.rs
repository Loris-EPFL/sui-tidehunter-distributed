// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Tests for the crate-root admission helpers.

use super::validate_distributed_store_policy;

#[test]
fn a_fullnode_is_admitted_without_a_store_policy() {
    validate_distributed_store_policy(false, std::path::Path::new("/unused/store"), None)
        .expect("a fullnode runs no consensus and needs no per-store policy");
}
