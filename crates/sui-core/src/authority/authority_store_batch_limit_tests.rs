// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Tests of the bulk ingest batch bounds.

use super::ObjectBatchLimits;

const MIB: usize = 1024 * 1024;
/// Object and header slack plus the slack of one mutation.
const RESERVE: usize = 512 * 1024 + 4096 + 64;

#[test]
fn distributed_batches_end_where_native_does_or_at_the_engine_limit() {
    for engine_bytes in [128 * MIB, 2 * MIB] {
        let limits = ObjectBatchLimits::new(Some((999_999, engine_bytes)));
        assert!(
            limits.should_flush(1, engine_bytes - RESERVE),
            "engine limit {engine_bytes}: the batch must end at the engine limit"
        );
        assert!(
            !limits.should_flush(1, engine_bytes - RESERVE - 1),
            "engine limit {engine_bytes}: the batch must not end before the engine limit"
        );
    }
    // At the restore's engine limit a batch of small objects ends at the
    // native operation bound.
    let limits = ObjectBatchLimits::new(Some((999_999, 128 * MIB)));
    assert!(limits.should_flush(100_000, 0));
    assert!(!limits.should_flush(99_999, 0));
    let native = ObjectBatchLimits::new(None);
    assert!(
        !native.should_flush(1, 512 * MIB),
        "native batches have no byte bound"
    );
}
