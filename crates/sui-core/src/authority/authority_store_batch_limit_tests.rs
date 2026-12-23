// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Tests of the bulk ingest batch bounds.

use super::ObjectBatchLimits;

const MIB: usize = 1024 * 1024;
/// Object and header slack plus the slack of one mutation.
const RESERVE: usize = 512 * 1024 + 4096 + 64;

#[test]
fn distributed_batches_flush_at_the_smaller_of_8_mib_and_the_engine_limit() {
    for (engine_bytes, batch_bytes) in [(512 * MIB, 8 * MIB), (2 * MIB, 2 * MIB)] {
        let limits = ObjectBatchLimits::new(Some((100_000, engine_bytes)));
        assert!(
            limits.should_flush(1, batch_bytes - RESERVE),
            "engine limit {engine_bytes}: the batch must end at {batch_bytes} bytes"
        );
        assert!(
            !limits.should_flush(1, batch_bytes - RESERVE - 1),
            "engine limit {engine_bytes}: the batch must not end before {batch_bytes} bytes"
        );
    }
    let native = ObjectBatchLimits::new(None);
    assert!(
        !native.should_flush(1, 512 * MIB),
        "native batches have no byte bound"
    );
}
