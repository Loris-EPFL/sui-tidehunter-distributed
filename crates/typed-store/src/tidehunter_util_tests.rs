// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Tests of the sharded-wal hybrid index rows.

/// A namespace's `index` section overrides only the keys it states, and a set
/// `TH_*` row wins over it.
#[cfg(feature = "sharded-wal")]
#[test]
fn index_section_overrides_only_stated_keys_without_a_th_row() {
    let mut rows = serde_json::json!({
        "max_dirty_keys": 1024,
        "relocation_max_reclaim_pct": 100,
    });
    let stated = serde_json::json!({
        "max_dirty_keys": 8,
        "memory_gauge_interval_secs": 5,
    });
    let stated = stated.as_object().expect("an object");
    super::overlay_index_rows(&mut rows, stated, |variable| {
        variable == "TH_DEFAULT_MAX_DIRTY_KEYS"
    });
    assert_eq!(
        rows,
        serde_json::json!({
            "max_dirty_keys": 1024,
            "relocation_max_reclaim_pct": 100,
            "memory_gauge_interval_secs": 5,
        }),
        "the TH_* row and the unstated native rows stay; the other stated key applies"
    );
    super::overlay_index_rows(&mut rows, stated, |_| false);
    assert_eq!(
        rows["max_dirty_keys"], 8,
        "without a TH_* row the stated key applies"
    );
}
