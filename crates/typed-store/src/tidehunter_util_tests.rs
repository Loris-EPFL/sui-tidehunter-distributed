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
    rows["memory_gauge_interval_secs"] = 0.into();
    super::overlay_index_rows(&mut rows, stated, |variable| {
        variable == "TH_MEMORY_GAUGE_INTERVAL_SECS"
    });
    assert_eq!(
        rows["memory_gauge_interval_secs"], 0,
        "the variable wins over a namespace's index section"
    );
}

/// Both backends take the memory gauge interval from this configuration: off,
/// unless `TH_MEMORY_GAUGE_INTERVAL_SECS` sets it. A child process runs each
/// case, so no test sets a variable of this process.
#[tokio::test]
async fn memory_gauge_interval_is_off_unless_the_variable_sets_it() {
    const EXPECTED: &str = "MEMORY_GAUGE_TEST_EXPECTED";
    if let Ok(expected) = std::env::var(EXPECTED) {
        let config = super::thdb_config(&Default::default());
        assert_eq!(config.memory_gauge_interval_secs.to_string(), expected);
        return;
    }
    let (_, module) = module_path!().split_once("::").expect("a crate prefix");
    let test = format!("{module}::memory_gauge_interval_is_off_unless_the_variable_sets_it");
    for (set, expected) in [(None, "0"), (Some("7"), "7")] {
        let mut child = std::process::Command::new(std::env::current_exe().expect("test binary"));
        child
            .args(["--exact", &test])
            .env(EXPECTED, expected)
            .env_remove("TH_MEMORY_GAUGE_INTERVAL_SECS");
        if let Some(value) = set {
            child.env("TH_MEMORY_GAUGE_INTERVAL_SECS", value);
        }
        let output = child.output().expect("run the child test");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "expected {expected}: {stdout}"
        );
    }
}
