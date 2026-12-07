// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Backend routing tests for `SUI_SHARDED_WAL_CONFIG`.

use super::*;

fn temp_root() -> std::path::PathBuf {
    tempfile::tempdir()
        .expect("Failed to open temporary directory")
        .keep()
}

#[test]
fn namespace_is_relative_to_the_configured_root() {
    let root = temp_root();
    let store = root.join("live/store/perpetual");
    std::fs::create_dir_all(&store).expect("create store directory");
    assert_eq!(
        namespace(&store, &root).as_deref(),
        Some("live/store/perpetual"),
        "a store under the root is named by its relative path"
    );
}

#[test]
fn namespace_is_none_outside_the_configured_root() {
    let root = temp_root();
    let outside = temp_root().join("consensus_db/0");
    std::fs::create_dir_all(&outside).expect("create store directory");
    assert_eq!(
        namespace(&outside, &root),
        None,
        "a store outside the root cannot be named by the document"
    );
}

#[test]
#[should_panic(expected = "native control cannot open a sharded-wal authority")]
fn a_native_open_refuses_a_remote_authority_directory() {
    let directory = temp_root();
    std::fs::write(directory.join(REMOTE_AUTHORITY_MARKER), b"")
        .expect("write remote authority marker");
    assert_native_directory(&directory);
}

#[cfg(feature = "sharded-wal")]
mod routing {
    use super::super::*;

    const CONFIGURED: [&str; 2] = ["live/store/perpetual", "live/checkpoints"];

    fn backend(configured: &[&str], name: Option<&str>) -> StoreBackend {
        resolve_backend(configured.iter().copied(), name)
    }

    #[test]
    fn listed_stores_are_distributed() {
        for name in CONFIGURED {
            assert_eq!(
                backend(&CONFIGURED, Some(name)),
                StoreBackend::Distributed,
                "{name:?} is listed, so it must open remote"
            );
        }
    }

    #[test]
    fn unlisted_stores_are_native() {
        assert_eq!(
            backend(&CONFIGURED, Some("live/indexes")),
            StoreBackend::Native,
            "a store the document does not name must open native"
        );
        assert_eq!(
            backend(&CONFIGURED, None),
            StoreBackend::Native,
            "a store outside the configured root must open native"
        );
    }

    #[test]
    fn epoch_store_is_native_unless_listed() {
        assert_eq!(
            backend(&CONFIGURED, Some("live/store/epoch_7")),
            StoreBackend::Native,
            "the per-epoch store rotates its name and stays native when unlisted"
        );
        for name in ["live/store/epoch_7", "store/epoch_0"] {
            assert_eq!(
                backend(&[name], Some(name)),
                StoreBackend::Distributed,
                "{name:?} is explicitly listed for the bounded replay role, so routing must follow the document"
            );
        }
    }

    #[test]
    fn epoch_names_require_a_numeric_suffix() {
        for name in ["live/store/epoch_0", "store/epoch_12", "live/store/epoch_"] {
            let expected = name != "live/store/epoch_";
            assert_eq!(
                per_epoch_store(name),
                expected,
                "{name:?} must be recognised only when a numeric epoch follows the prefix"
            );
        }
        for name in [
            "live/store/perpetual",
            "live/checkpoints",
            "store/epoch_1/x",
        ] {
            assert!(
                !per_epoch_store(name),
                "{name:?} is not a per-epoch store name"
            );
        }
    }

    #[test]
    fn validator_allowlist_matches_both_root_spellings() {
        for name in CONFIGURED {
            assert!(
                validator_allowed_namespace(name),
                "{name:?} is an unbounded validator store"
            );
            let without_live = name
                .strip_prefix("live/")
                .expect("test names are under live");
            assert!(
                validator_allowed_namespace(without_live),
                "{without_live:?} names the same store when the root is the live directory"
            );
        }
        for name in ["live/indexes", "consensus_db/0", "live/store/epoch_0"] {
            assert!(
                !validator_allowed_namespace(name),
                "{name:?} must not be distributed by a validator"
            );
        }
    }
}

#[cfg(feature = "sharded-wal")]
#[test]
#[should_panic(expected = "sharded-wal cannot open a native Tidehunter database")]
fn a_remote_open_refuses_a_native_directory() {
    let directory = temp_root();
    std::fs::write(directory.join(NATIVE_SHAPE_MARKER), b"").expect("write native shape marker");
    assert_remote_directory(&directory);
}

#[cfg(feature = "sharded-wal")]
#[test]
fn only_entries_stating_an_index_section_are_recorded() {
    let document = serde_json::json!({
        "root": "/live",
        "databases": {
            "live/store/perpetual": {"storage": {"partitions": [0]}},
            "live/checkpoints": {"index": {"frag_size": 1024}, "storage": {"partitions": [0]}},
        },
    });
    let stated = stated_index_names(&document);
    assert_eq!(
        stated.len(),
        1,
        "exactly one entry states an index section: {stated:?}"
    );
    assert!(
        stated.contains("live/checkpoints"),
        "the stated entry is recorded: {stated:?}"
    );
    assert!(
        !stated.contains("live/store/perpetual"),
        "an unstated entry is not recorded: {stated:?}"
    );
}
