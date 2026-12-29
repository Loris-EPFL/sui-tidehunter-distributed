// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Tests of the sharded-wal placement rules and hybrid index rows.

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
        "unload_jitter_pct": 5,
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
            "unload_jitter_pct": 5,
        }),
        "the TH_* row and the unstated native rows stay; the other stated key applies"
    );
    super::overlay_index_rows(&mut rows, stated, |_| false);
    assert_eq!(
        rows["max_dirty_keys"], 8,
        "without a TH_* row the stated key applies"
    );
}

#[cfg(feature = "sharded-wal")]
mod placement {
    use super::super::*;
    use std::net::TcpListener;
    use std::path::PathBuf;
    use tidehunter::distributed::tcp::{
        OwnerHost, OwnerHostConfig, ServeShutdown, TcpLimits, TlsFiles,
    };

    fn refusal(names: &[&str], runs_consensus: bool, bounded_replay: bool) -> Option<String> {
        policy_error(names.iter().copied(), runs_consensus, bounded_replay)
    }

    #[test]
    fn validators_and_full_nodes_place_only_the_two_growing_stores_on_owners() {
        for runs_consensus in [true, false] {
            for allowed in [
                &["store/perpetual", "checkpoints"][..],
                &["live/store/perpetual", "live/checkpoints"],
                &[],
            ] {
                assert_eq!(refusal(allowed, runs_consensus, false), None, "{allowed:?}");
            }
            for name in [
                "store/epoch_0",
                "live/store/epoch_12",
                "consensus_db/3",
                "live/epochs",
                "store/perpetual2",
            ] {
                let reason = refusal(&["checkpoints", name], runs_consensus, false)
                    .unwrap_or_else(|| panic!("{name} must be refused"));
                assert!(reason.contains(&format!("{name:?}")), "{reason}");
            }
        }
        // The bounded checkpoint replay opens its epoch store on owners.
        assert_eq!(refusal(&["live/store/epoch_0"], false, true), None);
        assert!(refusal(&["live/store/epoch_0"], true, true).is_some());
    }

    fn config(root: &Path, databases: serde_json::Value) -> ShardedWalConfig {
        serde_json::from_value(serde_json::json!({"root": root, "databases": databases}))
            .expect("parse placement")
    }

    /// One namespace document whose single owner listens on `address`.
    fn database(address: &str) -> serde_json::Value {
        const BATCH_BYTES: usize = 1 << 20;
        let group_bytes = BATCH_BYTES + 4096;
        let write_frame = (group_bytes + 8 + 4095) & !4095;
        let recovery_bytes = 2 * (BATCH_BYTES + 8) + 3 * 4095;
        let host_id = vec![1u8; 16];
        serde_json::json!({
            "storage": {
                "partitions": [0],
                "batch_limits": {"max_operations": 4096, "max_encoded_bytes": BATCH_BYTES},
                "group_limits": {"max_batches": 8, "max_encoded_bytes": group_bytes},
                "fragment_bytes": 4 << 20,
                "wal_file_bytes": 16 << 20,
                "max_batches_per_partition": 100_000,
                "max_reference_metadata_bytes": 16 << 20,
            },
            "endpoints": [{"partition": 0, "address": address, "server_name": "owner"}],
            "tls": {"transport": {"kind": "tcp-trusted"}},
            "timeout": {"secs": 30, "nanos": 0},
            "max_pending_batches": 64,
            "max_pending_bytes": 16 << 20,
            "live_nvme": {
                "host_nqn": "nqn.2026-01.local.tidehunter:sui-test",
                "host_id": host_id,
                "max_inflight_requests": 8,
                "max_inflight_bytes": (write_frame + 4095).max(recovery_bytes).next_multiple_of(4096),
                "connect_timeout_ms": 30_000,
                "io_timeout_ms": 30_000,
            },
        })
    }

    /// The engine fails an open that names an undeclared key space, and a
    /// `watermarks` table of another store must keep warming.
    #[test]
    fn only_the_checkpoint_store_changes_the_read_cache() {
        let remote = |names: &[&str]| {
            let mut builder = KeyShapeBuilder::new();
            for name in names {
                builder.add_key_space(*name, 8, 1, KeyType::uniform(1));
            }
            let mut remote = serde_json::from_value(database("127.0.0.1:1")).unwrap();
            set_checkpoint_read_cache(&mut remote, &builder.build());
            (
                remote
                    .read_cache_protected_percent
                    .into_iter()
                    .collect::<Vec<_>>(),
                remote
                    .read_cache_no_warm_key_spaces
                    .into_iter()
                    .collect::<Vec<_>>(),
            )
        };
        assert_eq!(remote(&["watermarks", "objects"]), (vec![], vec![]));
        assert_eq!(
            remote(&["certified_checkpoints", "watermarks"]),
            (
                vec![("certified_checkpoints".to_owned(), 25)],
                vec!["watermarks".to_owned()]
            )
        );
    }

    #[test]
    fn a_listed_store_is_remote_and_every_other_store_is_local() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("live");
        let outside = directory.path().join("consensus_db/0");
        let stores = ["store/perpetual", "checkpoints", "store/epoch_0"];
        for store in stores {
            std::fs::create_dir_all(root.join(store)).unwrap();
        }
        std::fs::create_dir_all(&outside).unwrap();
        let entry = database("127.0.0.1:1");
        let listed = config(
            &root,
            serde_json::json!({"store/perpetual": entry, "checkpoints": entry}),
        );
        let remote = |store: &str| owner_entry(&listed, &root.join(store)).is_some();
        assert_eq!(stores.map(remote), [true, true, false]);
        assert!(owner_entry(&listed, &outside).is_none());

        // A restore must find both of its stores on owners.
        let [perpetual, checkpoints, _] = stores.map(|store| root.join(store));
        assert_eq!(
            require_entries(&listed, &[&perpetual, &checkpoints]),
            Ok(())
        );
        let partial = config(&root, serde_json::json!({"store/perpetual": entry}));
        assert!(require_entries(&partial, &[&perpetual, &checkpoints]).is_err());

        // The same stores named relative to another root must not open locally.
        let shifted = config(directory.path(), serde_json::json!({"checkpoints": entry}));
        let opened =
            std::panic::catch_unwind(|| owner_entry(&shifted, &root.join("checkpoints")).is_some());
        assert!(opened.is_err());
    }

    struct Owner {
        address: String,
        shutdown: Arc<ServeShutdown>,
        server: Option<std::thread::JoinHandle<()>>,
    }

    impl Owner {
        fn start(root: PathBuf) -> Self {
            let configfs = root.with_extension("configfs");
            for name in ["hosts", "ports", "subsystems"] {
                std::fs::create_dir_all(configfs.join(name)).unwrap();
            }
            let coordinator = vec![1u8; 32];
            let host: OwnerHostConfig = serde_json::from_value(serde_json::json!({
                "root": root,
                "max_databases": 4,
                "live_target_pool": {
                    "address": "127.0.0.1",
                    "transport": "tcp",
                    "public_port_base": 42,
                    "public_service_base": 4420,
                    "commissioning_port_base": 142,
                    "commissioning_service_base": 5420,
                },
                "trusted_coordinator_id": coordinator,
                "wal_prewrite": false,
            }))
            .expect("parse owner host");
            let host = OwnerHost::open_with_live_fixture(host, Metrics::new(), configfs)
                .expect("open owner host");
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let tls: TlsFiles =
                serde_json::from_value(serde_json::json!({"transport": {"kind": "tcp-trusted"}}))
                    .unwrap();
            let shutdown = Arc::new(ServeShutdown::new().unwrap());
            let stop = shutdown.clone();
            let server = std::thread::spawn(move || {
                host.serve(listener, tls, TcpLimits::default(), stop)
                    .expect("serve owner host");
            });
            Self {
                address,
                shutdown,
                server: Some(server),
            }
        }
    }

    impl Drop for Owner {
        fn drop(&mut self) {
            self.shutdown.stop();
            let server = self.server.take().expect("owner server thread");
            if server.join().is_err() && !std::thread::panicking() {
                panic!("owner server failed");
            }
        }
    }

    /// The batched point delete that prunes the local checkpoint summaries, on a
    /// store held by an owner.
    #[tokio::test]
    async fn a_batched_prune_on_an_owner_store_leaves_exactly_the_newer_rows() {
        use crate::rocks::{DBMap, Database, Storage};
        use crate::traits::Map;

        let directory = tempfile::tempdir().unwrap();
        let owner = Owner::start(directory.path().join("owner"));
        let root = directory.path().join("live");
        let path = root.join("checkpoints");
        std::fs::create_dir_all(&path).unwrap();
        let config = config(
            &root,
            serde_json::json!({"checkpoints": database(&owner.address)}),
        );
        let open = || {
            let mut shape = KeyShapeBuilder::new();
            shape.add_key_space("rows", 8, 1, KeyType::uniform(1));
            let metric_conf = MetricConf::new("owner_prune");
            let (db, limits) =
                open_routed(&config, &path, shape.build(), &metric_conf, Metrics::new());
            assert!(limits.is_some(), "the store must be on the owner");
            let database = Arc::new(Database::new(
                Storage::TideHunter(db.clone()),
                metric_conf,
                None,
            ));
            let table = DBMap::<u64, u64>::reopen_th(database, "rows", db.ks("rows"), None);
            (db, table)
        };

        let (db, table) = open();
        let mut batch = table.batch();
        batch
            .insert_batch(&table, (5u64..3000).map(|row| (row, row * 2)))
            .unwrap();
        batch.write().unwrap();
        // Several delete batches, and rows above the bound that must stay.
        table.delete_below_by_point(2500).unwrap();
        drop(table);
        db.wait_for_background_threads_to_finish().unwrap();

        let (db, table) = open();
        let left: Vec<(u64, u64)> = table.safe_iter().map(Result::unwrap).collect();
        assert_eq!(
            left,
            (2500u64..3000)
                .map(|row| (row, row * 2))
                .collect::<Vec<_>>()
        );
        drop(table);
        db.wait_for_background_threads_to_finish().unwrap();
    }

    // `MetricConf` spawns its sampling task on the runtime.
    #[tokio::test]
    async fn a_mixed_placement_closes_and_reopens_with_every_write() {
        let directory = tempfile::tempdir().unwrap();
        let owner = Owner::start(directory.path().join("owner"));
        let root = directory.path().join("live");
        let entry = database(&owner.address);
        let config = config(
            &root,
            serde_json::json!({"store/perpetual": entry, "checkpoints": entry}),
        );
        let metric_conf = MetricConf::new("mixed_placement");
        let open = |store: &str| {
            let path = root.join(store);
            std::fs::create_dir_all(&path).unwrap();
            let mut shape = KeyShapeBuilder::new();
            shape.add_key_space("rows", 8, 1, KeyType::uniform(1));
            let (db, limits) =
                open_routed(&config, &path, shape.build(), &metric_conf, Metrics::new());
            (db, limits.is_some())
        };
        // (store, on the owner)
        let stores = [
            ("store/perpetual", true),
            ("checkpoints", true),
            ("store/epoch_0", false),
        ];
        let value = |store: &str, row: u64| format!("{store}/{row}").into_bytes();

        for (store, on_owner) in stores {
            let (db, remote) = open(store);
            assert_eq!(remote, on_owner, "{store}");
            assert_eq!(db.native().is_none(), on_owner, "{store}");
            let ks = db.ks("rows");
            for row in 0u64..100 {
                db.insert(ks, row.to_be_bytes().to_vec(), value(store, row))
                    .unwrap();
            }
            db.remove(ks, 7u64.to_be_bytes().to_vec()).unwrap();
            db.wait_for_background_threads_to_finish().unwrap();
        }

        for (store, on_owner) in stores {
            let (db, remote) = open(store);
            assert_eq!(remote, on_owner, "{store}");
            let ks = db.ks("rows");
            for row in 0u64..100 {
                let read = db.get(ks, &row.to_be_bytes()).unwrap();
                let expected = (row != 7).then(|| value(store, row));
                assert_eq!(
                    read.as_ref().map(|bytes| &bytes[..]),
                    expected.as_deref(),
                    "{store} row {row}"
                );
            }
            db.wait_for_background_threads_to_finish().unwrap();
        }
    }
}
