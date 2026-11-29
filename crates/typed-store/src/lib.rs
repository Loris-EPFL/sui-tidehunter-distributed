// Copyright (c) 2021, Facebook, Inc. and its affiliates
// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0
#![warn(
    future_incompatible,
    nonstandard_style,
    rust_2018_idioms,
    rust_2021_compatibility
)]

// Re-export rocksdb so that consumers can use the version of rocksdb via typed-store
pub use rocksdb;

pub mod traits;
pub use traits::{DbIterator, Map};
pub mod memstore;
pub mod metrics;
pub mod rocks;
#[cfg(tidehunter)]
pub mod tidehunter_util;
mod util;
pub use metrics::DBMetrics;
pub use rocks::init_write_sync;
pub use typed_store_error::TypedStoreError;
pub use util::be_fix_int_ser;

/// Refuse a node at start when its store policy cannot serve its role.
///
/// A consensus node keeps its per-epoch epoch store and its per-epoch consensus
/// store on the local disk. Both are latency-sensitive, and a static remote
/// namespace document cannot name a directory that changes at every epoch.
/// `epoch_parent` holds `epoch_<N>`; `consensus_parent` holds `<N>`. A fullnode
/// is not checked.
///
/// # Errors
///
/// Returns `Unsupported` when a consensus node has no consensus store path,
/// when either directory is outside the policy root, or when the policy routes
/// either per-epoch store to the distributed backend or to no backend.
#[cfg(feature = "distributed-tidehunter-session")]
pub fn validate_distributed_store_policy(
    runs_consensus: bool,
    epoch_parent: &std::path::Path,
    consensus_parent: Option<&std::path::Path>,
) -> std::io::Result<()> {
    if !runs_consensus {
        return Ok(());
    }
    #[cfg(feature = "sharded-wal")]
    {
        let Some(consensus_parent) = consensus_parent else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "a consensus node requires a consensus store path",
            ));
        };
        if let Some(reason) =
            tidehunter_util::distributed_consensus_policy_error(epoch_parent, consensus_parent)
        {
            return Err(std::io::Error::new(std::io::ErrorKind::Unsupported, reason));
        }
    }
    #[cfg(not(feature = "sharded-wal"))]
    let _ = (epoch_parent, consensus_parent);
    Ok(())
}

pub type StoreError = typed_store_error::TypedStoreError;
#[derive(Debug, PartialEq)]
pub(crate) enum StorageType {
    Rocks,
    TideHunter,
}

/// A helper macro to simplify common operations for opening and debugging TypedStore (currently internally structs of DBMaps)
/// It operates on a struct where all the members are DBMap<K, V>
/// The main features are:
/// 1. Flexible configuration of each table (column family) via defaults and overrides
/// 2. Auto-generated `open` routine
/// 3. Auto-generated `read_only_mode` handle
/// 4. Auto-generated memory stats method
/// 5. Other convenience features
///
/// 1. Flexible configuration:
///    a. Static options specified at struct definition
///
/// The definer of the struct can specify the default options for each table using annotations
/// We can also supply column family options on the default ones
/// A user defined function of signature () -> Options can be provided for each table
/// If an override function is not specified, the default in `typed_store::rocks::default_db_options` is used
/// ```
/// use typed_store::rocks::DBOptions;
/// use typed_store::rocks::DBMap;
/// use typed_store::rocks::MetricConf;
/// use typed_store::DBMapUtils;
/// use core::fmt::Error;
/// /// Define a struct with all members having type DBMap<K, V>
///
/// fn custom_fn_name1() -> DBOptions {DBOptions::default()}
/// fn custom_fn_name2() -> DBOptions {
///     let mut op = custom_fn_name1();
///     op.options.set_write_buffer_size(123456);
///     op
/// }
/// #[derive(DBMapUtils)]
/// struct Tables {
///     /// Specify custom options function `custom_fn_name1`
///     #[default_options_override_fn = "custom_fn_name1"]
///     table1: DBMap<String, String>,
///     #[default_options_override_fn = "custom_fn_name2"]
///     table2: DBMap<i32, String>,
///     // Nothing specified so `typed_store::rocks::default_db_options` is used
///     table3: DBMap<i32, String>,
///     #[default_options_override_fn = "custom_fn_name1"]
///     table4: DBMap<i32, String>,
/// }
///
///
///```
///
/// 2. Auto-generated `open` routine
///    The function `open_tables_read_write` is generated which allows for specifying DB wide options and custom table configs as mentioned above
///
/// 3. Auto-generated `read_only_mode` handle
///    This mode provides handle struct which opens the DB in read only mode and has certain features like dumping and counting the keys in the tables
///
/// Use the function `Tables::get_read_only_handle` which returns a handle that only allows read only features
///```
/// use typed_store::rocks::DBOptions;
/// use typed_store::rocks::DBMap;
/// use typed_store::DBMapUtils;
/// use core::fmt::Error;
/// /// Define a struct with all members having type DBMap<K, V>
///
/// fn custom_fn_name1() -> DBOptions {DBOptions::default()}
/// fn custom_fn_name2() -> DBOptions {
///     let mut op = custom_fn_name1();
///     op.options.set_write_buffer_size(123456);
///     op
/// }
/// #[derive(DBMapUtils)]
/// struct Tables {
///     /// Specify custom options function `custom_fn_name1`
///     #[default_options_override_fn = "custom_fn_name1"]
///     table1: DBMap<String, String>,
///     #[default_options_override_fn = "custom_fn_name2"]
///     table2: DBMap<i32, String>,
///     // Nothing specified so `typed_store::rocks::default_db_options` is used
///     table3: DBMap<i32, String>,
///     #[default_options_override_fn = "custom_fn_name1"]
///     table4: DBMap<i32, String>,
/// }
/// #[tokio::main]
/// async fn main() -> Result<(), Error> {
///
/// use typed_store::rocks::MetricConf;let primary_path = tempfile::tempdir().expect("Failed to open temporary directory").keep();
/// let _ = Tables::open_tables_read_write(primary_path.clone(), typed_store::rocks::MetricConf::default(), None, None);
///
/// // Get the read only handle
/// let read_only_handle = Tables::get_read_only_handle(primary_path, None, None, MetricConf::default());
/// // Use this handle for dumping
/// let ret = read_only_handle.dump("table2", 100, 0).unwrap();
/// Ok(())
/// }
/// ```
/// 4. Auto-generated memory stats method
///    `self.get_memory_usage` is derived to provide memory and cache usage
///
/// 5. Other convenience features
///    `Tables::describe_tables` is used to get a list of the table names and key-value types as string in a BTreeMap
///
/// // Bad usage example
/// // Structs fields most only be of type Store<K, V> or DMBap<K, V>
/// // This will fail to compile with error `All struct members must be of type Store<K, V> or DMBap<K, V>`
/// // #[derive(DBMapUtils)]
/// // struct BadTables {
/// //     table1: Store<String, String>,
/// //     bad_field: u32,
/// // #}
pub use typed_store_derive::DBMapUtils;

#[cfg(all(test, feature = "distributed-tidehunter-session"))]
#[path = "lib_tests.rs"]
mod lib_tests;
