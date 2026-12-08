# Engine source used by the Sui TPS fork

`crates/typed-store/Cargo.toml` pins the distributed engine by git:
`Loris-EPFL/tidehunter-distributed@baa7846d253baf9099ee4ad97badb30553deb250`
(branch `wave3/70-generic-distributed-db`), feature `experimental-distributed`. Earlier
pins: `2a2a8b78` (branch `wave3/41-read-park`), `bfa3d39a` (branch `wave3/37-copy-lanes`), `af90af49` (branch `wave3/29-harness-modes`), `9076518cb9e166e41b382d41bcc644db94aa332b`.

The measured binaries below were built while the dependency was a local path
to the integration tree recorded in this section, not from the git pin. That
tree is not identical to any of these pins.

- Engine crate: `/home/hybr1d/Desktop/PDM/TideHunter/scratch/Wave3/wt/tidehunter`
- Engine workspace: `/home/hybr1d/Desktop/PDM/TideHunter/scratch/Wave3/wt`
- HEAD commit: `a0bab15250da52638702ca135fab74056842469d`
- Worktree state: 93 staged/modified entries at first recording, 115 at build
  C. The tree is shared with live engine agents, so the index (and therefore
  `git stash create`) moves even when no tracked source byte changes.
- Tracked-source content digest (recompute with the command below):
  builds A and B used `d206ece791cdc7967d24f6ab059f3f934c8aed5ee3e7ce9fa54ebef028b863d2`
  (stable 2026-12-01T23:36Z-2026-12-02T00:19Z; an earlier check-only state was
  `d9587973...742f2`). The engine changed before build C: build C used
  `842bf7a6dd81f8f9b89a264b1e29ea3731a9aab6d6917b589a78c794518969a1`
  (full tracked tree `64987c1b73770c928639d9648d0a8c46d5216b38f25a0968c6ab17b52575c12b`),
  identical before (00:55Z) and after (01:10Z) the build.
- `git stash create` (index + worktree) snapshots: before build A
  (2026-12-01T23:36Z) `24eda52e8a19e13a7052d3a190395e8147709b27`; between
  builds A and B (2026-12-02T00:12Z) `128f1c25537feba75ca834ca073115f0395e5519`;
  before build B (00:19Z) `ff903987466d91c53d83cdc817fffa76568e2cde`;
  before build C (00:55Z) `66d84e9c81c4737b4cff0d7f1a60c03a8981eabc`;
  after build C (01:10Z, content unchanged)
  `44126e6e88cd478cda67e89984c6b109d2731fc3`

Compute the content digest:

    cd /home/hybr1d/Desktop/PDM/TideHunter/scratch/Wave3/wt
    git ls-files -z tidehunter tidehunter-fabric third-party | xargs -0 sha256sum | sha256sum

Reproduce the full snapshot (index + worktree) from a recorded stash commit.
Archive the whole tree, not just the crate directories: the engine members use
`workspace = true` for shared dependencies, so the workspace root
`Cargo.toml`/`Cargo.lock` and `third-party/` are part of the build input.

    cd /home/hybr1d/Desktop/PDM/TideHunter/scratch/Wave3/wt
    git archive 66d84e9c81c4737b4cff0d7f1a60c03a8981eabc | tar -x -C <engine-workspace>

## Measured-run binaries

- Build A `scratch/SuiTps/bin/sui-tps-2026-12-02/`: release `sui`, `sui-node`,
  `stress` + engine `storage-node`, built 2026-12-01T23:37-00:06Z from engine
  content digest `d206ece7...b863d2`. Superseded.
- Build B `scratch/SuiTps/bin/sui-tps-2026-12-02b/`: same engine content
  digest, `sui-core` transactions value cache raised to 2x for upstream parity
  (`MystenLabs/sui@df317bbf5e6c76dc99244b52b356db04601c60e3`,
  `crates/sui-core/src/authority/authority_store_tables.rs:301`). Rebuilt
  2026-12-02T00:24-00:35Z in 11m13s; `storage-node` is the same
  `kv-research` binary built from the same engine digest at 00:06Z. Superseded.
- Build C `scratch/SuiTps/bin/sui-tps-2026-12-02c/`: engine content digest
  `842bf7a6...8969a1`, transactions cache 2x, plus the port of upstream
  `ffda814a72` (PR #28182): the retention-independent
  `prune_executed_tx_digests` cadence replaces the fork's
  `prune_executed_tx_digests_th` call path in `sui-core`. Release built
  2026-12-02T00:57:15-01:08:59Z in 11m44s; `storage-node` rebuilt from the
  same engine digest 01:08:59-01:10:27Z (1m28s). sha256 recorded next to them.

## Engine API delta this fork now follows

The current engine removed the owner-RPC operational read-I/O sampler
(`tidehunter@2d49a9cc`, "distributed: remove owner-RPC payload reads and legacy
history"): `remote_db::OperationalReadIoMonitor`,
`remote_db::OperationalReadIoSnapshot`, `tcp::ReadExecutorStats` and
`Db::operational_read_io_monitor` no longer exist. `typed-store` drops the two
metrics families built from them (`tidehunter_operational_read_io`,
`tidehunter_shard_read`) and keeps the coordinator-side adapter counters and
per-keyspace read-cache gauges, which still exist
(`Db::try_remote_counters`, `Db::try_remote_keyspace_cache_counters`).
