// Copyright (c) Mysten Labs, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Heap profile dumps and allocator statistics of a long restore, for the
//! diagnosis of its memory. Off unless `SUI_TOOL_HEAP_DIR` is set; then the
//! process must run with `MALLOC_CONF=prof:true,lg_prof_sample:21`. The name
//! has no `_RJEM_` prefix: `RocksDB` builds the same jemalloc unprefixed, so
//! it also serves every C allocation of the process, as in `sui-node`.
//!
//! The directory gets `snapshot.tsv` with the begin and end of every index
//! snapshot pass longer than a second, `stats.tsv` with one row every 10
//! seconds, and per dump
//! `dump-NN-<reason>.heap` (for `jeprof`), `.maps` and `.stats`. A dump is
//! taken when the restored objects pass one of `SUI_TOOL_HEAP_DUMP_OBJECTS`,
//! when the anonymous memory passes one of `SUI_TOOL_HEAP_DUMP_ANON_GIB`,
//! `SUI_TOOL_HEAP_AFTER_INGEST_SECONDS` after the last object is inserted and
//! once when the restore ends. A restore that would end before the dump after
//! ingest waits for it. `HEAP_DUMP <path>` on stdout names each complete heap
//! file, so a harness can copy it at once.

/// Object counts of the dumps without `SUI_TOOL_HEAP_DUMP_OBJECTS`.
const DUMP_OBJECTS: &str = "60000000,120000000,215000000,320000000,520000000";
/// Anonymous memory, in GiB, of the dumps without `SUI_TOOL_HEAP_DUMP_ANON_GIB`.
const DUMP_ANON_GIB: &str = "24,45,65,80,95,110";
/// Seconds after the ingest without `SUI_TOOL_HEAP_AFTER_INGEST_SECONDS`.
const AFTER_INGEST_SECONDS: u64 = 240;

/// Values still to pass, ascending.
struct Thresholds(std::collections::VecDeque<u64>);

impl Thresholds {
    /// Parses a comma-separated list, each entry times `unit`.
    fn parse(list: &str, unit: u64) -> anyhow::Result<Self> {
        let mut values = list
            .split(',')
            .filter(|entry| !entry.trim().is_empty())
            .map(|entry| {
                entry
                    .trim()
                    .parse::<u64>()
                    .ok()
                    .and_then(|value| value.checked_mul(unit))
                    .ok_or_else(|| anyhow::anyhow!("invalid heap dump threshold {entry:?}"))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        values.sort_unstable();
        Ok(Self(values.into()))
    }

    /// The highest value that `value` passes now. Each value is passed once.
    fn pass(&mut self, value: u64) -> Option<u64> {
        let mut passed = None;
        while self.0.front().is_some_and(|&next| value >= next) {
            passed = self.0.pop_front();
        }
        passed
    }
}

#[cfg(all(not(target_env = "msvc"), feature = "jemalloc"))]
mod jemalloc {
    use super::{AFTER_INGEST_SECONDS, DUMP_ANON_GIB, DUMP_OBJECTS, Thresholds};
    use anyhow::{Context, anyhow, ensure};
    use std::collections::{HashMap, HashSet};
    use std::ffi::{CString, c_char};
    use std::fs::File;
    use std::io::Write;
    use std::os::unix::ffi::OsStrExt;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Mutex, OnceLock};
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
    use sui_snapshot::reader::{RESTORE_INGEST_DONE, RESTORED_OBJECTS};
    use tikv_jemalloc_ctl::{epoch, raw, stats, stats_print};

    const GIB: u64 = 1 << 30;
    /// Time between two looks at the snapshot threads, and looks per second.
    const TICK: Duration = Duration::from_millis(200);
    const TICKS_PER_SECOND: u32 = 5;
    /// Seconds between two rows of `stats.tsv`.
    const ROW_SECONDS: u32 = 10;
    /// The index snapshot threads of the distributed and the native backend.
    const SNAPSHOT_THREADS: [&str; 2] = ["hybrid-snapshot", "snapshot"];
    /// `nanosleep` and `clock_nanosleep`: a snapshot thread between its passes.
    #[cfg(target_arch = "x86_64")]
    const SLEEP_SYSCALLS: [&str; 2] = ["35", "230"];
    #[cfg(target_arch = "aarch64")]
    const SLEEP_SYSCALLS: [&str; 2] = ["101", "115"];

    struct Profile {
        dir: PathBuf,
        /// Number of the next dump; held for a whole dump.
        next: Mutex<u32>,
        after_ingest: Duration,
        /// Set when the dump after ingest is written. `Relaxed`: its files
        /// are complete on disk, no memory passes through this flag.
        after_ingest_taken: AtomicBool,
    }

    static PROFILE: OnceLock<Profile> = OnceLock::new();

    pub(super) fn start() -> anyhow::Result<()> {
        let Some(dir) = std::env::var_os("SUI_TOOL_HEAP_DIR").map(PathBuf::from) else {
            return Ok(());
        };
        // SAFETY: `opt.prof` is a `bool`.
        let profiling = unsafe { raw::read::<bool>(b"opt.prof\0") }
            .map_err(|error| anyhow!("read opt.prof: {error}"))?;
        ensure!(
            profiling,
            "SUI_TOOL_HEAP_DIR needs MALLOC_CONF=prof:true,lg_prof_sample:21"
        );
        let list = |name: &str, default: &str| std::env::var(name).unwrap_or(default.to_owned());
        let objects = Thresholds::parse(&list("SUI_TOOL_HEAP_DUMP_OBJECTS", DUMP_OBJECTS), 1)?;
        let anon = Thresholds::parse(&list("SUI_TOOL_HEAP_DUMP_ANON_GIB", DUMP_ANON_GIB), GIB)?;
        let after_ingest = match std::env::var("SUI_TOOL_HEAP_AFTER_INGEST_SECONDS") {
            Ok(seconds) => seconds
                .parse()
                .with_context(|| format!("SUI_TOOL_HEAP_AFTER_INGEST_SECONDS {seconds:?}"))?,
            Err(_) => AFTER_INGEST_SECONDS,
        };
        std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
        let mut passes = File::create(dir.join("snapshot.tsv"))?;
        writeln!(passes, "event\ttid\tthread\tbegin_unix_s\tunix_s\tseconds")?;
        let mut rows = File::create(dir.join("stats.tsv"))?;
        writeln!(
            rows,
            "unix_s\tobjects\trss_anon\tminflt\tallocated\tactive\tresident\tretained\tmetadata\tmapped"
        )?;
        ensure!(
            PROFILE
                .set(Profile {
                    dir,
                    next: Mutex::new(0),
                    after_ingest: Duration::from_secs(after_ingest),
                    after_ingest_taken: AtomicBool::new(false),
                })
                .is_ok(),
            "the heap profile started twice"
        );
        std::thread::Builder::new()
            .name("heap-profile".to_owned())
            .spawn(move || watch(rows, passes, objects, anon))?;
        Ok(())
    }

    /// Runs until the process exits.
    fn watch(mut rows: File, mut passes: File, mut objects: Thresholds, mut anon: Thresholds) {
        let mut tick = 0u32;
        let mut ingest_done = None;
        let mut busy = HashMap::new();
        let mut seen = HashSet::new();
        loop {
            if let Err(error) = snapshot_passes(&mut passes, &mut busy, &mut seen) {
                eprintln!("snapshot pass watch failed: {error:#}");
            }
            tick = tick.wrapping_add(1);
            if !tick.is_multiple_of(TICKS_PER_SECOND) {
                std::thread::sleep(TICK);
                continue;
            }
            let second = tick / TICKS_PER_SECOND - 1;
            if ingest_done.is_none() && RESTORE_INGEST_DONE.load(Ordering::Relaxed) {
                ingest_done = Some(Instant::now());
            }
            if let (Some(done), Some(profile)) = (ingest_done, PROFILE.get())
                && !profile.after_ingest_taken.load(Ordering::Relaxed)
                && done.elapsed() >= profile.after_ingest
            {
                dump("after-ingest");
                profile.after_ingest_taken.store(true, Ordering::Relaxed);
            }
            let restored = RESTORED_OBJECTS.load(Ordering::Relaxed);
            let rss_anon = rss_anon().unwrap_or_default();
            if let Some(passed) = objects.pass(restored) {
                dump(&format!("objects{passed}"));
            }
            if let Some(passed) = anon.pass(rss_anon) {
                dump(&format!("anon{}GiB", passed / GIB));
            }
            if second.is_multiple_of(ROW_SECONDS)
                && let Err(error) = row(&mut rows, restored, rss_anon)
            {
                eprintln!("heap profile row failed: {error:#}");
            }
            std::thread::sleep(TICK);
        }
    }

    /// A snapshot pass holds its cut from its first to its last step, and its
    /// thread sleeps between two passes, so a thread that is not asleep for a
    /// second or more runs a pass. The engine exports the duration of the
    /// second part of a pass only. `busy` holds, per thread, when it stopped
    /// sleeping and whether the pass is recorded as begun.
    fn snapshot_passes(
        out: &mut File,
        busy: &mut HashMap<String, (f64, bool)>,
        seen: &mut HashSet<String>,
    ) -> anyhow::Result<()> {
        for task in std::fs::read_dir("/proc/self/task")? {
            let task = task?;
            // A thread may end between two reads: skip it then.
            let Ok(name) = std::fs::read_to_string(task.path().join("comm")) else {
                continue;
            };
            let name = name.trim();
            if !SNAPSHOT_THREADS.contains(&name) {
                continue;
            }
            let Ok(call) = std::fs::read_to_string(task.path().join("syscall")) else {
                continue;
            };
            let asleep = call
                .split_whitespace()
                .next()
                .is_some_and(|number| SLEEP_SYSCALLS.contains(&number));
            let tid = task.file_name().to_string_lossy().into_owned();
            if seen.insert(tid.clone()) {
                println!("SNAPSHOT_THREAD {tid} {name} asleep={asleep}");
            }
            let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs_f64();
            if !asleep {
                let (begin, recorded) = busy.entry(tid.clone()).or_insert((now, false));
                if !*recorded && now - *begin >= 1.0 {
                    // Recorded while it runs: a pass may end with the process.
                    *recorded = true;
                    writeln!(out, "begin\t{tid}\t{name}\t{begin:.1}\t{now:.1}\t")?;
                }
            } else if let Some((begin, true)) = busy.remove(&tid) {
                let seconds = now - begin;
                writeln!(
                    out,
                    "end\t{tid}\t{name}\t{begin:.1}\t{now:.1}\t{seconds:.1}"
                )?;
            }
        }
        Ok(())
    }

    /// The last dump, after the dump that follows the ingest.
    pub(super) async fn finish() {
        let Some(profile) = PROFILE.get() else {
            return;
        };
        while RESTORE_INGEST_DONE.load(Ordering::Relaxed)
            && !profile.after_ingest_taken.load(Ordering::Relaxed)
        {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        dump("end");
    }

    fn rss_anon() -> Option<u64> {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        let line = status.lines().find_map(|l| l.strip_prefix("RssAnon:"))?;
        line.split_whitespace()
            .next()?
            .parse::<u64>()
            .ok()?
            .checked_mul(1024)
    }

    fn minor_faults() -> Option<u64> {
        let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
        // The fields after the command name: state is the first, minflt the 8th.
        stat.rsplit_once(')')?
            .1
            .split_whitespace()
            .nth(7)?
            .parse()
            .ok()
    }

    fn row(rows: &mut std::fs::File, restored: u64, rss_anon: u64) -> anyhow::Result<()> {
        let error = |error| anyhow!("jemalloc statistics: {error}");
        // The statistics are those of the last epoch.
        epoch::advance().map_err(error)?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        writeln!(
            rows,
            "{now}\t{restored}\t{rss_anon}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            minor_faults().unwrap_or_default(),
            stats::allocated::read().map_err(error)?,
            stats::active::read().map_err(error)?,
            stats::resident::read().map_err(error)?,
            stats::retained::read().map_err(error)?,
            stats::metadata::read().map_err(error)?,
            stats::mapped::read().map_err(error)?,
        )?;
        Ok(())
    }

    fn dump(reason: &str) {
        let Some(profile) = PROFILE.get() else {
            return;
        };
        let mut next = profile
            .next
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let stem = profile.dir.join(format!("dump-{:02}-{reason}", *next));
        *next += 1;
        match write_dump(&stem) {
            Ok(heap) => println!("HEAP_DUMP {}", heap.display()),
            Err(error) => eprintln!("heap dump {} failed: {error:#}", stem.display()),
        }
    }

    fn write_dump(stem: &Path) -> anyhow::Result<PathBuf> {
        let heap = stem.with_extension("heap");
        let partial = stem.with_extension("partial");
        let name = CString::new(partial.as_os_str().as_bytes())?;
        // SAFETY: `prof.dump` reads a `const char *` that names the output
        // file; `name` is NUL-terminated and lives until the call returns.
        unsafe { raw::write::<*const c_char>(b"prof.dump\0", name.as_ptr()) }
            .map_err(|error| anyhow!("prof.dump: {error}"))?;
        // procfs reports no file size, so read the text instead of copying.
        std::fs::write(
            stem.with_extension("maps"),
            std::fs::read("/proc/self/maps")?,
        )?;
        epoch::advance().map_err(|error| anyhow!("jemalloc statistics: {error}"))?;
        let text = std::fs::File::create(stem.with_extension("stats"))?;
        stats_print::stats_print(text, stats_print::Options::default())?;
        // The heap file gets its name last: then the dump is complete.
        std::fs::rename(&partial, &heap)?;
        Ok(heap)
    }
}

/// Starts the sampling thread when `SUI_TOOL_HEAP_DIR` is set.
///
/// # Errors
/// The variable is set and jemalloc runs without profiling, this build has no
/// jemalloc, a threshold list is invalid or the directory cannot be written.
pub fn start() -> anyhow::Result<()> {
    #[cfg(all(not(target_env = "msvc"), feature = "jemalloc"))]
    {
        jemalloc::start()
    }
    #[cfg(not(all(not(target_env = "msvc"), feature = "jemalloc")))]
    {
        anyhow::ensure!(
            std::env::var_os("SUI_TOOL_HEAP_DIR").is_none(),
            "SUI_TOOL_HEAP_DIR needs a build with jemalloc"
        );
        let _ = (
            Thresholds::parse,
            Thresholds::pass,
            DUMP_OBJECTS,
            DUMP_ANON_GIB,
        );
        let _ = AFTER_INGEST_SECONDS;
        Ok(())
    }
}

/// The last dump of a restore that succeeded, once the dump after the ingest
/// is taken. Returns at once when the profile is off.
pub async fn final_dump() {
    #[cfg(all(not(target_env = "msvc"), feature = "jemalloc"))]
    jemalloc::finish().await;
}

#[cfg(test)]
mod tests {
    use super::Thresholds;

    #[test]
    fn each_threshold_is_passed_once_and_a_jump_takes_one_dump() {
        let mut thresholds = Thresholds::parse("30, 10,20", 2).expect("valid list");
        assert_eq!(thresholds.pass(19), None);
        assert_eq!(thresholds.pass(20), Some(20));
        assert_eq!(thresholds.pass(20), None);
        assert_eq!(thresholds.pass(100), Some(60));
        assert_eq!(thresholds.pass(1000), None);
        assert!(Thresholds::parse("1x", 1).is_err());
        assert!(
            Thresholds::parse("", 1)
                .expect("empty list")
                .pass(u64::MAX)
                .is_none()
        );
    }
}
