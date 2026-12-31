# Testing

```
cargo test --workspace
```

The tests run against the real interfaces: OTLP in, the Tempo HTTP and gRPC API out, files in a temporary directory, and real processes where a crash matters.

| test | what it covers |
|---|---|
| `rubato/tests/single_node.rs` | one node: the trace lifecycle through live data, segments, compaction and restart, malformed input, gRPC streaming, retention, tee, tag caps, and interrupted cuts and merges |
| `rubato/tests/search.rs` | TraceQL search and metrics over live, segment and compacted data, what the indexes read, and damaged indexes |
| `rubato/tests/crash.rs` | SIGKILL during ingest: every acknowledged span returns exactly once |
| `rubato/tests/cluster.rs` | ownership, forwarding, cluster-wide queries and search shares, adoption, reclaim, and reads through views |
| `rubato/tests/freeze.rs` | a node stopped with SIGSTOP past the lease TTL fences itself and loses nothing |
| `rubato/tests/dst.rs` | deterministic simulation of the lease protocol on a simulated file system whose directory listings can be stale, with crashes, pauses, stalls, read errors and clock skew |
| `rubato/tests/partition.rs` | partitions between nodes that all reach the volume |
| `rubato/tests/chaos.rs` | three node processes under writers and a seeded schedule of SIGKILLs, SIGSTOPs, SIGTERMs, segment format changes and partitions; `RUBATO_CHAOS_SEED` and `RUBATO_CHAOS_SECS` replay and lengthen it |
| `rubato/tests/misconfig.rs` | conflicting and misconfigured processes: a second process for a node, different heartbeats and retentions, unreachable addresses, unwritable directories and unreadable leases |
| `rubato/tests/compat.rs` | node directories left by earlier releases (`tests/fixtures/<release>`) open with every acknowledged trace; `write_fixture` adds a release's fixture |
| `rubato/tests/wal.rs` | WAL fencing against former holders, replay failures, and the WAL sync interval |
| `rubato/tests/wal_torn.rs` | a WAL write that fails partway fails the WAL |
| `rubato/tests/sim.rs` | deterministic simulation of three to five real nodes under network, process, machine and disk faults, on the real disk and on a simulated one; bugs that seeds found run as scripted tests |
| `traceql/tests/*` | Tempo's example queries, engine cases, metrics, prefilter conservativeness |

`RUBATO_FAULT_INJECTION=1`, for tests only, adds `POST /internal/faults` to a node, which makes its requests to one peer fail at once or after their timeout, so that tests can partition real processes.

`RUBATO_DST_SEEDS=3000 cargo test -p rubato --test dst` runs more simulation seeds than the default 24; `RUBATO_DST_FIRST_SEED`, `RUBATO_DST_LOG=<path>` and `RUBATO_DST_TRACE=1` replay one seed and write its event log.

`tests/sim.rs` runs the nodes' own code. The node reaches each source of nondeterminism that the simulation controls through `crates/rubato/src/rt.rs`: the monotonic and wall clocks, sleeps, task and thread starts, blocking and parallel work, nonces, the seeds of hash maps whose order matters, file access, through `rt::fs`, and peer requests, through the `Transport` trait of `cluster.rs`. In production each of these is the call it replaces; the WAL writer, the WAL syncer, the cut loop and the maintenance loop each keep a thread of their own, with a single-threaded runtime for their timers. A simulation installs hooks on its thread, where tasks run one at a time on tokio's paused clock, blocking and parallel work runs inline and in order, and each task belongs to the simulated process that started it, so that a crash stops exactly that process's tasks. It can serve every file from a simulated disk held in memory (`tests/sim/disk.rs`), which SQLite reaches through a VFS that behaves as `unix-excl` (`tests/sim/vfs.rs`): writes survive a machine crash once fsynced, and unsynced ones are lost or torn, and those that a failed fsync covered stay readable but are lost, as on Linux, even after a later fsync succeeds; directory changes are durable at once, as on NFS. A simulated machine can also lose the volume for a while, as an NFS client whose server stops answering: on a soft mount each access fails with EIO and has no effect, and on a hard mount each access hangs until the volume returns. File access then takes no real time; the time it would take passes at the caller's next await. The header comment of `tests/sim.rs` lists the environment variables that choose, lengthen, run in parallel and log seeds. A process runs one simulation at a time, because SQLite's random generator is shared by its threads, so the fault tests run their seeds in child processes. A seed's result does not depend on the seeds that ran before it in a process. On the real disk, a simulation skips fsync: it crashes processes but not machines, so the kernel keeps unsynced writes. A process that ends while its machine runs on makes its unsynced writes durable, as closing its files does on NFS, except those that a failed fsync covered, which a machine crash loses until an opening of the WAL rewrites them. With a WAL sync interval, the checks allow exactly the losses that `docs/architecture.md` describes under Write path; the header comment of `tests/sim.rs` states the bounds. CI (`.github/workflows/simulation.yaml`) runs 20 random seeds of each fault test on every push to a branch; `.github/workflows/ci.yaml` runs clippy and `cargo test --workspace`, which includes the other tests in `tests/sim.rs`, on both.

The simulation does not cover every concurrent schedule of production: its tasks interleave only at await points, so the interleavings of production's threads are not explored. The real-process tests (`crash.rs`, `chaos.rs`, `freeze.rs` and `partition.rs`) run the threads as production does, without a seed that replays a schedule. The simulated disk is one consistent file system: every node sees every change at once, with no NFS attribute or lookup caching. An access that hangs on a lost hard-mounted volume takes effect at once, as a request whose answer was lost, and never later, as a request retransmitted once the volume returns. NFS caching is modelled only in `tests/dst.rs`, for the lease protocol, whose directory listings can return any state of the directory from the last ten minutes.

`RUBATO_DIFF_TEMPO=1 cargo test -p traceql --test differential` compares the search and metrics queries of `crates/traceql/tests/common/mod.rs` against a real Tempo 2.8.2 in Docker. `crates/traceql/README.md` lists the known differences.
