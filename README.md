# rubato

rubato is a trace store written in Rust. It accepts OTLP and answers Grafana Tempo's query API, including full TraceQL, TraceQL metrics and gRPC streaming, so Grafana's Tempo datasource works against it unchanged. It is one binary that keeps its data in plain files, and it scales out by running more copies of itself on a shared NFS volume: no Kafka, no object store, no memberlist, and no separate ingester, compactor or querier roles.

## Performance

rubato replaced Tempo 2.8.2 as the trace store of a production Kubernetes deployment in December 2026. It runs there as 4 pods with 4 CPUs each on a shared NFS volume and copies every export it accepts to the Tempo deployment it replaced (`--tee-url`), so both hold the same traffic. Trace IDs and correlation IDs were sampled from rubato's data, 10 minutes to 33 hours old, and each was asked of both systems from a pod in the same cluster, one request at a time, alternating which system went first. Times are in milliseconds of server time (time to first byte without connection setup), measured on December 30, 2026. Every lookup returned the same traces from both systems.

| query | Tempo p50 / p90 | rubato p50 / p90 | rubato faster at p50 |
|---|---|---|---|
| trace by ID (72 traces) | 168 / 210 | 1.94 / 3.56 | 87x |
| correlation ID, 1 h window ending at least 10 minutes ago (30 IDs) | 982 / 1,458 | 4.80 / 6.67 | 205x |
| correlation ID, the last 24 h (36 IDs) | 16,970 / 17,970 | 102 / 119 | 166x |
| correlation ID, all 34 h that rubato held (12 IDs) | 24,584 / 25,187 | 99 / 108 | 248x |

Tempo's time grows with the window, because it reads the attribute columns of every block in it. rubato answers from per-segment indexes, so its time does not grow with the window. A window that ends at the present, as a Grafana time range does, also covers the traces that rubato still holds in memory, which have no index: each node checks them one by one, which took about 100 ms in these runs. A window that ends a few minutes in the past skips them: on December 29, a 19 h search ending in the past took 5.0 ms in rubato against 14.0 s in Tempo (2,795x), counting connection setup, and over a kept-alive connection trace by ID took 1.2 ms in rubato against 175 ms in Tempo (146x). `docs/performance.md` has these runs in full, a head-to-head run under the same synthetic load, and a seven-day run.

## Building

rubato needs a stable Rust toolchain (edition 2024); SQLite and zstd are compiled from source by their crates.

```
cargo build --release -p rubato
```

The binary is `target/release/rubato`. `docker build -t rubato .` builds an image whose entrypoint runs `rubato --data /data`. `cargo test --workspace` runs the test suite, which `docs/testing.md` describes.

## Running one node

```
rubato --data /path/to/data --node local
```

The node listens on port 3200 for the Tempo HTTP API, gRPC streaming queries, and OTLP/HTTP at `/v1/traces`, and on port 4317 for OTLP/gRPC. In Grafana, add a Tempo datasource with the URL `http://<host>:3200`.

## Running a cluster

A cluster is several copies of the same binary started with `--cluster` on one shared directory. It needs:

- a volume that every node mounts read-write, such as an NFS export with access mode `ReadWriteMany` in Kubernetes, mounted with `lookupcache=pos` or `lookupcache=none` so that a node never misses a file another node created; cluster mode checks the mount option at startup on Linux;
- a node name that stays the same across restarts (`--node`, the pod name in a StatefulSet), made of ASCII letters, digits, `.`, `_` and `-`, because each node keeps its write-ahead log and segments under `nodes/<name>/`;
- an address that the other nodes can reach (`--advertise`).

```
rubato --data /data --cluster --node rubato-0 --advertise 10.0.0.5:3200 --wal-sync-ms 1000
```

Every node accepts spans and queries, so clients use one Service in front of all of them. Each trace belongs to one node, chosen by rendezvous hashing over the live nodes; the node that receives a push writes it to its own log, acknowledges it, and forwards it to the owner. Queries fan out to every node. Nodes find each other through lease files on the shared volume, with no gossip and no DNS discovery. A node that is gone for 12 heartbeats (60 s by default) has its directory adopted by a surviving node, which replays its log and serves its data until the node returns, so the data of a crashed or removed node stays readable.

`deploy/rubato.yaml` is a Kubernetes example: a StatefulSet of 4 pods with 4 CPUs and 24 GiB each, Guaranteed QoS, one `ReadWriteMany` volume, readiness on `/ready` and liveness on `/live`. Set its storage class and image before use. Size the volume for about 70 bytes per span over the retention period (spans/s times 70 B times the retention in seconds), plus `--disk-reserve-gib` (16 GiB by default), below which nodes refuse pushes with a retryable error.

`--wal-sync-ms 1000` acknowledges a push once it is written to the log and fsyncs the log within 1 s, so a machine crash can lose at most about one second of acknowledged spans; without it, every acknowledgement waits for an fsync. The peer routes under `/internal/` share port 3200 and do not authenticate, so restrict access to that port to the cluster's own pods with a network policy.

## Documentation

| document | contents |
|---|---|
| `docs/architecture.md` | data layout, write path, segments and indexes, read path, and cluster coordination |
| `docs/operations.md` | every option, disk space and its metrics, upgrades, and known limitations |
| `docs/performance.md` | the benchmark setups and all results |
| `docs/testing.md` | the tests, including the deterministic simulation of a cluster under faults |
| `crates/traceql/README.md` | the TraceQL engine and its known differences from Tempo |

The workspace holds the server (`crates/rubato`), the TraceQL engine (`crates/traceql`), a load generator and query suite for any Tempo-API endpoint (`crates/rubato-bench`), and the protobuf code generator (`crates/protogen`).

## License

rubato is licensed under the GNU Affero General Public License, version 3 only (AGPL-3.0-only); see `LICENSE`. `crates/traceql` ports parts of Grafana Tempo's TraceQL implementation, which is AGPL-3.0-only, and `crates/rubato/proto/tempo.proto` is a trimmed copy of Tempo's Apache-2.0 `tempopb` definitions; `NOTICE` lists what derives from Tempo and under which license.
