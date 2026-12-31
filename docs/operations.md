# Operations

## Options

| flag | default | meaning |
|---|---|---|
| `--idle-secs` | 60 | a trace is written to a segment after this long without new spans |
| `--retention-hours` | 168 | segments whose newest trace is older than this are deleted |
| `--heartbeat-ms` | 5000 | lease renewal interval; the lease TTL is 12 heartbeats, of the holder's or the observer's heartbeat, whichever is longer |
| `--scratch-dir` | system temp | local disk where segment indexes are built |
| `--sqlite-vfs` | `unix-excl` on Linux | SQLite VFS for the catalog; `unix-excl` is required on NFS |
| `--block-cache-mib` | 512 | decompressed block cache for queries |
| `--wal-sync-ms` | 0 | when above 0, a push is acknowledged once it is written to the WAL, and the WAL is `fsync`ed within this many milliseconds |
| `--query-timeout-secs` | 25 | how long a query waits for its peers, shared by the rounds of a search; a part that does not answer in time is left out and the answer is marked partial |
| `--search-threads` | number of CPUs, or the container's CPU limit | threads one query scans with, its own and pool helpers; a metrics query keeps one evaluator per thread. It also caps how many segments one cut writes in parallel, at most 8 |
| `--metrics-max-duration-secs` | 10800 | the longest range a TraceQL metrics query may span, as Tempo's `query_frontend.metrics.max_duration` (3h by default); 0 for no limit. A longer query is refused with 400 |
| `--segment-format` | 4 | the segment format to write; 3 keeps new segments readable by versions before format 4 (see Upgrades below) |
| `--index-attribute` | `correlation_id`, `user_id`, `user.id` | a span or resource attribute key to index from value to trace, for fast exact-match searches such as `{ span.correlation_id = "x" }`; repeatable, or comma-separated in `RUBATO_INDEX_ATTRIBUTES`. A search on any other key scans its time range. Applies to segments written from then on |
| `--tee-url` | none | copy every accepted export to this OTLP/HTTP URL, such as Tempo's distributor; copies are gzipped and marked with `x-rubato-tee`, and a rubato that receives a marked export stores it without copying it again. A copy refused with 429 or a 5xx, or that fails to connect or times out, is sent again with backoff for up to 30 s; a shutdown waits up to 10 s for queued copies |
| `--tee-queue-mib` | 256 | MiB of copies that may wait to be sent; a copy past it is dropped and counted in `rubato_tee_dropped_total` |
| `--tee-header` | none | a `name=value` header sent with every copy, such as `X-Scope-OrgID=<tenant>`; repeatable |
| `--disk-reserve-gib` | 16 | free space on the data volume below which pushes are refused with 503 (gRPC `UNAVAILABLE`), and into which no merge may take it |

## A WAL that does not replay

A WAL replay that fails, on a WAL file that cannot be read, has another format or a damaged header, or holds a record of a type the version does not know or too short for its type, fails the node's startup, and Kubernetes restarts the node. The replay fails again on every restart, and in cluster mode each restart claims a new epoch and adds a lease file to the node's directory. The error message names the WAL file. The operator copies that file off the volume, then moves it out of `nodes/<node>/wal/`, and the node starts on the next restart. Doing so loses the records in that file: spans acknowledged in it that were not yet written to a segment are no longer served. The copy keeps the file for inspection; this version has no tool that replays it.

## Disk space

Each node reads the data volume's free space once a second on a thread of its own, as `statvfs` reports it; on NFS the server reports it with the export's quota applied, as a VAST volume did in testing. A failed read keeps the last reading and is logged at most once a minute.

On a VAST NFS volume, the free space counts the bytes of the files exactly, but shows a write, also an fsynced one, 4 to 8 s after it, and space freed by a deletion about 7 s after it. VAST enforces the quota with the same late count, so a fast writer passes the quota by several seconds of writes before it fails with `EDQUOT`, and a write can still fail for a few seconds after the free space shows room again. A write over NFS that passes the quota fails at its `fsync`, not at the `write` call; the WAL fails for good at a failed `fsync`. A truncated file keeps its space; rubato removes files and never truncates them.

Below `--disk-reserve-gib`, the node refuses pushes with a retryable error while `/ready` stays green: every node on the volume refuses at the same time, and a client retries. Cuts, retention and the deletion of replaced segments go on, so the node keeps serving and frees space as retention expires data. The reserve keeps room for the WAL, for the cuts that empty it, and for the WAL rewrite of a restart, which copies each WAL file that holds records to replay.

Compaction starts no merge whose input, with the merges in progress in the same process and those that ended less than 20 s before the free space was read, would take the free space below the reserve; it skips such a group, and a smaller one after it may still merge. A failed read of the free space counts every ended merge until a read succeeds. The 20 s cover the volume's late count, seen at 4 to 8 s: without them, the merges of one pass each read a free space that does not show the merges before them. A process counts only its own merges; its first compaction pass runs a compaction interval after its stores open, 30 s by default, so with an interval of at least 20 s a restart does not lose the count of a merge that just ended. Merges on other nodes are not counted, so the reserve covers every node's largest merge at once, an hour of its segments (about 0.25 GB per 1,000 spans/s that the node owns), besides the WAL. A deployment sizes it as the number of nodes times one node's hour of segments, plus about 1 GiB per node for the WAL and its rewrite, and raises it when it adds nodes or traffic grows; the default of 16 GiB covers, for example, two nodes that own 20,000 spans/s each: about 10 GB of segments and 2.1 GB of WAL by that rule.

Startup removes the files of segments deleted more than the grace period ago before it replays the WAL, so a node that crashed on a nearly full volume regains the space its last merges replaced. A node that finds no such files and too little space for the rewrite, or no space at all for its lease file, fails its startup until space is freed.

| metric | meaning |
|---|---|
| `rubato_disk_available_bytes` | the volume's free space, as last read |
| `rubato_pushes_refused_disk_total` | pushes refused because the free space was within the reserve |
| `rubato_deleted_segment_bytes` | bytes of deleted segments whose files remain until the grace period ends |
| `rubato_compaction_backlog_bytes` | input of closed windows that the last pass left unmerged, for its budget or for want of free space; a group whose merge failed is not counted |

An alert on `rubato_disk_available_bytes` falling toward the reserve, on `rubato_pushes_refused_disk_total` increasing, or on `rubato_compaction_backlog_bytes` staying above zero shows a volume that is too small for the retention, or compaction that has fallen behind.

## Upgrades

Format 4 segments are not readable by versions before format 4: such a version leaves them unopened and its searches omit their traces. Every cut and compaction of this version writes format 4 unless `--segment-format 3` is set. A rollout that may roll back to an earlier version runs with `--segment-format 3` until no earlier version will run again, then drops the flag; segments written in format 3 meanwhile stay readable by both, and compaction rewrites those at levels 0 and 1 in format 4. Segments of a missing or unknown format are left unopened rather than guessed. A WAL replay fails on a WAL file of another format and on a record of a type the version does not know, since reading either as the end of the file would drop acknowledged records; a version that adds a record type or a WAL format writes it only behind a flag, as `--segment-format`, until no earlier version will run again. Versions from before December 21, 2026 read such a record as the end of the file. Each segment records which attributes it indexed, so a version that indexes an attribute that earlier versions did not still finds the attribute in their segments, by scanning them.

While a version before this one may run, during a rollout or a rollback window, `--heartbeat-ms` and `--retention-hours` stay the same on every node. An earlier version judges every lease by its own heartbeat, and a lease it wrote records none, so a node with a shorter heartbeat on either side adopts a live node that renews less often. An earlier version ignores `policy.json` and writes none, so an adopter with a shorter retention on either side expires the other node's data with its own. Change either setting in a rollout of its own once every node runs this version.

`scripts/rolling-upgrade.sh OLD_REF [NEW_REF]` builds two versions and runs a three-node cluster on one machine under load: it upgrades the nodes one at a time, crashing one of them so that a node of the other version adopts its directory, rolls back with and without `--segment-format 3` in the same way, and after each step checks every acknowledged trace by ID with all its spans, and samples of correlation, user and payment lookups. Before a release, run it against the previous release, and add the release's fixture for `tests/compat.rs`.

## Known limitations

- Search evaluates each stored fragment of a trace separately, as Tempo evaluates each block. A structural or aggregate condition whose spans are split across two fragments does not match until compaction merges them. Fragments arise from spans that arrive after a trace was written to a segment, and from traces split during a membership change or a failed forward.
- Retention removes whole segments, so a trace stays until the newest trace in its segment expires.
- Exemplars in metrics results are not implemented.
- The spans of a trace are stored twice in three cases. A crash after a segment is committed and before the WAL records that its traces are written replays those traces into a second segment. A forward that times out after the owner stored the spans is sent again, or, when the trace stays idle meanwhile, written to a segment on the forwarding node. A cut on the forwarding node that writes a trace while its forward is in flight leaves a copy there as well. Trace by ID and search results deduplicate the copies, as Tempo's combiners do, but metrics queries count their spans twice. Compaction merges copies on one node only while they are at levels 0 and 1; copies in separate level-2 segments or on two nodes stay until retention. A segment that is written but not committed, for example when the lease is lost mid-cut, is removed at the next startup when the WAL still holds all its spans.
- A search stops once it has `limit` traces, so a returned trace may combine only the fragments read before the stop. Tempo's query frontend also stops issuing jobs once it has enough results.
- Tag discovery keeps at most 100 values of a key per segment. A key with more values in any segment lists no values until that segment expires, so keys such as span names with high cardinality may list none. Live traces appear in tag lists once they are written to a segment.
- `max_live_bytes` counts the encoded size of live spans; decoded live traces take about three times that in memory.
- Trace by ID looks the trace up in the index of every segment, so its cost grows with the number of segments. Over 7 days of synthetic data on 4 nodes it takes about 1 ms (see `docs/performance.md`).
- Metrics queries have no limit on the number of series, as in Tempo's default configuration. A query grouped by an attribute with many values holds one series per value in each scan thread of each node.
- A search or metrics query whose parts reach the owner of a trace before a forward of it arrives and the forwarding node after the owner acknowledged it misses that trace, and one whose parts reach them in the other order counts it twice, without marking the answer partial. The window lasts as long as the forward, usually milliseconds; search rounds widen it, since a part that ran out of matches is not asked again. Trace by ID is not affected.
- With `--wal-sync-ms`, an owner acknowledges forwarded spans before its fsync, so a machine crash of the owner loses the forwarded spans of its last interval, which clients had sent earlier.
- The internal routes (`/internal/*`) share the HTTP port with the public API and do not authenticate peers. A client that reaches the port can push to a node directly or read the member list. The deployment must restrict access to the port with a network policy.
