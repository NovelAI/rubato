# Performance

`rubato-bench gen` generates synthetic traffic of four services: about 14 spans per trace, the spans of a trace pushed over up to 45 s, and some spans with large attribute values. `rubato-bench query` runs common query forms against any Tempo-API endpoint, and checks every answer against what was sent:

| query | TraceQL or endpoint |
|---|---|
| trace by ID | `GET /api/traces/{id}` and `GET /api/v2/traces/{id}`, for recent traces and for the oldest |
| correlation ID | `{ span.correlation_id = "<id>" } \| select(span."user_id")` over 1 h, 24 h and 7 d, limit 20 |
| user ID, payment intent | `{ span.user_id = "<id>" }` over 24 h, limit 100; `{ span.payment_intent_id = "<id>" }` over 24 h, limit 20 |
| dashboard searches | `{ resource.service.name = "<svc>" && name = "Generate Image" && status != error && span.http.status_code = 200 }` and its variants for text and for errors, 6 h, limit 500 |
| two-service errors | `{ resource.service.name = "<backend>" } && { resource.service.name = "<payments>" } && { status = error }`, 6 h, limit 500 |
| scans | `{ duration > 2s }` and `{ span.http.status_code >= 500 }`, 1 h, limit 100 |
| tags | tag names v1 and v2; values of `resource.service.name`, `span.http.status_code` and `name`, 1 h |
| metrics | `{ status = error } \| count_over_time() by (resource.service.name)`, `{ } \| rate() by (resource.service.name)`, `quantile_over_time(duration, .9) by (name)`, 1 h at a 60 s step, and an instant query |

Every measurement below ran in a Kubernetes cluster on nodes with 96 vCPUs, with all data on a shared VAST NFS volume. Times are in milliseconds and were measured from a pod in the same cluster, one request at a time; "faster" is Tempo's time divided by rubato's.

## Production

rubato replaced Tempo 2.8.2 as the trace store of the deployment in December 2026: 4 pods with 4 CPUs each, `--wal-sync-ms 1000`, all data on the shared NFS volume. Every rubato pod copies the exports it accepts to the Tempo deployment it replaced (`--tee-url`), which kept its configuration: 8 distributors, 8 ingesters with replication factor 3, compactors, a querier and query frontend, memcached, and an S3 object store. Both therefore hold the same traffic, except for spans Tempo drops (below).

Trace IDs and correlation IDs were sampled from rubato's data at ages from 10 minutes to the oldest it held. Each was asked of both systems from a pod in the same cluster, one request at a time, alternating which system went first, over a new connection per request. Times are server time: time to first byte minus connection setup. Measured on December 30, 2026, when rubato held 34 hours of data.

| query | Tempo p50 / p90 / p99 ms | rubato p50 / p90 / p99 ms | faster at p50 / p90 / p99 |
|---|---|---|---|
| trace by ID v2 (72 traces, 10 min to 33 h old) | 168 / 210 / 286 | 1.94 / 3.56 / 11.6 | 87x / 59x / 25x |
| correlation ID, 1 h window ending at least 10 min ago (30 IDs) | 982 / 1,458 / 1,514 | 4.80 / 6.67 / 11.2 | 205x / 219x / 136x |
| correlation ID, 1 h window ending at the present (6 IDs) | 1,015 / 1,145 / 1,202 | 28.7 / 43.7 / 58.9 | 35x / 26x / 20x |
| correlation ID, the last 24 h (36 IDs) | 16,970 / 17,970 / 18,852 | 102 / 119 / 148 | 166x / 151x / 127x |
| correlation ID, all 34 h (12 IDs) | 24,584 / 25,187 / 25,927 | 99.0 / 108 / 122 | 248x / 233x / 213x |

Both systems returned the same traces for all 156 lookups, with the same span counts for trace by ID.

An earlier run, on December 29 with 19 hours of data, measured a 19 h correlation ID search whose window ended in the past (48 IDs) at 5.0 / 8.3 / 11.7 ms in rubato against 13,974 / 14,509 / 14,760 ms in Tempo, 2,795x at the median; those times include DNS and connection setup, about 2 ms. Over one kept-alive connection the same day, trace by ID took 1.20 ms at the median in rubato against 175 ms in Tempo (146x), and a 1 h correlation ID search ending in the past took 0.80 ms against 1,165 ms (1,456x). Sending these requests to each rubato pod directly instead of through the Service gave the same times, so forwarding a query to the other nodes adds no measurable time.

A search whose window reaches the present also covers the traces that rubato still holds in memory before writing them to a segment. They have no index, so each node checks them one by one on one thread before it searches its segments; in these runs that took about 90 to 100 ms. A 1 h search ending at the present took 87 to 97 ms, one ending 1 minute earlier 12 ms, and one ending 2 minutes or more earlier 2 to 3 ms. The cost depends on the traffic of the last minute, not on the amount of data held, so it does not grow with retention, whereas Tempo's time grows with the window. Grafana's time ranges end at the present, so Grafana searches pay it.

Tempo drops spans that rubato keeps. Over the first 34 hours, Tempo's distributors discarded 0.37 % of the spans they received with reason `live_traces_exceeded` while still answering the export with success, and in 2 of 5 sampled traces Tempo held fewer spans than rubato (38 of 57 and 25 of 51), all of them also in rubato. Tempo's distributors counted the same number of received spans as rubato accepted from clients, so every copy reached Tempo. In one of the December 29 lookups, Tempo's 1 h search did not find a trace that was 13 minutes old, and found it in a later 19 h search.

## Same load, same cluster

Tempo 2.8.2 ran from the `tempo-distributed` Helm chart with the values of the production deployment: 8 distributors, 8 ingesters with replication factor 3, 3 compactors, 1 querier, 1 query frontend, and memcached. rubato ran as 4 pods with 4 CPUs each. One loader pod pushed the same synthetic load to both at once over OTLP/gRPC for 20 minutes. The query suite ran 120 s after the load ("recent") and again 35 minutes later ("settled"), when Tempo answered from its backend blocks; 20 requests per query type. Measured on December 19, 2026, on an earlier revision of rubato.

| query, p50 ms | Tempo recent | rubato recent | faster | Tempo settled | rubato settled | faster |
|---|---|---|---|---|---|---|
| trace by ID v2, recent | 13.3 | 0.84 | 16x | 93.8 | 1.00 | 94x |
| trace by ID v2, oldest | 147 | 0.60 | 245x | 108 | 0.56 | 193x |
| trace by ID v2, protobuf | 6.00 | 0.58 | 10x | 86.0 | 0.55 | 156x |
| trace by ID v1, recent / oldest | 56.0 / 203 | 1.20 / 0.86 | 47x / 236x | 97.9 / 136 | 1.69 / 0.86 | 58x / 158x |
| correlation ID, 1 h | 321 | 1.42 | 226x | 460 | 2.06 | 223x |
| correlation ID, 24 h | 342 | 1.46 | 234x | 47.0 | 1.26 | 37x |
| correlation ID, 7 d | 220 | 1.14 | 193x | 21.5 | 0.81 | 27x |
| user ID, 24 h | 496 | 5.64 | 88x | 35.9 | 3.98 | 9x |
| payment intent, 24 h | 290 | 1.30 | 223x | 307 | 2.34 | 131x |
| dashboard, image ok / errors, 6 h | 94.1 / 85.2 | 19.8 / 16.8 | 4.8x / 5.1x | 83.2 / 64.3 | 16.8 / 16.0 | 5.0x / 4.0x |
| dashboard, text ok / errors, 6 h | 75.0 / 73.4 | 23.0 / 17.6 | 3.3x / 4.2x | 73.3 / 63.2 | 18.0 / 16.1 | 4.1x / 3.9x |
| two-service errors, 6 h | 467 | 31.4 | 15x | 172 | 31.5 | 5.5x |
| scan `duration > 2s`, 1 h | 22.6 | 4.48 | 5.0x | 13.7 | 4.32 | 3.2x |
| scan `http.status_code >= 500`, 1 h | 30.1 | 7.92 | 3.8x | 19.9 | 9.62 | 2.1x |
| tag names v1 | 43.5 | 0.45 | 97x | 602 | 0.43 | 1,400x |
| tag names v2 | HTTP 500 | 0.47 | | HTTP 500 | 0.47 | |
| tag values: service / status code / name | 19.2 / 129 / 15.3 | 0.52 / 0.44 / 0.51 | 37x / 293x / 30x | 126 / 4,870 / 152 | 0.47 / 0.43 / 0.57 | 268x / 11,326x / 267x |
| metrics: errors by service / instant | HTTP 500 | 57.2 / 71.9 | | no series | 54.0 / 52.7 | |
| metrics: rate by service / p90 by name | HTTP 500 | 1,823 / 2,167 | | no series | 1,619 / 1,846 | |

Every rubato answer passed its checks against the manifest of what was sent. Tempo's settled times for repeated queries are helped by its `frontend-search` cache, which answers a repeated search over backend blocks from memcached; the first settled query, the 1 h correlation ID search, shows the uncached time. Tempo failed every tag names v2 request with HTTP 500 from its query frontend. Without a metrics generator, as the production deployment runs, Tempo answers TraceQL metrics over recent data with HTTP 500 and over older data with no series.

| resources | Tempo | rubato, 4 pods |
|---|---|---|
| push latency under that load, p50 / p90 / p99 | 2.26 / 2.97 / 4.78 ms | 1.35 / 1.79 / 2.80 ms |
| CPU at 1,100,000 spans/s, the most the loader generated | 37.2 cores | 16.4 cores |
| peak memory at 1,100,000 spans/s | 273 GB | 61 GB |
| stored bytes per span, steady state | about 127 | about 67 |

During the 20 minutes of load, Tempo used about 3.6 times the CPU and 5.9 times the memory of rubato, summed over its pods. Tempo's figures include its distributors, ingesters, compactors and its S3 object store; for the peak test only, its rate limits were raised so that it accepted the load. rubato acknowledged pushes after writing them to its WAL and fsynced the WAL within 1 s (`--wal-sync-ms 1000`); without that flag it fsyncs before every acknowledgement and its push latency is higher than Tempo's, which does not fsync before acknowledging.

## Seven days of synthetic data

A 4-pod rubato cluster (4 CPUs and 24 GiB per pod) held 7 days of generated traffic of that shape while it kept ingesting. The same query forms ran against the production Tempo 2.8.2 deployment, which held 7 days of real traffic; the trace IDs and attribute values asked for were sampled from its own data first. rubato's times are the medians of six hourly runs of 20 requests per query type; Tempo's are 20 requests per lookup and tag query, 10 per 1 h and 6 h search, and 5 per 24 h search. Measured on December 23, 2026.

| query | Tempo p50 / p90 / p99 ms | rubato p50 / p90 / p99 ms | faster at p50 / p90 / p99 |
|---|---|---|---|
| trace by ID v2, recent | 161 / 196 / 211 | 0.78 / 1.01 / 1.54 | 206x / 194x / 137x |
| trace by ID v2, oldest | 151 / 177 / 209 | 0.71 / 0.83 / 1.10 | 213x / 213x / 190x |
| trace by ID v2, protobuf | 174 / 256 / 288 | 0.59 / 0.72 / 1.00 | 295x / 356x / 288x |
| trace by ID v1, recent | 161 / 220 / 228 | 1.38 / 104 / 133 | 117x / 2.1x / 1.7x |
| trace by ID v1, oldest | 147 / 199 / 230 | 1.28 / 104 / 119 | 115x / 1.9x / 1.9x |
| correlation ID, 1 h | 658 / 794 / 839 | 0.81 / 5.16 / 8.25 | 812x / 154x / 102x |
| correlation ID, 24 h | 15,968 / 16,046 / 16,063 | 0.87 / 8.40 / 10.8 | 18,354x / 1,910x / 1,489x |
| correlation ID, 7 d | no answer: the connection closed after 116 s (2 of 2) | 1.20 / 32.8 / 38.9 | |
| user ID, 24 h | 2,146 / 4,552 / 4,818 | 3.51 / 85.6 / 126 | 611x / 53x / 38x |
| dashboard, image ok, 6 h | 538 / 1,323 / 7,292 | 12.3 / 15.0 / 46.1 | 44x / 88x / 158x |
| dashboard, image errors, 6 h | 376 / 1,190 / 5,143 | 11.4 / 13.0 / 22.8 | 33x / 92x / 226x |
| dashboard, text ok, 6 h | 439 / 1,260 / 4,280 | 12.5 / 14.6 / 16.1 | 35x / 86x / 267x |
| dashboard, text errors, 6 h | 431 / 1,183 / 4,079 | 12.2 / 14.3 / 15.3 | 35x / 83x / 266x |
| two-service errors, 6 h | 6,517 / 6,603 / 6,656 (1 of 10 failed at 32 s) | 22.1 / 27.0 / 32.3 | 294x / 245x / 206x |
| scan `duration > 2s`, 1 h | 38.9 / 181 / 525 | 2.28 / 2.73 / 3.12 | 17x / 66x / 168x |
| scan `http.status_code >= 500`, 1 h | 120 / 200 / 393 | 7.62 / 8.61 / 14.1 | 16x / 23x / 28x |
| tag names v1 | 2,654 / 2,760 / 4,544 | 0.39 / 0.51 / 0.83 | 6,805x / 5,412x / 5,475x |
| tag names v2 | HTTP 500 (20 of 20) | 0.38 / 0.41 / 0.83 | |
| tag values: service | 696 / 792 / 1,209 | 0.35 / 0.41 / 0.66 | 1,989x / 1,932x / 1,832x |
| tag values: `http.status_code` | 15,618 / 18,872 / 20,046 | 0.36 / 0.39 / 0.63 | 43,383x / 48,390x / 31,819x |
| tag values: span name | 1,627 / 1,806 / 1,921 | 0.42 / 0.48 / 0.59 | 3,874x / 3,762x / 3,256x |
| metrics: errors by service, 1 h | HTTP 500 | 356 / 389 / 625 | |
| metrics: rate by service, 1 h | HTTP 500 | 9,912 / 10,375 / 10,945 | |
| metrics: p90 duration by name, 1 h | HTTP 500 | 10,813 / 11,637 / 12,784 | |

With 5 to 20 requests per query type, the p99 is close to the slowest request on both sides. The two systems held different data of a similar shape, so some searches matched different numbers of traces; the "ok" dashboard searches matched none in Tempo's data, so Tempo read the whole 6 h for them. The v1 trace-by-ID endpoint is slower than v2 in rubato at the 90th percentile, for reasons not yet found; Grafana's Tempo datasource uses v2.

rubato stored about 67 bytes per span, against Tempo's 127. rubato's memory in this run, which included the hourly runs of the query suite, was higher than in the 20-minute run above; where it goes is not yet analysed.

`rubato-bench --help` lists the options to reproduce these runs against any Tempo-API endpoint.
