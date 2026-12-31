# Local Tempo 2.8.2

This directory runs `grafana/tempo:2.8.2` as a single binary in Docker, as the baseline target for `rubato-bench`. The configuration in `tempo.yaml` follows a `tempo-distributed` deployment where one process allows it: its query frontend, querier, compactor and retention settings, 168 h retention, and search enabled.

Differences from such a deployment:

- Storage is the local filesystem in a Docker volume instead of S3.
- There is no memcached, no memberlist, and the replication factor is 1.
- The per-tenant ingestion limits are raised. One local ingester holds every live trace, so Tempo's default limits (15 MB/s, 10,000 live traces per ingester) would discard most of a load above those limits.

Ports are offset so that they do not collide with other Tempo containers on the same machine.

| port | purpose |
|---|---|
| 23200 | Tempo HTTP API and `/metrics` |
| 24317 | OTLP/gRPC |
| 24318 | OTLP/HTTP |

The container is named `rubato-bench-tempo` and keeps its data in the Docker volume `rubato-bench-tempo_tempo-data`.

## Start

```sh
cd scripts/tempo-local
docker compose up -d
curl -s localhost:23200/ready   # prints "ready" after about 15 s
```

## Reset

A benchmark run expects an empty Tempo, because the query suite treats traces that are not in its manifest as wrong answers unless `--allow-foreign` is given. Remove the volume to start empty:

```sh
docker compose down -v
docker compose up -d
```

## Stop

```sh
docker compose down      # keeps the data volume
docker compose down -v   # also deletes the data
```

## Use with rubato-bench

`docs/performance.md` describes the query suite that `rubato-bench` runs against this target; `rubato-bench --help` lists its options.
