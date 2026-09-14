# Epoch Cache

Epoch Cache is an embeddable Rust cache and network service for versioned, replaceable objects. It gives each tenant a byte quota and a refresh queue. A slow origin can serve bounded stale copies during an outage. A hard purge revokes the relevant refresh leases and removes the durable copy before acknowledging success.

![Epoch Cache architecture](docs/diagrams/01-architecture.svg)

## Quick start

Use the native bundle from [GitHub Releases](https://github.com/Aneesh495/epoch-cache/releases). Unpack it, then run from the extracted directory.

```sh
./epoch-cache serve --viewer viewer
```

On Windows, run `epoch-cache.exe`. Open [localhost:8080](http://127.0.0.1:8080) for the replay comparison and operator ledger. Release bundles include a comparison captured by the build. To build from source, use Rust 1.88.0, Node 24.21.0, Python 3.13, a C toolchain for bundled SQLite, and Make.

```sh
make bootstrap
make test
make demo OUT=out/demo
make serve
```

To run with persistence, set one or more `tenants.*.disk_bytes` quotas in the exported config and pass `--disk` with a database path in an existing writable directory.

```sh
target/release/epoch-cache config > cache.json
target/release/epoch-cache serve --config cache.json --disk ./cache.db --viewer viewer/dist
```

### Put and read a modeled origin object

```sh
curl -fsS -X PUT http://127.0.0.1:8080/api/origin/alpha/report \
  -H 'Content-Type: application/json' \
  -d '{"version":{"epoch":1,"revision":1},"body":"hello","freshness":{"fresh":30000,"revalidate":1000,"on_error":5000},"cost":120,"delay_ms":5,"available":true}'
curl -s http://127.0.0.1:8080/api/cache/alpha/report
curl -s http://127.0.0.1:8080/api/cache/alpha/report
curl -fsS http://127.0.0.1:8080/api/ops/alpha
curl -fsS -X DELETE http://127.0.0.1:8080/api/cache/alpha/report
```

The first read typically returns `202 loading`. Poll until it returns a terminal response. `202 joined` means another request already holds the lease. `404 negative` identifies a cached miss, `429 queue_full` means the tenant exhausted its refresh budget, and `503 backoff` follows a failed fetch. A read can request stale serving with `?stale=true` and a lower version bound with `epoch` and `revision`.

## Replay and verify

```sh
python3 scripts/fixtures.py expensive-scan 10000 trace.csv
target/release/epoch-cache replay --input trace.csv --out sample-run \
  --name expensive-scan --policy cost-aware --bytes-per-tenant 12288
make acceptance OUT=out/full
make verify OUT=out/full
```

Open the run's `report.json` or the campaign's `evidence.json` in the viewer. The campaign executes all five policies against six matched streams and byte budgets. It includes repeated cold-start timing trials on four traces and checks recovery after forced process kills. It checks each response, lease generation, origin charge, and byte accounting against a separate implementation. It also runs a live HTTP purge and outage scenario and rejects four semantic forgeries after regenerating their checksums.

## Design and scope

The library takes explicit millisecond ticks and provides a `begin` / `complete` API. Use `start_origin` when claiming physical work to distinguish a backend timeout from a queue expiry. A caller can plug in its own origin while the service supplies a bounded, programmable one. The five policies are LRU, LFU, windowed frequency, a cost-per-byte baseline, and a recency-window policy that uses measured origin cost and recent frequency. All five share the same correctness core.

- [Freshness and invalidation contract](docs/contract.md)
- [Service API and operator runbook](docs/operations.md)
- [Benchmark methods and acceptance scope](docs/evidence.md)
- [Architecture diagrams](docs/diagrams/README.md) and [design decisions](docs/decisions.md)
- [Source-linked walkthroughs](docs/walkthroughs.md)

Epoch Cache focuses on replacing copies within an origin-cost and freshness budget. Nexus stores and coordinates distributed state. Tessera builds persistent retrieval indexes. Torque's cache is a component of a broader proxy. Epoch Cache exposes the same per-key temporal rules and reporting through its library, replay CLI, and service. [Nexus](https://github.com/Aneesh495/nexus/blob/e4199561a96b1ab2ee91f31bba3963f69231bec3/README.md), [Tessera](https://github.com/Aneesh495/tessera/blob/40f21a1f27efc6979f370e0e945a1d93d4dd4379/README.md), [Torque](https://github.com/Aneesh495/torque/blob/38caaa69d3162d2f29cec3257f87a28a227d98ff/README.md).

A reference locality diagnostic for saved replay traces is available via
`python scripts/locality.py trace.csv --capacities 1 4 16 64`.
It computes exact distinct reuse distances and fully associative object-count
LRU miss curves separately per tenant. It is deliberately not a prediction
of byte-quota, expiration, purge or origin-dependent production cache behavior.
