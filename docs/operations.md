# Service and operations

## Endpoints

| Method and path | Role | Purpose |
| --- | --- | --- |
| `GET /health` | Public | Readiness and API schema. |
| `GET /api/cache/{tenant}/{key}` | Tenant or operator | Read or schedule a fetch. Query fields are `stale`, `epoch` and `revision`. |
| `PUT /api/origin/{tenant}/{key}` | Operator | Set the modeled object's body, version, freshness, cost and availability. Changing its version purges the previous cache entry. |
| `DELETE /api/cache/{tenant}/{key}` | Operator | Retire one key's active lease and remove its copies. |
| `DELETE /api/cache/{tenant}` | Operator | Purge a tenant without affecting other tenants. |
| `GET /api/ops/{tenant}` | Operator | Exact request, queue, worker and outcome counters, disk status and bounded audit. |
| `POST /api/ops/{tenant}/reconcile` | Operator | Collect expired RAM and disk records and return usage. |
| `GET /api/config`, `PUT /api/config` | Operator | Read or atomically reload the versioned configuration. |
| `POST /api/http-profile` | Operator | Evaluate a checked HTTP exchange. |

Encode keys as a single URI segment. The HTTP service transports modeled UTF-8 bodies. The library accepts arbitrary bytes. Responses carry `Cache-Control: no-store`. Freshness and origin duration fields use milliseconds. Set a modeled object body to `null` for a negative result. Change `available` or `delay_ms` with the same body and version to inject transit conditions. A newer version requires a durable invalidation before the server changes its modeled origin snapshot.

Loopback without credentials is for single-operator local use. With `--credentials FILE`, supply a JSON object with `admin` and `tenants`. Give every configured tenant a distinct token and use a distinct admin token. Tokens must contain 24 to 128 visible ASCII characters. Requests use the `Authorization: Bearer …` header. For a remote connection, put the service behind your TLS terminator. A non-loopback bind requires credentials. Use an external connection limit and request timeout at the proxy boundary. The application caps headers, path length, handler count, JSON payloads, per-tenant workers, and total pending refresh work.

A retired generation may still occupy a physical permit until its backend operation returns or reaches its deadline. The operator ledger exposes this distinction. `peak_system` counts active and queued jobs. `peak_active` counts physical origin calls. `queued_deadline` and `origin_deadline` separate where time was spent. `skipped_retired` counts queued work that lost its lease before an origin slot became available. `origin_timeouts` counts active leases that expired in the cache. Purges can fence a completion while the saturated tenant briefly returns `429`.

## Persistence and recovery

Use one cache process per database path on a local persistent volume. A process lock prevents a second owner. A row contains a format tag, origin version, four timestamps, fetch cost, payload kind, size, and a checksum bound to tenant and key. SQLite makes replacement, quota trimming, durable invalidation, and the time high-water mark transactional. SQLite's ordered index preserves the disk LRU order across restarts. Equal ticks break ties by key. The service runs an index integrity check on open. A bad object checksum removes just that row on read.

If the database fails to open or an invalidation returns a storage error, the operation failed. Stop the affected service before troubleshooting. Preserve the database and its rollback journal together. Inspect a copy with SQLite's integrity check. If the cache remains damaged, start with a new database path and repopulate from your authoritative origin. Keep the old copy for diagnosis. Starting with a new path creates a cold cache. Reconciliation removes expired records through the service and reports the resulting charged bytes. The service's programmed origin map lives in memory and must be reloaded after restart.

## Checked HTTP profile

Pass `http` in place of `freshness` for a modeled origin with a complete GET 200 or 404 exchange and explicit cache directives. The response fields are `method`, `status`, header maps `request` and `response`, and `sent_at_ms`, `received_at_ms`, `evaluated_at_ms`. The profile accounts for `Date`, `Age`, transit delay and residence. Shared freshness precedence and revalidation directives constrain stale behavior. It rejects variant responses, credentials, partial requests, ambiguous headers and unsupported directive combinations. Use a separate, complete HTTP proxy for negotiation, heuristic expiration or generic HTTP revalidation. [RFC 9111](https://www.rfc-editor.org/rfc/rfc9111).
