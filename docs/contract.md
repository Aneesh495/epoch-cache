# Cache contract

## Identity and order

Identity is the exact UTF-8 key and its configured tenant. A key has 1 to 512 bytes subject to the configured lower limit and contains no control character. A version is an ordered pair of unsigned integers `(epoch, revision)`. An application moves to a higher epoch when it replaces its origin identity or resets its origin revision sequence. Within a single lease with a known predecessor, a lower version and changed bytes under an equal version are rejected. Callers must publish changes with a new version and choose a hard purge when old copies must stop serving immediately. The cache keeps a bounded predecessor snapshot for conditional fetches.

Callers supply nondecreasing ticks per tenant. Every freshness window has an exclusive upper bound. The network service uses epoch milliseconds anchored once to a monotonic clock. A persisted timeline high-water mark prevents opening the same DB at an earlier tick. Embedders must use a coherent restart clock and a common origin identity for the lifetime of a disk database.

## Serving decisions

| Outcome | Conditions |
| --- | --- |
| Fresh | Requested version floor is met and the tick precedes the fresh deadline. |
| Negative | Same as fresh for an origin-confirmed absence. Freshness is capped by the negative TTL. |
| Revalidating | An eligible positive copy has reached its fresh deadline, stale was requested, the SWR deadline has not elapsed, and the key has no active failure backoff. A lease is started if one can be reserved. |
| Outage stale | A fetch failed or timed out, retry backoff is active, stale was requested, an eligible positive copy exists, and its error-stale deadline has not elapsed. |
| Loading | No eligible copy can be served and a refresh lease was allocated. |
| Joined | No eligible copy can be served and another lease already owns the refresh. |
| Backoff | Recent failure has suppressed origin work and no eligible outage-stale copy can be served. |
| Queue full | No eligible copy can be served and the tenant has no reservation. |

Stale copies require an explicit read opt-in. Both stale windows are relative to the fresh deadline. A negative object has no stale window. If a request supplies a minimum origin version, every returned object must meet it. A conditional unchanged response is valid only for the pinned predecessor version. Clock overflow and invalid responses fail with typed errors.

## Mutation

A lease binds the cache instance, tenant, exact key, per-tenant sequence, predecessor version, and expiry. The refresh must still own the key's slot and precede its deadline to publish. A completed, cancelled, purged, otherwise retired, or cross-instance lease cannot publish. At the expiry tick, a still-resident lease yields `Expired`; an already swept lease yields `Fenced`. Duplicate callbacks are safe. Cancelled asynchronous service requests do not retire shared work required by other clients.

Call `Cache::start_origin` when an embedder begins physical origin work. It returns true only for the first activation of a current lease. Once activated, expiry records an origin timeout and suppresses retries until the lease deadline plus the configured retry interval. A read that observes expiry first makes the same transition as a completion that reaches the deadline. A queued lease can expire before activation. In that case no failure backoff is recorded. A retired lease cannot create backoff for its successor.

A hard purge and publication serialize under the tenant's shard. When persistence is enabled, purge commits the deletion transaction before invalidating the RAM object and retiring the lease. Later calls cannot receive the deleted copy. A read that already returned its immutable object handle may still hold those bytes. New origin work after the purge can populate the cache. The bounded audit ring records purge and lease generations. The durable deletion carries the invalidation across restart without retaining an unbounded per-key tombstone index.

## Quotas

A RAM charge is payload size plus two copies of key length plus an index allowance, rounded to 64-byte classes. The payload is one immutable shared allocation. Metadata, pending predecessor references, counters, the frequency sketch, audit, and caller-owned handles have separate bounds or lifetimes. The quota is a logical accounting limit. Allocator slack and process RSS can differ from the charge.

The disk quota is per tenant and counts the serialized record, key and catalog allowance. SQLite also constrains database pages. The rollback journal and short-lived write space add to physical disk footprint. Runtime snapshots and backoff keys have explicit per-tenant caps. Reload can change RAM quotas, timing, policy and audit retention. It validates the complete new configuration before changing any tenant. Work already leased retains its original expiry.
