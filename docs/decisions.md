# Architecture decisions

## 01. Scope the core to replaceable origin copies

An authoritative store would need durable application writes, transaction ordering across multiple keys, and a different recovery contract. Cache objects can be evicted without losing the authority to fetch them. The engine commits cache copies, admissions, and invalidations. The service's modeled origin is a separate interface and lives in memory. The library can connect to a persistent external origin.

## 02. Require explicit clock ticks

Implicit wall time makes expiration and concurrency failures hard to reproduce. Passing ticks makes the freshness state machine deterministic and exposes inverted clocks before they can refresh an object. The library rejects a per-tenant regression. The service anchors UNIX time to monotonic elapsed time. The disk high-water mark detects a backward reopen even when RAM metadata has been lost.

## 03. Scope identity and quotas to a tenant

A global victim set makes a burst in one tenant capable of starving another. Each tenant has its own budget, directory, policy statistics, leases and worker permits. A randomized tenant hash selects the shard mutex. Tenants sharing a shard may contend on short state operations. A suspended origin call holds a physical worker permit and releases the state lock.

## 04. Split keys into exact byte prefixes and suffixes

A fingerprint-only index makes exact key isolation depend on collision behavior. The directory stores borrowed lookup slices across two maps and groups the first eight bytes under a shared prefix. Both levels use exact equality. Keys with shared namespaces amortize directory prefix storage. Isolated keys pay an extra lookup. The replacement index keeps a full key for removal, which is included in the charge.

## 05. Charge variable objects with explicit size classes

Object count misses the cost of variable payloads. The charge rounds payload, key and index allowance to a 64-byte boundary. Payloads use immutable reference-counted byte allocations so readers and conditional leases can share them. This keeps accounting inspectable while leaving control of returned handles to the embedder. Process memory and logical cache charge are different measurements.

## 06. Treat leases as one-use generation fences

Cancelling a slow backend call alone cannot guarantee the completion never arrives. Only the current lease under the tenant lock can publish and only before the deadline. A purge commits durable deletion, removes RAM state, and retires the lease. New leases receive a new sequence. The audit logs bounded purge records for diagnosis while durable deletion prevents old disk rows from coming back.

## 07. Separate logical reservation from physical work

A purge can retire many reservations while backend calls are still running. Issuing replacement work for each immediately could multiply pressure on the failing backend. The service checks a physical pending permit and a separate active-worker permit per tenant. Deadline accounting includes time spent waiting for a worker. A retired call can finish and be proven fenced without being able to grow the physical queue.

## 08. Distinguish SWR from a known outage

SWR permits a response while validation is pending. A failed origin introduces retry backoff and uses its own error deadline. The request opts in to both stale classes and can require a minimum origin version. Negative results only use their capped fresh window. The response class and audit let an operator distinguish a healthy conditional refresh from recorded origin failure.

## 09. Use SQLite for the durable record catalog

A custom append log would require recovery, free-space reclamation, durable purge ordering and a separate index protocol. SQLite gives one transactional boundary around validated record bytes, LRU changes, quota trimming and timeline updates. A versioned record header and checksum add per-key validation. Rollback journaling and an exclusive process lock trade write concurrency for a narrow recoverable commit path.

## 10. Compare a candidate with the complete byte victim set

An object can cost more than several smaller residents combined. The window policy compares frequency with the combined value of the required victims. The cost-aware variation multiplies recent frequency by measured fetch cost and ranks main victims by cost density and resident hits. LRU, LFU, a cost-only policy and a frequency-only window isolate the effect of that choice.

## 11. Accept a bounded HTTP profile

Full HTTP caching needs negotiation, validators, request directive semantics, partial representations, and status-specific handling. The optional profile validates a complete GET exchange with explicit freshness and rejects cases whose reuse would require an unsupported rule. Corrected Age includes transit and residence. Shared-cache directives can disable stale serving. The normal object model can also supply freshness independently of HTTP.

## 12. Verify emitted decisions from captured evidence

A summary cannot establish that all intended origin work ran. The replay writes one row per request and the verifier owns a separate decision model. It reconstructs lease generations, admission, freshness and origin charges and recalculates reported counters and rates. The full release includes the source and the input hashes so the checks can rerun independently. A loopback campaign additionally exercises the actual service and physical worker counters.
