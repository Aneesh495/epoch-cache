# Code walkthroughs

## 1. One conditional refresh

Start at [Cache::begin](../src/cache.rs), which checks a read constraint and allocates a lease when the existing copy is unavailable or stale. The lease keeps an immutable reference to the predecessor. The [service worker](../src/service.rs) takes the tenant's physical permit outside the cache lock and snapshots the modeled origin. [Cache::complete](../src/cache.rs) checks lease identity and deadline before accepting bytes. A matching unchanged reply extends the validated copy's freshness without creating a replacement payload.

Try this by creating an origin object with a short fresh TTL, reading until fresh, and reading again after it expires. The `start` audit row identifies the conditional version.

## 2. A purge during origin work

[The loopback driver](../scripts/live.py) waits for a stale response to acquire a refresh and confirms an origin call is in flight. The hard purge [locks the tenant](../src/cache.rs) and transactionally removes its disk record before retiring its lease. The delayed response enters completion, sees that its generation lost ownership, and records `fenced`. Its successor enters backoff when the origin becomes unavailable. The UI shows this in Operator after opening `live.json`.

## 3. A cold object displaces several small ones

[Memory::insert](../src/policy.rs) rounds the charge and places a candidate into the recency window. When the window spills, it determines the set of main residents whose removal would cover the byte deficit. It compares the candidate's recent-frequency cost value with those residents' total value. A tie leaves the main entries resident. The [independent model](../scripts/verify.py) implements the same contract using a dictionary and sorted candidates and checks all resulting charges and hits.

## 4. Reopening after a lost process

[Disk::open](../src/disk.rs) checks format, integrity, file ownership and high-water time. It reuses SQLite's durable LRU index without copying payloads into RAM. [The injected subprocess test](../src/disk.rs) exits after record mutation, trimming, watermark update or commit, then opens the same database and checks the recovered value and quota. A corrupt header at one key is isolated on access. The [runbook](operations.md) describes recovery when the entire catalog cannot be opened.
