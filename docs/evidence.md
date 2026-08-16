# Evidence and limits

## Acceptance campaign

| Gate | Evidence and scope |
| --- | --- |
| G01 | 10,000 small interleavings against a separate list-based specification, plus explicit quota, payload, Unicode directory, clock overflow, negative, and stale-boundary checks. The model uses two tenants, three alpha keys, LRU and a two-entry RAM quota. |
| G02 | 42 process-exit schedules across overwrite, quota trim, watermark update, purge and commit. Separate cases damage a record and the disk LRU index. Three forced kills cover dirty pages after overwrite and purge, plus a committed purge. Full replay submits 1,152,000 input rows to each of five policies. Real power interruption and unusual filesystems remain open. |
| G03 | Matched byte budgets and request streams for LRU, LFU, window, cost-per-byte and cost aware. Evidence includes miss ratio, bytes, cost, p95, p99, allocation, fairness and SLO misses. Inputs span a Twitter sample, two CDN projections, Wikimedia popularity and two synthetic traces. Dedicated hardware and measured upstream costs remain open. |
| G04 | A real HTTP client fills a high-cost key, starts its refresh, purges it before the reply, and drops its origin. A separate storm expires three queued tasks and one active origin while beta makes progress. An active timeout triggers outage backoff and leaves an eligible stale copy available to opted-in reads. Exact counters and receipts are retained. |
| G05 | Independent Python state model recalculates every replay event and matched-run summary. Four negative controls modify generation, clock, origin work, and throughput while recomputing their checksums. The same verifier checks the captured loopback receipts. |
| G06 | Native packages exercise an unpacked binary and viewer. A source archive delivers the library and fixtures. The release workflow verifies the source commit, guarded disk setup, checksummed artifacts and install receipts. |

The proof code is in [the tiny state model](../tests/model.rs), [disk process tests](../src/disk.rs), [HTTP client campaign](../scripts/live.py), and [independent replay checker](../scripts/verify.py). Full coverage is scoped by the actual release archive and its platform receipts. The flagship source and commit requirements remain open.

## Timing and accounting

All policies start cold on identical rows. The CDN traces use 98,304 charged bytes per tenant. The other traces use 12,288. Policy order rotates by workload. Each row captures a real process-local monotonic interval covering lookup, optional origin payload construction, publication, and the state snapshot. It excludes CSV parsing, trace generation, CSV output, and asynchronous network delays. p95 and p99 use exact nearest-rank order statistics. Allocation counts come from the process allocator wrapper during those same intervals and include reallocations. The allocator instrumentation contributes overhead, so these timings describe the experiment setup. The outer harness uses an independent monotonic wall clock and brackets the complete replay process.

A miss is a request without a served copy, including a backoff with no body. Negative hits satisfy a request without serving positive bytes. Byte hit rate divides positive bytes served by requested payload bytes in the source fixture. Origin work uses fixture cost units, with a lower cost assigned to a matching conditional response. The Wikimedia CDN uses observed response time to first byte as a proxy. The Meta CDN uses modeled byte costs. Origin work saved compares to the fixture's uncached full-fetch work. Freshness violations are checked separately from p95 and origin savings. Jain's index here compares tenant byte-hit rates. It measures symmetry of hit rates even when tenant request counts differ. Worker progress is verified separately through live counters.

The event ledger records tenant, key, source-clock tick, class, lease generation, version, completion, origin work, served bytes, active latency, allocation, and RAM charge. The verifier regenerates fixture inputs, replays admission decisions and freshness independently, and checks the counters and rates against the ledger. SHA-256 binds the captured files to the source manifest. An attacker who can replace an entire measurement session and all its timing witnesses remains outside this proof model.

## Repeated trials

The full campaign adds five cold-start trials per policy on each of four traces. Each trial reads the same 16,000-row prefix. The policy order rotates through all five positions for each workload. This adds 100 runs and 1.6 million replayed reads to the 5.76 million primary reads. The verifier checks every row of each run and compares deterministic counters between repetitions. `repetitions.json` retains the ordered trial settings, per-process wall times and the minimum, median and maximum of each run's p95 and p99. The viewer displays the p99 range when a selected policy has repetitions. These shared-runner measurements show variance under the recorded conditions. They do not establish a dedicated-hardware speedup.

## Recovery receipts

The disk tests capture the 42 exit schedules and three forced kills in `recovery.log`. The parent confirms the database changed after the child flushed dirty pages. Two kills interrupt open transactions with a rollback journal. The third follows a committed purge. On reopen the tests compare every retained payload and confirm another tenant's data survives. The verifier checks the checkpoint identities, recovered counts, watermarks and quota bounds. These are process-level failures on a filesystem that remains powered. [SQLite cache flush](https://www.sqlite.org/c3ref/db_cacheflush.html) and [rollback journal](https://www.sqlite.org/fileformat.html#the_rollback_journal).

## Workloads

The synthetic scan and working-set shift emphasize different parts of the cost calculation. Higher avoided cost can come with a worse byte hit rate or fewer low-cost hits. Use the full comparison and the per-tenant counters when interpreting results. The Wikipedia workload carries measured popularity weights and synthetic access order. The Twitter projection keeps the captured order within each second and uses modeled cost and expiration. See [fixture provenance](../fixtures/README.md).

The frequency sketch and window build on the admission design described in the TinyLFU paper. Exact resident rank, variable-size admission, and aggregate victim value are local choices. [TinyLFU](https://arxiv.org/abs/1512.00727).
