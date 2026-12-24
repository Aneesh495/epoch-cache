Epoch Cache is a Rust library and service for versioned objects, byte quotas, and bounded refreshes. This preview includes five policies, a checked HTTP profile, optional SQLite persistence, a TypeScript viewer, and a standalone evidence verifier.

Download the archive for your platform and extract it. Run `./epoch-cache serve --viewer viewer` from the extracted directory, or use `epoch-cache.exe` on Windows. Open the address printed by the service. The viewer includes the policy comparison from that platform's build. The source archive contains the Rust library, fixtures, scripts, and contract tests.

The service now puts an active origin timeout into bounded backoff. Strict reads receive a backoff response. Stale-enabled reads can use an eligible copy within its error window. A worker checks ownership before calling the origin, so queued work retired by a purge can be skipped.

The full evidence archive covers 5.76 million primary reads plus 1.6 million reads in 100 cold-start timing trials. It includes 64,000 requests each from Wikimedia and Meta CDN traces, the prior synthetic and production-derived fixtures, 42 process exits, three forced kills, and a live HTTP purge and timeout scenario. The viewer shows repeated p99 latency ranges. Verify the download with `SHA256SUMS`. The `SOURCE` asset identifies the release commit.

This preview has open coverage for physical power cuts, long-running production traffic, calibrated upstream costs, latency claims on dedicated hardware, and the brief's flagship source and history requirements. The HTTP profile accepts a conservative subset of cacheable exchanges. See the repository's scope and operator runbook for the contract.
