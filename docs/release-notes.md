Epoch Cache is a Rust library and service for versioned objects, byte quotas, and bounded refreshes. This preview includes five policies, a checked HTTP profile, optional SQLite persistence, a TypeScript viewer, and a standalone evidence verifier.

Download the archive for your platform and extract it. Run `./epoch-cache serve --viewer viewer` from the extracted directory, or use `epoch-cache.exe` on Windows. Open the address printed by the service. The viewer includes the policy comparison from that platform's build. The source archive contains the Rust library, fixtures, scripts, and contract tests.

The full evidence archive records matched replay, injected process exits, and a real HTTP-client purge race. Verify the download with `SHA256SUMS`. The `SOURCE` asset identifies the release commit.

This preview has open coverage for physical power cuts, long-running production traffic, repeatable latency claims on dedicated hardware, and the brief's flagship source and history requirements. The HTTP profile accepts a conservative subset of cacheable exchanges. See the repository's scope and operator runbook for the contract.
