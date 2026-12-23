# Architecture diagrams

Each diagram has editable Graphviz source and a rendered SVG. Regenerate with `dot -Tsvg INPUT.dot -o OUTPUT.svg`.

- Architecture · [source](01-architecture.dot) · [render](01-architecture.svg)
- Freshness state · [source](02-freshness.dot) · [render](02-freshness.svg)
- Purge racing a slow refresh · [source](03-purge-race.dot) · [render](03-purge-race.svg)
- Isolation boundaries · [source](04-tenant-shards.dot) · [render](04-tenant-shards.svg)
- Exact compressed directory · [source](05-key-directory.dot) · [render](05-key-directory.svg)
- Window admission · [source](06-admission.dot) · [render](06-admission.svg)
- Logical and physical work · [source](07-scheduler.dot) · [render](07-scheduler.svg)
- Durable record replacement · [source](08-durable-write.dot) · [render](08-durable-write.svg)
- Opening the disk tier · [source](09-restart.dot) · [render](09-restart.svg)
- Checked HTTP exchange · [source](10-http-profile.dot) · [render](10-http-profile.svg)
- Independent evidence replay · [source](11-evidence.dot) · [render](11-evidence.svg)
- Verified release path · [source](12-release.dot) · [render](12-release.svg)
