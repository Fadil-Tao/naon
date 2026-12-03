# naon

*naon* is Sundanese for "what".

A learning project: a Go reimplementation of [Neon](https://github.com/neondatabase/neon)'s
separated storage and compute, with **SQLite** as the compute instead of Postgres.
Commits go to a safekeeper quorum, pages live in a pageserver (and S3), and any
branch can be read at any LSN.

```
app (@libsql/client, Drizzle)  ──Hrana/HTTP──┐
naon CLI ────────────────────────────────────┤
                                             ▼
                      control plane: databases, branches, SQLite computes
                         │ WAL                          │ pages
                         ▼                              ▼
                  safekeepers ×3 (quorum) ────► pageserver ──► S3 (optional)
```

## Quick start

```bash
docker compose up -d --wait
go install ./cmd/naon

naon db create shop
naon db branch shop preview
naon db shell shop -branch preview      # BEGIN/COMMIT work; .help for commands
naon db url shop -branch preview        # http://preview--shop.localhost:8080
```

## Use from an app

naon speaks [Hrana](https://github.com/tursodatabase/libsql/blob/main/docs/HRANA_3_SPEC.md),
libSQL's SQL-over-HTTP protocol, so Turso's clients work unchanged:

```js
import { createClient } from "@libsql/client";
const db = createClient({ url: "http://preview--shop.localhost:8080" });
await db.execute({ sql: "SELECT * FROM users WHERE id = ?", args: [1] });
```

The hostname picks the database: `<branch>--<db>.<domain>`, or `<db>.<domain>` for
`main`. `*.localhost` resolves to your machine with no setup; other domains need a
wildcard DNS entry (`hrana_domains` in `controlplane.toml`).

## Status

Works: create, branch at any LSN, time-travel reads (`naon db shell shop -at 0/4220`),
interactive transactions, quorum commits, writer fencing, S3 upload.

Missing: auth, pageserver GC and compaction (disk grows forever), stopping idle
computes. Not for production.

## Layout

```
cmd/naon            CLI (thin HTTP client)
cmd/controlplane    control plane server: management API + Hrana
cmd/pageserver      pageserver
cmd/safekeeper      safekeeper
internal/compute    SQLite VFS that reads pages and writes WAL
internal/...        pageserver, safekeeper, controlplane, hrana packages
e2e/libsql          @libsql/client + Drizzle end-to-end tests
```

## Acknowledgements and licensing

This is an independent project. It is **not affiliated with, endorsed by, or
sponsored by Neon**. "Neon" is a trademark of its owner; the name "naon" is
Sundanese and was chosen for that meaning.

The design follows Neon's pageserver architecture, and some parts are Go
translations of code from [neondatabase/neon](https://github.com/neondatabase/neon),
which is licensed under the
[Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0). 

Areas based on Neon's design or code:

| Area | Package |
| --- | --- |
| Key and keyspace | `internal/pageserver/key` |
| Delta and image layers | `internal/pageserver/layer` |
| Layer map | `internal/pageserver/layermap` |
| Timeline metadata, flush, `wait_lsn` | `internal/pageserver/timeline` |
| Disk B-tree, block and blob I/O | `internal/pageserver/diskbtree`, `blockio`, `blobio` |
| WAL decode and redo | `internal/pageserver/waldecode`, `walrecord`, `walredo` |
| Remote storage index | `internal/pageserver/remote` |

Everything else, including the project structure, tests and glue code, is
original work.
