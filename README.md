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
naon login                               # admin token: naon-dev (compose's; set NAON_ADMIN_TOKEN to change it)

naon db create shop                      # prints the database token once
naon db branch shop preview
naon db shell shop -branch preview      # BEGIN/COMMIT work; .help for commands
naon db url shop -branch preview        # http://preview--shop.localhost:8080
```

`naon login` checks the token and saves it with the host in `~/.config/naon/login.toml`
(mode 0600); `naon login http://other:8080` targets another control plane, and
`naon logout` removes it. `-host`/`-token` and `NAON_HOST`/`NAON_TOKEN` still override
it, and the saved token is only ever sent to the host it was saved for.

## Use from an app

naon speaks [Hrana](https://github.com/tursodatabase/libsql/blob/main/docs/HRANA_3_SPEC.md),
libSQL's SQL-over-HTTP protocol, so Turso's clients work unchanged:

```js
import { createClient } from "@libsql/client";
const db = createClient({ url: "http://preview--shop.localhost:8080", authToken: "naon_…" });
await db.execute({ sql: "SELECT * FROM users WHERE id = ?", args: [1] });
```

The hostname picks the database: `<branch>--<db>.<domain>`, or `<db>.<domain>` for
`main`. `*.localhost` resolves to your machine with no setup; other domains need a
wildcard DNS entry (`hrana_domains` in `controlplane.toml`).

Inside compose, the `dns` service answers `*.naon.internal` with the control plane.
Point your app's container at it:

```yaml
  myapp:
    dns: [172.29.53.53]
    environment:
      DATABASE_URL: http://shop.naon.internal:8080
```

`docker compose run --rm e2e` runs the client tests this way.

Compose also runs SeaweedFS as the S3 store. The pageserver uploads its layers there
(the `IN S3` column of `naon db show`); set `NAON_S3_SECRET` to change its key.

`authToken` is the database token from `naon db create` (`naon db token shop` makes a
new one); it works on every branch of that database. Tokens travel as plain HTTP
headers, so put a TLS proxy in front of naon on any shared network.

## Kubernetes

`deploy/k8s` is plain kustomize and works on any cluster (kind, k3s, minikube, …).
The base runs 3 safekeepers, a pageserver and the control plane as StatefulSets, each
with a volume from the cluster's default StorageClass. `deploy/k8s/kustomization.yaml`
adds three components on top:

| Component | What it adds | Needs |
| --- | --- | --- |
| `components/s3` | pageserver uploads layers to S3 | Secret `naon-s3` |
| `components/seaweedfs` | an in-cluster S3 (SeaweedFS) for trying naon out | Secret `naon-s3` |
| `components/ingress` | HTTPS for `*.naon.internal` through your ingress controller | Secret `naon-tls` |

```bash
docker build -t naon:dev .
kind load docker-image naon:dev          # k3s: docker save naon:dev | sudo k3s ctr images import -
                                         # minikube: minikube image load naon:dev
kubectl create namespace naon
kubectl -n naon create secret generic naon-admin --from-literal=token="$(openssl rand -hex 32)"
kubectl -n naon create secret generic naon-s3 \
  --from-literal=AWS_ACCESS_KEY_ID=naon --from-literal=AWS_SECRET_ACCESS_KEY="$(openssl rand -hex 32)"
kubectl -n naon create secret tls naon-tls --cert=tls.crt --key=tls.key
kubectl apply -k deploy/k8s
```

`kubectl apply -k deploy/k8s/base` deploys without S3 and ingress.

**S3.** For real S3, remove `components/seaweedfs` from `kustomization.yaml`, set
`endpoint`, `bucket_name`, `bucket_region` and `use_ssl` in
`components/s3/pageserver.toml`, and put the real keys in `naon-s3`. SeaweedFS is
meant for trying naon out; its NetworkPolicy lets only the pageserver reach it.

If the pageserver volume is lost, start the pageserver on a fresh volume and attach
each database's tenant again; it downloads the layers from S3 and replays the rest
of the WAL from the safekeepers:

```bash
for t in $(kubectl -n naon exec controlplane-0 -- grep -o 'tenant = "[0-9a-f]*"' /data/state.toml | cut -d'"' -f2); do
  kubectl -n naon exec pageserver-0 -- wget -qO- --post-data= http://localhost:9898/v1/tenant/$t
done
```

**TLS.** `naon-tls` holds a certificate for `*.naon.internal` and `naon.internal`, from
your internal CA or cert-manager. Point wildcard DNS for `*.naon.internal` at the
ingress controller, then use `https://shop.naon.internal` from apps and
`naon login https://naon.internal` from the CLI. Clients must trust the CA:
`NODE_EXTRA_CA_CERTS=ca.crt` for Node, `SSL_CERT_FILE` for the `naon` CLI. Most
controllers still route plain HTTP on port 80 too; turn on their HTTP-to-HTTPS
redirect so tokens never travel unencrypted.

**Apps inside the cluster.** Add a rewrite to the `.:53` block of the cluster's CoreDNS
config so `*.naon.internal` resolves inside the cluster:

```bash
kubectl -n kube-system get cm coredns -o yaml \
  | sed 's/^\( *\)ready$/&\n\1rewrite name regex (.+\\.)?naon\\.internal\\.$ controlplane.naon.svc.cluster.local. answer auto/' \
  | kubectl replace -f -
kubectl -n kube-system rollout restart deploy/coredns
```

Apps then use `http://shop.naon.internal:8080`, straight to the control plane. To keep
HTTPS inside the cluster too, rewrite to your ingress controller's Service instead
(for example `traefik.traefik.svc.cluster.local.`) and use `https://shop.naon.internal`.

Without an ingress, `kubectl -n naon port-forward svc/controlplane 8080` and
`http://shop.localhost:8080` work from your machine.

## Status

Works: create and drop databases, branch at any LSN, delete branches, time-travel reads
(`naon db shell shop -at 0/4220`), interactive transactions, quorum commits, writer
fencing, S3 upload, pageserver GC (`naon db gc shop`), admin and database tokens.

Missing: L0→L1 compaction, time-based retention, stopping idle computes, native TLS
(use an ingress).
Not for production.

## Layout

```
cmd/naon            CLI (thin HTTP client)
cmd/controlplane    control plane server: management API + Hrana
cmd/pageserver      pageserver
cmd/safekeeper      safekeeper
internal/compute    SQLite VFS that reads pages and writes WAL
internal/...        pageserver, safekeeper, controlplane, hrana packages
e2e/libsql          @libsql/client + Drizzle end-to-end tests
deploy/k8s          Kubernetes manifests (kustomize)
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
