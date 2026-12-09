# naon on Kubernetes

Plain kustomize. Run the commands below from the repo root.

The base runs 3 safekeepers, a pageserver and the control plane as StatefulSets, each
with a volume from the cluster's default StorageClass. `kustomization.yaml` adds three
components on top:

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
