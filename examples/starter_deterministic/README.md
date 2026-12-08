# CORA deterministic starter workload

This is a small public-safe Kubernetes learning workload. It reads three
synthetic records from a ConfigMap, computes a SHA-256 digest, and writes one
JSON result. It has no model, accelerator, private data, third-party Python
package, SSH, Slurm, or HPC dependency.

It is intentionally separate from the historical P0-C distributed training
demonstration. A successful Job and a successful CORA read-only observation do
not establish P0-C collective semantics or a Cloud→HPC execution result.

## Deploy in an isolated learning namespace

Use a context that has been explicitly approved for this exercise. Replace the
image tag with a site-approved immutable digest before relying on the result:

```bash
export KUBE_CONTEXT=kind-cora-learning
export KUBE_NAMESPACE=cora-starter
kubectl --context "$KUBE_CONTEXT" create namespace "$KUBE_NAMESPACE"
kubectl --context "$KUBE_CONTEXT" apply -f kubernetes/namespace-label.yaml
kubectl --context "$KUBE_CONTEXT" apply -f kubernetes/input-configmap.yaml
kubectl --context "$KUBE_CONTEXT" apply -f kubernetes/app-configmap.yaml
kubectl --context "$KUBE_CONTEXT" apply -f kubernetes/job.yaml
kubectl --context "$KUBE_CONTEXT" wait --for=condition=complete \
  --timeout=120s job/cora-starter-deterministic -n "$KUBE_NAMESPACE"
```

The namespace manifest is optional when the namespace was created by the
operator; all other manifests are namespace-scoped. The checked-in Job uses a
small BusyBox image by tag for local learning. For a reproducible institutional
run, pin `image` to an approved digest and record the resolved image identity.

## Inspect and verify

```bash
kubectl --context "$KUBE_CONTEXT" get job,pod -n "$KUBE_NAMESPACE" \
  -l app=cora-starter-deterministic -o wide
kubectl --context "$KUBE_CONTEXT" logs -n "$KUBE_NAMESPACE" \
  job/cora-starter-deterministic
POD="$(kubectl --context "$KUBE_CONTEXT" get pod -n "$KUBE_NAMESPACE" \
  -l app=cora-starter-deterministic -o jsonpath='{.items[0].metadata.name}')"
kubectl --context "$KUBE_CONTEXT" cp \
  "$KUBE_NAMESPACE/$POD:/output/result.json" ./result.json
python3 verify.py ./result.json input/items.txt
```

The verifier recomputes the digest from the checked-in synthetic input and
checks the result schema, record count, and digest. It does not trust a Job
success condition as scientific verification.

## CORA observation boundary

After the Job has been deployed, use the read-only CORA observer with a new run
ID, as described in [the Kubernetes setup guide](../../docs/kubernetes_setup.md):

```bash
./demo/live/cora-live start \
  --run-id starter-local-001 \
  --workload STARTER-DETERMINISTIC \
  --namespace "$KUBE_NAMESPACE" \
  --kind Job \
  --name cora-starter-deterministic \
  --no-activate
./demo/live/cora-live observe --run starter-local-001
```

The observer is read-only. The public core does not claim that this starter is
an implemented P0-A semantic bundle, so `analyze` may remain blocked until an
operator supplies a separately reviewed application semantic evidence bundle.
That is expected and is not a failure of the deterministic result.
