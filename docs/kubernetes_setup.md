# Kubernetes setup for a CORA learning run

This guide prepares a read-only Kubernetes source context. It does not create
or change a workload. The starter example in
`examples/starter_deterministic/` is the only workload deployment described
here, and it is separate from the historical P0-C scientific demonstration.

## 1. Workstation requirements

Use a Linux workstation with:

- Python 3.11 and a working virtual-environment module;
- `git`, `bash`, `sha256sum`, and standard core utilities;
- `kubectl` matching the cluster's supported API version;
- either `kind` plus a container runtime such as Docker or Podman, or access
  to an existing site-approved Kubernetes cluster;
- `openssl` or an equivalent TLS inspection tool; and
- SSH only when the cluster owner has approved a tunnel and host-key policy.

The Python Kubernetes client is included in the hash-pinned release lock. A
local learning cluster is useful for validating observation mechanics, but it
does not validate MN5, Slurm, Singularity, site storage, or a scientific
Cloud→HPC reproduction.

Check tools without printing credentials:

```bash
git --version
python3 --version
kubectl version --client=true
kind version                 # when using kind
docker version               # or: podman version
openssl version
```

## 2. Choose an existing cluster or kind

### Existing cluster

Obtain the kubeconfig through the site's approved channel. Do not copy a
cluster-admin kubeconfig into the repository. Prefer a dedicated user or
short-lived credential with read-only access to one namespace. Keep the file
outside Git and restrict its permissions:

```bash
export KUBECONFIG=/absolute/path/to/operator-owned/kubeconfig
chmod 600 "$KUBECONFIG"
kubectl config get-contexts
kubectl config current-context
kubectl cluster-info
```

Inspect only the selected context's non-secret identity fields. Do not print
the complete kubeconfig, tokens, client-key data, or Secret objects:

```bash
kubectl config view --minify \
  -o 'jsonpath={.context.cluster}{"\n"}{.context.namespace}{"\n"}'
kubectl auth whoami 2>/dev/null || true
```

The expected cluster, namespace, and authenticated user must be confirmed by a
human before a live CORA observation. A valid API response from the wrong
cluster is a hard stop.

### Isolated local kind cluster

Create a new, uniquely named learning cluster only on a workstation where the
operator is authorized to run a local container runtime:

```bash
kind create cluster --name cora-learning
kubectl config use-context kind-cora-learning
kubectl create namespace cora-starter
```

The kind cluster is intentionally isolated from institutional infrastructure.
Delete it only when the operator has confirmed that no unrelated work uses it:

```bash
kind delete cluster --name cora-learning
```

This guide does not create a kind cluster automatically. Record the kind
version, Kubernetes version, node image, and context in the local test notes.

## 3. Namespace and kubeconfig selection

Keep the context explicit in every command. For a learning run:

```bash
export CORA_K8S_CONTEXT="$(kubectl config current-context)"
export CORA_K8S_NAMESPACE=cora-starter
export CORA_K8S_EXPECTED_CLUSTER=kind-cora-learning
export CORA_K8S_EXPECTED_USER="<operator-approved-user>"
```

For an existing cluster, use the site's exact cluster name and namespace. Do
not use `default` unless the owner explicitly approves it. CORA's connection
manager reads `KUBECONFIG`, `CORA_K8S_CONTEXT`, `CORA_K8S_API_SERVER`,
`CORA_K8S_EXPECTED_CLUSTER`, `CORA_K8S_EXPECTED_USER`, and
`CORA_K8S_NAMESPACE`. The explicit command flags in the webinar runbook take
precedence for the one operation being reviewed.

Validate namespace access with bounded reads:

```bash
kubectl --context "$CORA_K8S_CONTEXT" get namespace "$CORA_K8S_NAMESPACE" -o name
kubectl --context "$CORA_K8S_CONTEXT" auth can-i get pods -n "$CORA_K8S_NAMESPACE"
kubectl --context "$CORA_K8S_CONTEXT" auth can-i get jobs -n "$CORA_K8S_NAMESPACE"
kubectl --context "$CORA_K8S_CONTEXT" auth can-i get statefulsets.apps -n "$CORA_K8S_NAMESPACE"
kubectl --context "$CORA_K8S_CONTEXT" auth can-i get nodes
```

The last check is optional: some sites deliberately deny node reads. CORA
must preserve that as an observed limitation, not claim node evidence.

## 4. TLS and authentication

Kubernetes authentication is supplied by the selected kubeconfig and its
exec-plugin, token, or client-certificate mechanism. TLS is established by the
client against the kubeconfig CA or the configured system trust. Do not use
`--insecure-skip-tls-verify`, unset certificate verification, paste a token in
the shell history, or replace a certificate error with an SSH tunnel.

Check the API endpoint without exposing credentials:

```bash
kubectl --context "$CORA_K8S_CONTEXT" cluster-info
kubectl --context "$CORA_K8S_CONTEXT" get --raw=/version
```

If the endpoint is private, ask the cluster owner for an approved tunnel
procedure. The connection manager accepts loopback binds only. The operator
must review the gateway, local port, remote API host, remote port, host-key
policy, expected cluster, and kubeconfig context before starting a tunnel.
The CORA connection commands can inspect or check a connection, but they do
not repair an unknown tunnel automatically.

## 5. Minimum read-only permissions

The exact RBAC policy is site-specific. At minimum, the source observer needs
`get` and, when listing an inventory, `list` on the selected namespace for the
controller types it is meant to inspect:

- `pods` and `pods/status`;
- `jobs`, `jobs/status`, and `cronjobs` when indexed or batch workloads are in
  scope;
- `deployments`, `deployments/status`, `statefulsets`, and
  `statefulsets/status` when those controllers are in scope;
- `services` and `configmaps` required by the workload contract; and
- `nodes` only if placement evidence is approved and available.

Do not grant `create`, `patch`, `update`, `delete`, `exec`, `portforward`, or
Secret reads for a read-only observation identity. A minimal example for one
namespace is:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: cora-read-only-observer
  namespace: cora-starter
rules:
  - apiGroups: [""]
    resources: ["pods", "pods/status", "services", "configmaps"]
    verbs: ["get", "list"]
  - apiGroups: ["batch"]
    resources: ["jobs", "jobs/status"]
    verbs: ["get", "list"]
  - apiGroups: ["apps"]
    resources: ["deployments", "deployments/status", "statefulsets", "statefulsets/status"]
    verbs: ["get", "list"]
```

The YAML is a policy example for an administrator; do not apply it to a real
cluster without review. If the identity lacks a required read, record the
`RBAC_LIMITED` result and stop the corresponding observation rather than
falling back to broad permissions.

## 6. Deploy the public-safe starter workload

The starter is a deterministic shell application with synthetic text input,
stdlib/coreutils-style processing, one Kubernetes Job, and a JSON result. It
does not use Transformers, PyTorch, model weights, private data, or a remote
HPC target. Follow [the starter workload guide](../examples/starter_deterministic/README.md), deploy
only into the selected learning namespace, and verify the result independently.

The direct Kubernetes deployment is a genuine Kubernetes test only when the
operator actually applies the manifests and records the result. It is not a
CORA end-to-end Cloud→HPC validation. CORA's read-only observer can inspect the
Job; the public core does not automatically infer application semantics from
this workload or submit it to Slurm.

## 7. CORA read-only observation

After the workload exists, create a fresh run identity and use the exact
controller kind/name:

```bash
./demo/live/cora-live start \
  --run-id "starter-$(date -u +%Y%m%dT%H%M%SZ)" \
  --workload STARTER-DETERMINISTIC \
  --namespace "$CORA_K8S_NAMESPACE" \
  --kind Job \
  --name cora-starter-deterministic \
  --no-activate
```

Then run the bounded observer using the printed run ID:

```bash
KUBECONFIG="$KUBECONFIG" ./demo/live/cora-live observe --run <RUN_ID>
```

Expected evidence includes the Job identity, Pod ownership, completion state,
image reference, command, resources and ConfigMap references. A successful
observation proves only that CORA read the selected Kubernetes object. It does
not prove P0-C collective semantics, target feasibility, artifact conversion,
or scientific Cloud→HPC equivalence.

## 8. Inspect and clean up

Use only bounded reads while diagnosing:

```bash
kubectl --context "$CORA_K8S_CONTEXT" get job,pod -n "$CORA_K8S_NAMESPACE" \
  -l app=cora-starter-deterministic
kubectl --context "$CORA_K8S_CONTEXT" describe job cora-starter-deterministic \
  -n "$CORA_K8S_NAMESPACE"
kubectl --context "$CORA_K8S_CONTEXT" logs -n "$CORA_K8S_NAMESPACE" \
  job/cora-starter-deterministic
```

Deleting the starter Job and its namespace is a Kubernetes mutation. Perform it
manually only in the isolated learning cluster after preserving the result:

```bash
kubectl --context "$CORA_K8S_CONTEXT" delete namespace "$CORA_K8S_NAMESPACE"
```

Do not use this cleanup command against an institutional namespace without an
explicit owner-approved change window.

## Troubleshooting

- `context not found`: inspect `kubectl config get-contexts`; do not guess a
  context name.
- TLS or certificate failure: verify the kubeconfig CA and endpoint with the
  cluster owner; do not disable verification.
- `Forbidden`: inspect the exact `auth can-i` result and request the narrow
  missing read permission.
- no Pods: check Job status and events, then stop if the image is unavailable;
  do not replace the workload automatically.
- `CORA` source mismatch: create a new run with the exact namespace, kind,
  name, and UID; do not edit captured evidence.
- stale tunnel or wrong cluster: stop and re-establish an approved connection
  manually before retrying a read-only check.
