# CORA configuration reference

This document describes the configuration surface used by the public CORA core release. It is intentionally separate from the historical P0-C scientific bundle: a Kubernetes operator may use the observation and planning interfaces without having access to an institutional HPC target, while a live MN5 run requires both an approved target profile and a separately approved workload bundle.

## Configuration workflow

1. Copy the example file to the ignored local configuration path:

   ```bash
   cp .cora-operator.env.example .cora-operator.env
   chmod 600 .cora-operator.env
   ```

2. Fill in only values obtained from the cluster administrator, HPC administrator, or the approved workload custodian. Do not copy tokens, private keys, passwords, private hostnames, or institutional paths into tracked files.
3. Load it in the shell that runs CORA:

   ```bash
   set -a
   . ./.cora-operator.env
   set +a
   ```

4. Confirm that Git ignores the file and inspect only variable names, not values:

   ```bash
   git check-ignore -v .cora-operator.env
   env | sed -E 's/=.*$/=<redacted>/' | grep -E '^(CORA_|KUBECONFIG)'
   ```

5. Validate Kubernetes access with the read-only commands in [Kubernetes setup](kubernetes_setup.md), then run `./demo/live/cora-live connect check ...` with a new run ID. A successful configuration check does not authorize staging or execution.

The example file is the authoritative list of supported environment variables. CLI flags take precedence when a command explicitly accepts the same value. Run-local evidence and the active-run pointer are stored below the repository's `runs/` directory; do not copy those artifacts between runs.

## Variable reference

### Kubernetes access and identity

| Variable | Required | Where the value comes from | Public-safe example | Validation and common errors |
|---|---:|---|---|---|
| `KUBECONFIG` | Optional | The cluster administrator or the local kubeconfig location. Defaults to the client default when unset. | `/home/researcher/.kube/config` | `kubectl --kubeconfig "$KUBECONFIG" config current-context`. Do not publish the file; it may contain credentials. |
| `CORA_K8S_CONTEXT` | Optional | The exact context selected after reviewing the kubeconfig. | `minerva-learning` | `kubectl config get-contexts`. A context name that exists but points to the wrong cluster is still a failure. |
| `CORA_K8S_API_SERVER` | Optional | The API endpoint shown by the approved context or cluster administrator. | `https://kubernetes.example.invalid:6443` | Compare the endpoint without exposing bearer tokens. A stale endpoint, proxy URL, or certificate-authority mismatch causes TLS failures. |
| `CORA_K8S_EXPECTED_CLUSTER` | Recommended for live checks | The cluster identity confirmed by read-only `kubectl config view --minify`. | `minerva-learning` | Pass the same value to `connect check --expected-cluster`. `WRONG_CLUSTER` is a hard stop. |
| `CORA_K8S_EXPECTED_USER` | Recommended for live checks | The user or exec-auth identity approved for observation. | `cora-observer` | Confirm the context's user name, not a token. `AUTH_FAILED` and `RBAC_LIMITED` must not be bypassed. |
| `CORA_K8S_NAMESPACE` | Required for a workload run | The workload owner or cluster administrator supplies the isolated namespace. | `cora-learning` | `kubectl get namespace "$CORA_K8S_NAMESPACE"`. Do not silently fall back to `default`. |
| `CORA_K8S_SSH_GATEWAY` | Optional | An approved bastion hostname when the API is reachable only through a documented tunnel. | `bastion.example.invalid` | CORA records tunnel metadata but does not create or repair tunnels. Never place a private key or command in this variable. |
| `CORA_K8S_LOCAL_BIND_HOST` | Optional | The local bind address approved for a manually established tunnel. | `127.0.0.1` | Bind to loopback unless the administrator requires otherwise. A public bind is unsafe. |
| `CORA_K8S_LOCAL_BIND_PORT` | Optional | A free local port selected by the operator. | `16443` | Check with `ss -ltn`. Port collisions and stale tunnels produce `STALE_TUNNEL`. |
| `CORA_K8S_REMOTE_API_HOST` | Optional | The API host as seen from the approved SSH gateway. | `kubernetes.internal` | Obtain from the platform administrator; do not infer it from a private DNS name. |
| `CORA_K8S_REMOTE_API_PORT` | Optional | The remote API port, normally 6443. | `6443` | Confirm the endpoint and certificate SANs with the administrator. CORA does not treat an SSH connection as proof of API identity. |

The minimum observation identity should be able to read the selected namespace, workload object, Pods, Services, ConfigMaps, Nodes, and the relevant controller metadata. It should not be able to create, patch, delete, exec into, or port-forward workloads. A sample read-only Role and ClusterRoleBinding are in [Kubernetes setup](kubernetes_setup.md); the administrator must adapt them to local policy.

TLS and authentication are separate predicates. A working TCP connection is not enough: the certificate must validate, the authenticated identity must be the expected one, and the identity must have the approved read-only permissions. Never set `insecure-skip-tls-verify` to make CORA proceed.

### Approved external P0-C bundle

| Variable | Required | Where the value comes from | Public-safe example | Validation and common errors |
|---|---:|---|---|---|
| `CORA_P0C_BUNDLE_ROOT` | Required only for external P0-C reproduction | An absolute path to a separately approved, immutable bundle prepared by the workload custodian. | `/srv/cora-approved/p0c-bundle-v1` | `./demo/live/cora-live plan --run "$RUN_ID"` validates the manifest and hashes. Relative paths, symlinked roots, missing files, hash mismatches, and incomplete evidence are rejected. |
| `CORA_P0C_OCI_ARTIFACT` | Optional | An absolute path to the OCI archive declared by the external bundle, or an approved path understood by the local preparation workflow. | `/srv/cora-approved/p0c-bundle-v1/artifacts/p0c.oci.tar` | The archive SHA-256 must equal the bundle's artifact declaration and OCI inspection evidence. A compatible container alone is insufficient. |

The bundle interface is documented in [External P0-C bundle](p0c_external_bundle.md). It supplies source contracts, semantic evidence, model metadata, OCI inspection evidence, artifact binding and the actual archive. It does not supply approval decisions or execution results, and it cannot bypass readiness predicates.

### MN5/Slurm target profile

These names describe the demonstrated MN5 provider. They are not a universal Slurm standard and must be mapped by a local administrator for another target.

| Variable | Required | Where the value comes from | Public-safe example | Validation and common errors |
|---|---:|---|---|---|
| `CORA_MN5_HOST` | Required for live provider discovery | Approved MN5 control/login endpoint. | `mn5-login.example.invalid` | `doctor --live` performs bounded discovery. Do not test by connecting from an unapproved workstation. |
| `CORA_MN5_USER` | Required for live provider discovery | The operator identity provisioned for the target. | `cora_operator` | Use an identity with only the required account and filesystem access. Do not publish a real username if it is institution-sensitive. |
| `CORA_MN5_TRANSFER_HOST` | Required for staging | Approved endpoint for artifact transfer. | `mn5-transfer.example.invalid` | Confirm that it is the same approved target family and that the destination root is writable only after authorization. |
| `CORA_MN5_TRANSFER_USER` | Required for staging | Account used by the approved transfer path. | `cora_transfer` | Empty or mismatched identities cause staging-preflight failures. |
| `CORA_MN5_STAGING_ROOT` | Required for staging | A fresh per-run root supplied by the target administrator. | `/scratch/cora/runs` | CORA appends the run identity; do not use a shared production directory or a path containing historical run IDs. |
| `CORA_MN5_ACCOUNT` | Required for Slurm planning | Account/project allocation granted to the operator. | `project123` | `sacctmgr` policy and target discovery must confirm visibility. Do not guess an account from a paper or webinar transcript. |
| `CORA_MN5_PARTITION` | Required for Slurm planning | Partition/queue approved for the workload. | `compute` | A visible partition may still reject the requested resources. Validate with the target's scheduler policy. |
| `CORA_MN5_QOS` | Optional | QoS approved for this workload and account. | `normal` | Leave empty when the target does not use QoS. An unknown QoS blocks planning. |
| `CORA_MN5_WALLTIME` | Required for a reviewed plan | Current target review or administrator-approved walltime. | `02:00:00` | Walltime must be reviewed and recorded by a human. It is not a license to submit. |
| `CORA_MN5_SINGULARITY_MODULE` | Required when a module is needed | The exact environment module visible on the target. | `Apptainer/1.3.2` | The demonstrated contract names SingularityCE 4.1.5; verify the actual provider/runtime contract rather than translating names casually. |
| `CORA_MN5_SINGULARITY_BIN` | Optional | Absolute runtime executable when no module is used. | `/usr/bin/singularity` | `command -v` and a version check must match the readiness contract. Never substitute Docker for the target runtime without a provider change. |
| `CORA_MN5_TIMEZONE` | Optional | Target timezone used for human-readable evidence. | `Europe/Madrid` | A timezone mismatch affects display only; it must not change timestamps or run identity hashes. |

The public implementation currently preserves the demonstrated P0-C target predicates, including the target identity and runtime requirements. Generic Slurm concepts such as account, partition, QoS, `sbatch --test-only`, and job status should not be presented as evidence that the specific MN5 provider is available.

### Local run and artifact paths

The CLI also accepts run-specific flags rather than environment variables for identifiers, candidates, attempts, approvals, and destinations. Prefer explicit flags from the recovered runbook. Do not set an environment variable that silently changes a previously recorded run.

The following paths are intentionally repository-relative or run-relative and should not be replaced by private paths in public commits:

- `runs/<fresh-run-id>/` — append-only local evidence for the run.
- `runs/active_run.json` — the optional local pointer used by the console.
- `evidence/` — public fixtures and historical evidence, not a credential store.
- `CORA_P0C_BUNDLE_ROOT` — an external approved bundle, kept outside the public repository.

## Validation checklist

Run these checks before any mutating command:

```bash
./demo/live/cora-live --help
./demo/live/cora-live start --help
./demo/live/cora-live connect check --help
./demo/live/cora-live plan --help
kubectl --kubeconfig "$KUBECONFIG" config current-context
kubectl --kubeconfig "$KUBECONFIG" auth can-i get pods -n "$CORA_K8S_NAMESPACE"
kubectl --kubeconfig "$KUBECONFIG" auth can-i create pods -n "$CORA_K8S_NAMESPACE"  # expected: no
```

The last command is a policy check, not a request to change access. A `yes` result is a review finding for a read-only operator identity, not a reason to continue.

For a live target, run `doctor --live`, `plan`, and the scheduler `--test-only` validation in the exact order documented by the [webinar runbook](../demo/p0c/runbook/WEBINAR_RUNBOOK.md). Each approval remains a human action. The safe dry-run is a local rehearsal that prints commands and does not contact Kubernetes, SSH, Slurm, or an artifact registry.

## Common configuration failures

- `KUBECONFIG` points to a file that is readable but contains the wrong context: select and record the approved context explicitly.
- The API endpoint is reachable but the certificate does not contain the endpoint name: correct the administrator-issued kubeconfig; do not disable TLS verification.
- The namespace exists but the identity cannot read the controller or Pods: request the minimum read-only RBAC grant and rerun the bounded check.
- A tunnel is running from a previous session: stop it manually after confirming ownership, then establish a fresh approved tunnel; CORA never repairs it automatically.
- `CORA_MN5_HOST` is a documentation hostname or a transfer endpoint: obtain separate control and transfer values from the administrator.
- An account, partition, or QoS is copied from the historical webinar: query the current target and record the observed value.
- `CORA_P0C_BUNDLE_ROOT` contains a symlink, missing contract, or altered archive: rebuild the approved bundle and update its manifest; never edit a hash to match an altered file.
- The runtime binary exists but its version is outside the provider contract: stop and resolve the target environment rather than weakening readiness.
