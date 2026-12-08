# P0-C webinar command runbook

This is the public release version of the recovered human terminal walkthrough. It is a procedure for an approved operator, not an unattended deployment script. It preserves the original order and the actual public controller commands while replacing private values with placeholders.

## Provenance and command count

The authoritative historical record is `reports/p0c_webinar_recovery/LIVE_TERMINAL_RUNBOOK.md` in the read-only `cora-p0c-webinar-20261112` repository. The public indexed manifest is `WEBINAR_COMMANDS.json`; the parser-facing commands are the same commands recorded there. It contains 46 CORA CLI invocations, including three conditional output-recovery commands. Shell activation and the preliminary `kubectl` diagnostics are not counted as CORA CLI invocations.

Verify the count locally:

```bash
./demo/p0c/runbook/run_webinar.sh list | head -n 4
./demo/p0c/runbook/run_webinar.sh inspect 01
```

## Non-negotiable safety rules

- Use a new run ID and new attempt IDs. Do not reuse historical run IDs, approval records, staging paths, job IDs, or output directories.
- Keep `--run "$RUN_ID"` explicit and use `--no-activate` for `start`.
- Run the read-only Kubernetes diagnostics first. Confirm namespace, cluster, controller UID, two ready Pods, service, ConfigMap, and owner references.
- Do not deploy a replacement for the historical scientific workload from this runbook. The public starter workload is a separate learning example.
- Do not use Kubernetes mutation, `kubectl exec`, or `kubectl port-forward`.
- Do not create or repair SSH tunnels automatically. A tunnel, if approved, is established and validated by the human operator under local policy.
- Do not print kubeconfig contents, tokens, Secrets, private dataset rows, or raw sensitive environment variables.
- Do not use a direct `sbatch` command. CORA's generated specification, readiness gates, authorization record, and `execution-submit` must remain the lineage.
- Treat every `WRONG_CLUSTER`, TLS/authentication/RBAC failure, identity mismatch, hash mismatch, stale evidence, unresolved scientific predicate, or ambiguous remote result as a hard stop.

## 0. Local setup

Use the public checkout and a Python 3.11 environment prepared according to [Installation](../../../docs/installation.md). The historical source path below is shown only as provenance; a live operator should use the current public checkout.

```bash
cd /path/to/cora-publication-candidate-20261124/github-release-core-v0.1.0
source .venv/bin/activate
./demo/live/cora-live --help

export KUBECONFIG_PATH="${KUBECONFIG:-$HOME/.kube/config}"
export K8S_NAMESPACE="<NAMESPACE_CONFIRMED_BY_READ_ONLY_DIAGNOSTICS>"
export RUN_ID="<NEW_UNIQUE_RUN_ID>"
```

This phase is local only. Stop if the parser or supported environment is unavailable.

## 1. Read-only Kubernetes diagnostics

These commands are supporting diagnostics from the recovered record; they are not included in the 46-command CORA count.

```bash
export K8S_CONTEXT="$(kubectl --kubeconfig "$KUBECONFIG_PATH" config current-context)"
export K8S_CLUSTER="$(kubectl --kubeconfig "$KUBECONFIG_PATH" config view --minify -o jsonpath='{.context.cluster}')"
printf 'K8S_CONTEXT=%s\nK8S_CLUSTER=%s\n' "$K8S_CONTEXT" "$K8S_CLUSTER"

kubectl --kubeconfig "$KUBECONFIG_PATH" get namespace "$K8S_NAMESPACE" -o jsonpath='{.metadata.name}{"\n"}'
kubectl --kubeconfig "$KUBECONFIG_PATH" get statefulset p0c-distributed-llm -n "$K8S_NAMESPACE" -o custom-columns='NAME:.metadata.name,UID:.metadata.uid,GENERATION:.metadata.generation,DESIRED:.spec.replicas,OBSERVED:.status.replicas,READY:.status.readyReplicas'
kubectl --kubeconfig "$KUBECONFIG_PATH" get pods -n "$K8S_NAMESPACE" -l app=cora-p0c-distributed-llm -o custom-columns='NAME:.metadata.name,UID:.metadata.uid,OWNER:.metadata.ownerReferences[0].name,PHASE:.status.phase,READY:.status.containerStatuses[0].ready,NODE:.spec.nodeName'
kubectl --kubeconfig "$KUBECONFIG_PATH" get service p0c-distributed-llm -n "$K8S_NAMESPACE" -o custom-columns='NAME:.metadata.name,UID:.metadata.uid,PORTS:.spec.ports[*].port,NOT_READY:.spec.publishNotReadyAddresses'
kubectl --kubeconfig "$KUBECONFIG_PATH" get configmap p0c-dataset-contract -n "$K8S_NAMESPACE" -o custom-columns='NAME:.metadata.name,UID:.metadata.uid'
```

Require the approved cluster, namespace, two ready Pods, expected owner references, worker placement, Service, and dataset contract. Use CORA observation for detailed rank/world-size/Gloo evidence. Stop if the workload is absent, fewer than two Pods are ready, the cluster identity is not approved, or the identity differs. Do not deploy a replacement.

## 2. Stages 1–9: observe, analyze, plan, and select

The exact command text and metadata are in `COMMAND_REFERENCE.md` and the JSON manifest. The compact sequence is:

```bash
./demo/live/cora-live start --run-id "$RUN_ID" --workload P0-C --namespace "$K8S_NAMESPACE" --kind StatefulSet --name p0c-distributed-llm --no-activate
./demo/live/cora-live connect check --live --kubeconfig "$KUBECONFIG_PATH" --namespace "$K8S_NAMESPACE" --expected-cluster "$K8S_CLUSTER" --run "$RUN_ID"
KUBECONFIG="$KUBECONFIG_PATH" ./demo/live/cora-live observe --run "$RUN_ID"
KUBECONFIG="$KUBECONFIG_PATH" ./demo/live/cora-live analyze --run "$RUN_ID"
./demo/live/cora-live doctor --run "$RUN_ID" --live
./demo/live/cora-live plan --run "$RUN_ID"
./demo/live/cora-live select --run "$RUN_ID" --candidate-id "$CANDIDATE_ID" --selected-by "$OPERATOR_ID" --reason 'Reviewed fresh P0-C coordinated two-rank mapping; selection does not authorize execution.'
./demo/live/cora-live blueprint --run "$RUN_ID" --execution-mode EXECUTION
```

Set `CANDIDATE_ID` only from the fresh `plan` output. The expected P0-C mapping is a coordinated two-rank candidate: one node, two scheduler tasks, four CPUs per task, Gloo, dependent/collective semantics, and no independent partitioning. The selection is a local record and is not execution approval.

## 3. Stages 10–15: prepare the target artifact

```bash
./demo/live/cora-live approval-request --run "$RUN_ID"
./demo/live/cora-live authorize-preparation --run "$RUN_ID" --decision APPROVED --authorized-by "$OPERATOR_ID" --reason 'Reviewed the fresh P0-C plan and authorized only OCI-to-SIF preparation.'
./demo/live/cora-live prepare-preflight --run "$RUN_ID" --conversion-binary "$LOCAL_SINGULARITY_CONVERSION_BINARY"
./demo/live/cora-live prepare-convert --run "$RUN_ID" --conversion-binary "$LOCAL_SINGULARITY_CONVERSION_BINARY" --attempt-id "${RUN_ID}-conversion-001"
./demo/live/cora-live prepare-verify --run "$RUN_ID" --attempt-id "${RUN_ID}-conversion-001"
./demo/live/cora-live prepare-inspect --run "$RUN_ID"
```

Preparation is local and governed. Require the exact external bundle or historical evidence, archive hash, source/model/dataset contracts, conversion tool, and SIF verification. Stop on any archive, manifest, dependency, conversion, or SIF mismatch.

## 4. Stages 16–21: stage the verified artifact

Obtain all target values from fresh approved discovery. Do not copy values from the webinar:

```bash
export TARGET_IDENTITY="<TARGET_IDENTITY_FROM_FRESH_MN5_DISCOVERY>"
export MN5_CONTROL_HOST="<CONTROL_ENDPOINT_FROM_FRESH_MN5_PROFILE>"
export MN5_CONTROL_USER="<AUTHENTICATED_USER_FROM_FRESH_DISCOVERY>"
export MN5_TRANSFER_HOST="<TRANSFER_ENDPOINT_FROM_FRESH_MN5_PROFILE>"
export MN5_TRANSFER_USER="<TRANSFER_USER_FROM_FRESH_PROFILE>"
export TARGET_ROOT="<FRESH_APPROVED_TARGET_ROOT>"
export TARGET_SIF="${TARGET_ROOT}/${RUN_ID}/artifacts/cora-p0c-distributed-llm-0.1.0.sif"

./demo/live/cora-live stage-preflight --run "$RUN_ID" --conversion-attempt-id "${RUN_ID}-conversion-001" --destination "$TARGET_SIF" --approved-target-root "$TARGET_ROOT" --ssh-host "$MN5_CONTROL_HOST" --ssh-user "$MN5_CONTROL_USER" --transfer-host "$MN5_TRANSFER_HOST" --transfer-user "$MN5_TRANSFER_USER" --target-platform mn5 --target-identity "$TARGET_IDENTITY"
./demo/live/cora-live stage-request --run "$RUN_ID" --conversion-attempt-id "${RUN_ID}-conversion-001" --request-id "${RUN_ID}-staging-request-001" --ssh-host "$MN5_CONTROL_HOST" --ssh-user "$MN5_CONTROL_USER" --transfer-host "$MN5_TRANSFER_HOST" --transfer-user "$MN5_TRANSFER_USER" --destination "$TARGET_SIF" --approved-target-root "$TARGET_ROOT" --created-by "$OPERATOR_ID"
./demo/live/cora-live stage-authorize --run "$RUN_ID" --conversion-attempt-id "${RUN_ID}-conversion-001" --decision APPROVED --authorized-by "$OPERATOR_ID" --reason 'Reviewed the fresh SIF hash and approved only transfer to the isolated target path.'
./demo/live/cora-live stage-transfer --run "$RUN_ID" --attempt-id "${RUN_ID}-staging-001"
./demo/live/cora-live stage-verify --run "$RUN_ID" --attempt-id "${RUN_ID}-staging-001"
./demo/live/cora-live stage-inspect --run "$RUN_ID"
```

`stage-preflight` is remote read-only. `stage-transfer` is the first remote-mutating operation. Require the fresh target hash to equal the verified conversion output and stop on a changed identity, path, owner, mode, or runtime.

## 5. Stages 22–27: readiness, final plan, and scheduler test-only

```bash
./demo/live/cora-live post-staging-readiness --run "$RUN_ID" --conversion-attempt-id "${RUN_ID}-conversion-001" --staging-attempt-id "${RUN_ID}-staging-001" --walltime 02:00:00
./demo/live/cora-live execution-plan --run "$RUN_ID" --conversion-attempt-id "${RUN_ID}-conversion-001" --staging-attempt-id "${RUN_ID}-staging-001" --walltime 02:00:00
./demo/live/cora-live execution-plan-inspect --run "$RUN_ID"
./demo/live/cora-live slurm-script-inspect --run "$RUN_ID"
./demo/live/cora-live final-execution-plan --run "$RUN_ID" --conversion-attempt-id "${RUN_ID}-conversion-001" --staging-attempt-id "${RUN_ID}-staging-001" --revision "$FRESH_REVISION_NUMBER" --walltime 02:00:00 --walltime-reviewed-by "$OPERATOR_ID" --walltime-source "$CURRENT_TARGET_REVIEW_SOURCE" --walltime-reason 'Reviewed current target constraints for the fresh two-rank run.' --hold-policy DEMO_NO_HOLD --hold-selected-by "$OPERATOR_ID" --hold-reason 'Approved zero-hold policy for this fresh run.'
./demo/live/cora-live scheduler-validate --run "$RUN_ID" --validation-id "${RUN_ID}-scheduler-validation-001" --live
```

The final plan records a human-reviewed walltime and hold policy. `scheduler-validate --live` is test-only and must invoke the provider's `sbatch --test-only` path. It is not a submission and does not permit the operator to skip later approval.

## 6. Stages 28–37: prepare output and re-evaluate readiness

```bash
./demo/live/cora-live output-request --run "$RUN_ID" --request-id "${RUN_ID}-output-request-001" --approved-project-root "$TARGET_ROOT" --requested-by "$OPERATOR_ID" --reason 'Prepare an isolated writable output directory; this does not authorize submission.'
./demo/live/cora-live output-authorize --run "$RUN_ID" --decision APPROVED --authorized-by "$OPERATOR_ID" --reason 'Authorized only fresh output-directory preparation.'
./demo/live/cora-live output-preflight --run "$RUN_ID" --live
./demo/live/cora-live output-prepare --run "$RUN_ID" --attempt-id "${RUN_ID}-output-001"
```

Only if output preparation fails its contract, create and authorize the conditional recovery:

```bash
./demo/live/cora-live output-recovery-request --run "$RUN_ID" --request-id "${RUN_ID}-output-recovery-request-001" --failed-attempt-id "${RUN_ID}-output-001" --expected-owner "$MN5_CONTROL_USER" --requested-by "$OPERATOR_ID" --reason 'Recover only the failed empty output directory after ownership verification.'
./demo/live/cora-live output-recovery-authorize --run "$RUN_ID" --decision APPROVED --authorized-by "$OPERATOR_ID" --reason 'Authorize only bounded output-mode recovery.'
./demo/live/cora-live output-recover --run "$RUN_ID" --attempt-id "${RUN_ID}-output-recovery-001"
```

Then run final readiness. Omit `--recovery-attempt-id` when no recovery was needed:

```bash
./demo/live/cora-live final-readiness --run "$RUN_ID" --output-attempt-id "${RUN_ID}-output-001" --recovery-attempt-id "${RUN_ID}-output-recovery-001"
./demo/live/cora-live final-readiness-inspect --run "$RUN_ID"
./demo/live/cora-live final-approval-inspect --run "$RUN_ID"
```

Require readiness with only explicitly allocation-time guards remaining. A failed output contract is not permission to delete or repair an arbitrary directory.

## 7. Stages 38–46: human authorization, submission, verification

```bash
./demo/live/cora-live execution-approval-request --run "$RUN_ID" --request-id "${RUN_ID}-execution-request-001" --requested-by "$OPERATOR_ID" --reason 'Request authorization for the reviewed fresh specification, verified SIF, output directory, and zero-hold policy.'
./demo/live/cora-live execution-authorize --run "$RUN_ID" --authorization-id "${RUN_ID}-execution-authorization-001" --decision APPROVED --authorized-by "$AUTHORIZER_ID" --reason 'I explicitly authorize this fresh CORA P0-C execution with unchanged scientific contract, verified artifacts, reviewed allocation, and mandatory runtime guards.'
./demo/live/cora-live execution-submit --run "$RUN_ID" --attempt-id "${RUN_ID}-execution-001"
export JOB_ID="<JOB_ID_FROM_THIS_SUBMISSION>"
./demo/live/cora-live execution-inspect --run "$RUN_ID"
./demo/live/cora-live execution-status --run "$RUN_ID" --live --job-id "$JOB_ID"
./demo/live/cora-live execution-results --run "$RUN_ID" --live --result-id "${RUN_ID}-results-001"
./demo/live/cora-live execution-artifact-verify --run "$RUN_ID" --live --verification-id "${RUN_ID}-artifact-verification-001"
./demo/live/cora-live certify-run --run "$RUN_ID" --visibility PRIVATE_INTERNAL
./demo/live/cora-live report-inspect --run "$RUN_ID"
```

`execution-submit` is the single governed remote-mutating submission. Capture only the new job ID returned by that call. Repeat the read-only status call until a terminal state; do not cancel or resubmit an uncertain job without review. Certification is blocked unless the scheduler result, scientific result, output artifacts, integrity checks, and lineage are all fresh and hash-bound.

## Evidence and result boundary

The expected historical P0-C scientific result is two ranks completing 12/12 steps with world size 2, Gloo, gradient and parameter synchronization, and pinned identities. This runbook documents how to verify that result; it does not claim that the public repository has reproduced it. The release handover records whether a live target was available and whether any genuine local Kubernetes test was performed.

For an external P0-C bundle, follow [the bundle contract](../../../docs/p0c_external_bundle.md). A compatible container image or OCI archive without source contracts, semantic revision, model manifest, dataset contract, OCI inspection evidence, artifact binding, and independent hashes is not sufficient for readiness.
