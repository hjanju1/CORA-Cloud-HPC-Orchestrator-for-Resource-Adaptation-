# CORA documentation

CORA is a typed, evidence-backed orchestration framework for adapting
Kubernetes-observed workloads to target-native HPC execution. The public
candidate is intentionally conservative: local demonstrations and tests are
reproducible, while infrastructure-connected execution requires site-specific
configuration and explicit human authorization.

## Start here

- [Installation](installation.md)
- [Kubernetes setup](kubernetes_setup.md)
- [Deterministic starter workload](../examples/starter_deterministic/README.md)
- [Quick start](quickstart.md)
- [Architecture](architecture.md)
- [Six-plane architecture graphic](assets/graphics/cora-six-plane-architecture.svg), [P0-C workflow](assets/graphics/cora-p0c-end-to-end-workflow.svg), and [adaptation model](assets/graphics/cora-semantic-resource-artifact-adaptation.svg)
- [Configuration](configuration.md)
- [Recovered exact P0-C webinar runbook](../demo/p0c/runbook/README.md)
- [Workload discovery and adapters](workload_discovery.md)
- [Governance](governance.md)
- [Artifact adaptation](artifact_adaptation.md)
- [Slurm execution](slurm_execution.md)
- [Result verification](result_verification.md)
- [Reproducibility boundary](reproducibility.md)
- [Limitations](limitations.md)
- [Technical Reference Manual](manuals/CORA_Technical_Reference_Manual.md) ([PDF](manuals/CORA_Technical_Reference_Manual.pdf))
- [User and Operator Guide](manuals/CORA_User_and_Operator_Guide.md) ([PDF](manuals/CORA_User_and_Operator_Guide.pdf))
- [Cloud–HPC Workload Adaptation Best Practices](manuals/Cloud_HPC_Workload_Adaptation_Best_Practices.md) ([PDF](manuals/Cloud_HPC_Workload_Adaptation_Best_Practices.pdf))
- [Best-practices editable Word version](manuals/Cloud_HPC_Workload_Adaptation_Best_Practices.docx)
- [Evidence index](evidence/index.md)
- [Webinar material](webinar/index.md)
- [Proposed GitHub Release media assets](webinar/RELEASE_ASSETS.md)
- [Deferred executable examples](publication/DEFERRED_EXECUTABLE_EXAMPLES.md)

## Evidence reading order

1. Read the [P0 support matrix](publication/P0_SUPPORT_MATRIX.md).
2. Run the local P0-C rehearsal from the repository root.
3. Inspect the [redacted comparison page](evidence/p0c/comparison/index.html).
4. Review the architecture and governance guides.
5. Treat any target-connected result as a separate, site-specific validation.

The candidate does not claim transparent Pod migration, process-state transfer,
checkpoint continuation, or bundled remote reproducibility.
