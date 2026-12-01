# Security model

The public snapshot excludes credentials, kubeconfigs, SSH keys, populated
environment files, private container archives, raw cluster evidence, and
historical run directories. `.gitignore` is a second line of defense, not a
secret-management system.

Discovery should use the minimum read permissions required by the selected
source adapter. Target operations require explicit identity and capability
checks. Artifact values and credentials are not ordinary transferable data;
the provider boundary should receive opaque references and policy-controlled
configuration.

Before any real deployment, repeat secret scanning on the exact proposed Git
tree, review all configuration values, verify artifact provenance, and obtain
institutional publication approval. The local public candidate is not a
security authorization for a cluster.
