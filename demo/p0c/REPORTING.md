# P0-C reporting and certification

The reporting layer consumes CORA evidence, validates typed canonical hashes and
bindings, and derives JSON, Markdown, text, PDF, certification, and evidence
index artifacts from one canonical report model.

Commands:

```bash
./demo/live/cora-live certify-run --run <RUN_ID> --visibility PUBLIC_REDACTED
./demo/live/cora-live generate-report --run <RUN_ID> --visibility PUBLIC_REDACTED
./demo/live/cora-live report-inspect --run <RUN_ID>
```

The candidate does not include a historical run directory. The default wrapper
therefore starts a fresh local-only readiness rehearsal. A real report command
requires an explicitly created run and its complete evidence chain.

`PUBLIC_REDACTED` removes credentials, usernames, endpoints, internal paths,
stdout/stderr, and other operational details while preserving only approved
scientific identities and hashes.

Certification is evidence-based. A successful scientific result alone cannot
produce `CERTIFIED`; the exact specification, readiness, authorization, artifact,
scheduler, submission, terminal status, and result bindings must also validate.
Missing output-file hashes are reported as `UNVERIFIED`, not inferred from
operator-provided expectations.
