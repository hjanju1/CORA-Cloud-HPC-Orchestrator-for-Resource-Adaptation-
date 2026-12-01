# Troubleshooting

## Python is not found

Use Python 3.11 or set `CORA_PYTHON` to the interpreter for the local
environment. The wrapper does not create an environment automatically.

## Offline replay reports blocked evidence

That is expected. The default replay is a readiness rehearsal and deliberately
does not fabricate source, target, authorization, artifact, or execution
evidence.

## A live command reports missing evidence

Create a new explicit run and execute the documented preceding stage. Do not
copy a historical run directory or bypass the gate by editing JSON. Missing,
stale, contradictory, or cross-run evidence is intended to fail closed.

## A target preflight is blocked

Review the target identity, operator environment, account/partition policy,
runtime availability, artifact digest, output path, and separate authorization.
Do not retry a mutating stage until the blocker is independently resolved.
