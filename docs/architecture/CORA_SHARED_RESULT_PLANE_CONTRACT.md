# CORA shared result-plane contract

This contract applies to every Track-A shared result-plane writer and
post-processing path: Fixed, Dynamic, Collective, future Pilot-v3 recovery,
and the future 60-run campaign.

## Directory invariant

Before a caller creates descendants, each newly created shared directory must
be observed with:

```text
GID=31415
setgid=YES
group-write=YES
other-write=NO
```

The normal numeric directory mode is `2770`. The top-level NFS root is
prepared separately by the bounded management procedure; non-root application
containers do not repair it.

## Creation boundary

The canonical implementation is
`src/cora/evaluation/result_plane.py`. It establishes `umask 0007` for the
creation operation, requests `0770`, verifies the numeric invariant, and
fails closed. Parent creation is one component at a time:

```text
CREATE -> VERIFY -> CONTINUE
```

Post-create `chmod`/`chown` repair is forbidden. This is material because the
R5.9 probe showed that `chmod 2770` can remove setgid in the evaluated NFS
context.

## V3.4 failure and V3.5 correction

V3.4 created `fixed/collector/aggregate` with GID `31415`, setgid, and mode
`2755`; group-write was absent. The exact live numeric umask was not captured,
so the precise statement is that an unguarded default directory-creation
umask boundary removed group-write. Offline `0777 & ~0022 = 0755`, combined
with inherited setgid, reproduces `2755`. The Python temporary aggregate path
also requested `0750` and is now covered by the canonical helper.

## Runtime realization

`src/cora/evaluation/track_a_runtime.py` is the shared Track-A runtime
definition for Dynamic and Static-Collective. It renders the Kubernetes
worker/collector/verifier resources and the MN5 plans, and its offline
simulations exercise the same worker output, event, union/topology verifier,
and preservation paths. The Dynamic path uses four deterministic workers for
the 137-record input. The Collective path uses two ranks with a headless
Service, required hostname anti-affinity, and world size two.

The result-plane helper is used for execution roots, worker/rank directories,
collector/union/verification directories, and preservation staging. The
future live paths must preserve payloads and hashes before cleanup. This
runtime completion is still design/offline validation; it does not authorize
the final recovery execution.
