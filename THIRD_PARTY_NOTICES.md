# Third-party notices

This notice is an inventory for release review, not a substitute for the
licence terms of the packages, models, datasets, or media identified below.
The existing repository licence is GPLv3 and has been retained unchanged.

## Python package declarations

The public package metadata declares these runtime dependencies:

- `pydantic>=2,<3`
- `PyYAML>=6,<7`

The test extra declares `pytest>=9.0.3,<10` and `jsonschema>=4.23,<5`. The optional
Kubernetes provider declares `kubernetes>=30,<31`. Exact resolved versions and
hashes for the declared runtime, test and optional-provider extras are recorded
in `requirements-py311.lock`. The validated lock contains 34 packages for
Python 3.11, including `pytest==9.2.0`, and is installed with
`python -m pip install --require-hashes -r requirements-py311.lock`. It does
not cover workload-specific container dependencies.

## Deferred executable example dependencies

The P0-B and P0-C executable application/container environments are deferred
from the v0.1.0 core-first release. Their third-party ML stacks, including
PyTorch, Transformers, Tokenizers, Safetensors, Hugging Face Hub, NumPy, and
transitive packages, are not release dependencies of this snapshot. They must
receive a separate security review, complete dependency lock, and workload
qualification before a future example release. This notice does not grant
distribution rights for those deferred environments or their model/data
artifacts.

## Models and data

`model_manifest.json` identifies the referenced Hugging Face model revision and
integrity metadata, but model weights are not bundled. Model, dataset and
external-artifact terms are separate from the CORA GPLv3 software licence and
require rights-owner confirmation before distribution.

## Attribution and release decision

No approved author list, DOI, copyright-holder statement, dependency lock, or
model/data notice was supplied for final publication. Do not infer those
fields. The final release owner must complete the private approval checklist
covering dependency licences, third-party notices, model/data terms, webinar
materials, videos, logos, and institutional attribution.
