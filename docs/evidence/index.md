# CORA evidence index

## Interactive comparison

Open [p0c/comparison/index.html](p0c/comparison/index.html) locally or via a
later approved static host. The stable filename requested for future hosting
is [p0c/comparison/comparison.html](p0c/comparison/comparison.html); it
redirects to the self-contained overview page.

Local viewing without a build step:

    cd docs/evidence/p0c/comparison
    python3 -m http.server 8000 --bind 127.0.0.1

Then open http://127.0.0.1:8000/. No network access is required by the page.

## GitHub Pages deployment instructions

After explicit publication authorization, use the existing `docs/` directory
as the Pages source. In the repository settings choose **Pages → Deploy from
a branch**, select the approved default branch, and select `/docs` as the
folder. This follows GitHub's [publishing-source configuration
procedure](https://docs.github.com/en/pages/getting-started-with-github-pages/configuring-a-publishing-source-for-your-github-pages-site).
Do not add a deployment workflow or enable Pages as part of this candidate.

The comparison portal will then be available at the repository-subpath URL:

```text
https://<APPROVED_ORG>.github.io/<APPROVED_REPOSITORY>/evidence/p0c/comparison/
```

The portal uses only relative links and the local `portal.css` stylesheet, so
the same tree is intended to work from a local server, a GitHub repository
subpath, and a GitHub Pages `/docs` deployment. Verify the actual approved
subpath in a desktop and narrow/mobile browser after Pages is enabled. No
remote deployment, custom domain, or media hosting is configured here.

## Claim boundary

The page is a redacted historical P0-C comparison. It preserves the source →
WorkloadIR → Slurm relationship and the recorded two-rank scientific summary,
but does not expose raw evidence or claim that the public candidate has just
run on a cluster. The historical workload completed successfully, passed
scientific verification, and achieved final CORA certification in a later
append-only report revision. An earlier report failed because a scheduler
node-field parser confused `ReqNodeList` with `NodeList`; the public derivative
does not reproduce that private report or expose raw cluster evidence.

See [the support matrix](../publication/P0_SUPPORT_MATRIX.md),
[reproducibility](../reproducibility.md), and the private
release-review/13_WEBPAGE_VALIDATION.md for review status.
