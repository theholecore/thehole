# Upstream and production

This fork tracks [Zurvan-Core/Zurvan](https://github.com/Zurvan-Core/Zurvan). Its default branch is , which keeps the fork's packaging, branding and deployment history.

| Branch | Purpose |
| --- | --- |
|  | Exact fast-forward mirror of the parent master branch |
|  | Reviewed integration and RustOps image builds |
|  | Focused contributions based on the parent master |
|  | Original deployed source at tag v0.4.0 |
|  | Snapshot before switching the fork layout |

## Contributing



Open the contribution against . Keep fork credentials, deployment files, product names and version bumps out of the change. Fork-only work starts from  and targets this repository.

## Daily synchronization

[Upstream sync](https://github.com/theholecore/thehole/actions/workflows/upstream.yml) fetches the parent daily. The mirror only advances by fast-forward. An incoming change is merged in an isolated, read-only test job. If the organization permits Actions to open pull requests, enable the repository variable  to propose successful checks as drafts. No automatic approval or merge is performed. Inspect the tested commit IDs before merging. Changes to workflow files may require a maintainer to fast-forward the mirror using Git.

Resolve conflicts on  based on production. Merge the upstream commit into that branch, run the full suite and review the diff against production. Keep the parent commit as an ancestor by using a merge commit. Avoid squashing an upstream synchronization. Keep a single active integration review and refresh it before merging if master advances.

## Deployment

Only production builds may publish the RustOps image. Pushes that change runtime inputs and manual production builds run checks before publication. Review the paired core pin, data migrations and persistent volumes before promoting an update. Create a release branch from the verified production revision. See [RustOps](RUSTOPS.md).
