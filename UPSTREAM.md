# Upstream and production

thehole follows [Zurvan-Core/Zurvan](https://github.com/Zurvan-Core/Zurvan). The default branch is `production`.

| Branch | Purpose |
| --- | --- |
| `master` | Fast-forward mirror of the parent master branch |
| `production` | Reviewed integration, packaging and RustOps deployment |
| `feature/*` | Focused contributions based on the parent master |
| `release/v0.4.0` | Original deployment revision at tag v0.4.0 |
| `archive/pre-upstream` | Snapshot before switching to the thehole layout |

## Contributing

```bash
git fetch upstream master
git switch --no-track -c feature/short-name upstream/master
git push -u origin feature/short-name
```

Open the contribution against `Zurvan-Core/Zurvan:master`. Keep deployment credentials, deployment files, product names and version bumps out of the change. thehole-specific work starts from `production` and targets this repository.

## Daily synchronization

[Upstream sync](https://github.com/theholecore/thehole/actions/workflows/upstream.yml) fetches the parent daily. The mirror only advances by fast-forward. An incoming change is merged in an isolated test job with read-only repository access. A separate local timer can open a draft when the tested pair still matches both branch tips. GitHub Actions cannot approve or merge the proposed changes. If a parent workflow changes, a maintainer may need to fast-forward the mirror using Git.

Resolve conflicts on `codex/integrate-upstream` based on production. Merge the upstream commit into that branch, run the full suite and review the diff against production. Keep the parent commit as an ancestor by using a merge commit. Avoid squashing an upstream synchronization. Keep a single active integration review and refresh it before merging if master advances.

## Deployment

Only production builds may publish the RustOps image. Pushes that change runtime inputs and manual production builds run checks before publication. Review the paired core pin, data migrations and persistent volumes before promoting an update. Create a release branch from the verified production revision. See [RustOps](RUSTOPS.md).
