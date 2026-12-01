# Prepare and publish an alpha

Version `0.1.0a2` is an alpha of publication-only transactional delivery. Publishing it does not certify Azure SQL, HA, exactly-once effects or COE migration readiness.

## Release checks

Use a fresh environment and Python 3.13 for packaging:

```bash
python -m pip install -e '.[mssql,redis,test]'
ruff check .
ruff format --check .
python -m pytest tests -q
# Required live service checks are described in validation/LIVE_README.md.
# Build into an empty dist/ directory:
python -m build
python -m twine check --strict dist/*
python scripts/check_release.py
```

The reusable Test and package workflow runs reference tests on Python 3.10/3.13 and real SQL Server/Redis tests with minimum and latest compatible dependencies under RCSI OFF/ON. Packaging runs only after all test jobs pass, validates exact version/archive contents, installs the built wheel and checks its CLI. Inspect the run results; workflow definitions alone are not test evidence.

Wheel archives contain the runtime package and metadata only. Source archives include tests, scripts, documentation and benchmark harnesses. Large raw observations remain in the GitHub repository and are intentionally excluded from installation archives. Historical evidence manifests refer to their recorded commits.

## PyPI trusted publisher setup

For a new project, add a pending publisher at [PyPI account publishing](https://pypi.org/manage/account/publishing/). Use these exact fields:

| Field | Value |
| --- | --- |
| PyPI project name | `dramatiq-transactional` |
| GitHub owner | `abdo1819` |
| GitHub repository | `dramatiq-transactional` |
| Workflow filename | `publish.yml` |
| GitHub environment | `pypi` |

For an existing project, configure the equivalent trusted publisher in that project's settings. The publisher previously configured for `dramatiq-mssql` does not authorize this repository. Pending publishers do not reserve package names; registration/upload can still be rejected. See [PyPI's pending-publisher documentation](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/).

No API token is required or stored by this workflow. The GitHub `pypi` environment and main-branch restriction are configured separately from the PyPI trust relationship.

## Prepare without uploading

Pushes and pull requests run tests and create downloadable `distributions` artifacts. They never upload to PyPI. The manual workflow also defaults to preparation only:

```bash
gh workflow run publish.yml --repo abdo1819/dramatiq-transactional --ref main -f version=0.1.0a2 -F publish=false
```

It validates that the requested version exactly matches pyproject.toml and uploads tested distribution artifacts. A draft GitHub release can hold those artifacts and the changelog for review.

## Publish after setup and release approval

Run this only when the alpha is intended to be public on PyPI and the trusted publisher is configured:

```bash
gh workflow run publish.yml --repo abdo1819/dramatiq-transactional --ref main -f version=0.1.0a2 -F publish=true
```

That workflow reruns the complete verification chain, then uploads its own verified artifacts from main through OIDC. Publication is irreversible for a version: corrections require a new version, not replacement uploads. Do not bypass failed tests or use skip-existing to hide a partial release.

After upload, verify the registry files/version and install the exact prerelease in a clean environment. Publish the matching GitHub prerelease/tag only after the package upload is confirmed. Bump the project and changelog before the next release. Retain the actual Actions run and artifact hashes as release evidence; local benchmark numbers are not universal production capacity claims.
