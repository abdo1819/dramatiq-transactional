"""Check exact distribution identity/content without uploading anything."""

import argparse
from email import message_from_bytes
import os
from pathlib import Path
import tarfile
import tomllib
import zipfile

from packaging.version import Version

root = Path(__file__).resolve().parents[1]
project = tomllib.loads((root / "pyproject.toml").read_text())["project"]
expected = os.environ.get("EXPECTED_VERSION") or project["version"]
if expected != project["version"]:
    raise SystemExit("Requested version does not match pyproject.toml")
if not Version(expected).is_prerelease:
    raise SystemExit("This alpha project requires a prerelease version")
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--dist-dir", type=Path, default=root / "dist")
args = parser.parse_args()
files = sorted(args.dist_dir.iterdir())
if len(files) != 2:
    raise SystemExit("Build into an empty dist/ directory; exactly one wheel and sdist required")
wheel = next(p for p in files if p.suffix == ".whl")
sdist = next(p for p in files if p.name.endswith(".tar.gz"))
normalized = project["name"].replace("-", "_")
if wheel.name != f"{normalized}-{expected}-py3-none-any.whl":
    raise SystemExit("Unexpected wheel filename")
if sdist.name != f"{normalized}-{expected}.tar.gz":
    raise SystemExit("Unexpected source filename")
for path in files:
    if path.stat().st_size > 5 * 1024 * 1024:
        raise SystemExit("Release archives should not bundle large raw validation results")
with zipfile.ZipFile(wheel) as archive:
    names = archive.namelist()
    if any(
        not (
            n.startswith("dramatiq_transactional/")
            or n.startswith(normalized + "-" + expected + ".dist-info/")
        )
        for n in names
    ):
        raise SystemExit("Unexpected top-level wheel contents")
    metadata = message_from_bytes(archive.read(f"{normalized}-{expected}.dist-info/METADATA"))
    if metadata["Name"] != project["name"] or metadata["Version"] != expected:
        raise SystemExit("Metadata identity mismatch")
    if metadata["Description-Content-Type"] != "text/markdown":
        raise SystemExit("README must render as Markdown")
    for source in (root / "dramatiq_transactional").glob("*.py"):
        if archive.read("dramatiq_transactional/" + source.name) != source.read_bytes():
            raise SystemExit("Stale wheel source")
with tarfile.open(sdist) as archive:
    names = archive.getnames()
    if any("/live-results/" in name or "/optimization-results/" in name for name in names):
        raise SystemExit("Raw validation observations belong in GitHub, not the installation archive")
    if not any(name.endswith("/tests/test_optimizations.py") for name in names):
        raise SystemExit("sdist lacks tests")
    if not any(name.endswith("/CHANGELOG.md") for name in names):
        raise SystemExit("sdist lacks changelog")
    for name in names:
        if Path(name).name in {".env", ".pypirc", "id_rsa"} or "/.git/" in name or "__pycache__" in name:
            raise SystemExit("Unexpected private/cache file in sdist")
print(f"{project['name']} {expected}: wheel, sdist and metadata checks passed")
