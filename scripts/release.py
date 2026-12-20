#!/usr/bin/env python3
"""Build ETSDB release archives using Go and the Python standard library."""

import argparse
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile
import zipfile


ROOT = Path(__file__).resolve().parents[1]
TARGETS = tuple(
    (system, arch)
    for system in ("windows", "linux", "darwin")
    for arch in ("amd64", "arm64")
)


def archive_metadata(info):
    # Windows does not preserve POSIX execute bits when staging Unix binaries.
    info.mode = 0o755 if info.isdir() or info.name.endswith("/etsdb") else 0o644
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    return info


def build_release(version, commit, output):
    # Git tags cannot contain whitespace. Keeping this constraint also ensures
    # linker values stay individual arguments in Go's ldflags parser.
    if not version or any(char.isspace() or ord(char) < 32 for char in version):
        raise ValueError("version must be nonempty and contain no whitespace or control characters")
    if not re.fullmatch(r"[0-9a-fA-F]{40,64}", commit):
        raise ValueError("commit must be a full Git commit ID")
    safe_version = re.sub(r"[^A-Za-z0-9._-]", "_", version)
    output = Path(output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        raise ValueError("output directory must be empty to avoid mixing release versions")
    date = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    ldflags = f"-s -w -X=main.version={version} -X=main.commit={commit} -X=main.buildDate={date}"
    host = tuple(subprocess.check_output(
        ["go", "env", "GOHOSTOS", "GOHOSTARCH"], cwd=ROOT, text=True,
        env=dict(os.environ, GOWORK="off"),
    ).split())
    archives = []
    with tempfile.TemporaryDirectory(prefix="etsdb-release-") as temporary:
        for system, arch in TARGETS:
            name = f"etsdb_{safe_version}_{system}_{arch}"
            package = Path(temporary) / name
            package.mkdir()
            binary = package / ("etsdb.exe" if system == "windows" else "etsdb")
            env = dict(os.environ, CGO_ENABLED="0", GOOS=system, GOARCH=arch,
                       GOAMD64="v1", GOARM64="v8.0", GOWORK="off")
            print(f"Building {system}/{arch}", flush=True)
            subprocess.run(
                ["go", "build", "-trimpath", "-ldflags", ldflags, "-o", str(binary), "./cmd/etsdb"],
                cwd=ROOT, env=env, check=True,
            )
            binary.chmod(0o755)
            if (system, arch) == host:
                actual = subprocess.check_output([str(binary), "version"], text=True)
                expected = f"etsdb {version} (commit {commit}, built {date})\n"
                if actual != expected:
                    raise RuntimeError("binary version metadata does not match release metadata")
            shutil.copyfile(ROOT / "LICENSE", package / "LICENSE")
            shutil.copyfile(ROOT / "cmd/etsdb/README.md", package / "README.md")
            if system == "windows":
                archive = output / f"{name}.zip"
                with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as bundle:
                    for path in sorted(package.iterdir()):
                        bundle.write(path, f"{name}/{path.name}")
            else:
                archive = output / f"{name}.tar.gz"
                with tarfile.open(archive, "w:gz") as bundle:
                    bundle.add(package, arcname=name, filter=archive_metadata)
            archives.append(archive)
    checksums = []
    for path in sorted(archives):
        with path.open("rb") as source:
            digest = hashlib.file_digest(source, "sha256").hexdigest()
        checksums.append(f"{digest}  {path.name}\n")
    (output / "checksums.txt").write_text("".join(checksums), encoding="utf-8")
    print(f"Created {len(archives)} archives and checksums.txt in {output}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", required=True, help="Release tag, e.g. v1.2.3")
    parser.add_argument("--commit", help="Full commit ID; defaults to HEAD")
    parser.add_argument("--output", default=str(ROOT / "dist"), help="Empty output directory")
    args = parser.parse_args()
    commit = args.commit or subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True,
    ).strip()
    build_release(args.version, commit, args.output)


if __name__ == "__main__":
    main()
