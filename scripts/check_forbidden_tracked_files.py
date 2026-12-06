"""Reject private environment files and generated artifacts in the Git index."""

import argparse
import os
import subprocess
import sys
from pathlib import Path, PurePosixPath

FORBIDDEN_DIRECTORIES = frozenset(
    {
        ".venv",
        "venv",
        "__pycache__",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
        "dist",
        "build",
        "postgres_data",
        "milvus_data",
        "minio_data",
        "etcd_data",
        "redis_data",
        "logs",
        "traces",
        "shared_knowledge",
        "runtime",
        ".aws",
        ".codex",
    }
)
FORBIDDEN_SUFFIXES = (".pyc", ".pt", ".pth", ".safetensors", ".onnx", ".gguf", ".ckpt", ".log")
EXAMPLES = {PurePosixPath(".env.example"), PurePosixPath("deploy/.env.example")}


def is_forbidden(path: str | PurePosixPath) -> bool:
    candidate = PurePosixPath(path)
    if candidate in EXAMPLES:
        return False
    return any(
        part == ".env"
        or part.startswith(".env.")
        or part in FORBIDDEN_DIRECTORIES
        or part.endswith(".egg-info")
        for part in candidate.parts
    ) or candidate.name.lower().endswith(FORBIDDEN_SUFFIXES)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--staged", action="store_true", help="inspect staged changes only")
    args = parser.parse_args()
    probe = subprocess.run(
        ["git", "rev-parse", "--show-toplevel"],
        capture_output=True,
        env={**os.environ, "LC_ALL": "C"},
    )
    if probe.returncode:
        if b"not a git repository" in probe.stderr:
            print("Skipping tracked-file check outside a Git repository.")
            return 0
        sys.stderr.buffer.write(probe.stderr)
        return probe.returncode
    root = Path(os.fsdecode(probe.stdout.removesuffix(b"\n")))
    command = (
        ["git", "diff", "--cached", "--name-only", "--no-renames", "--diff-filter=d", "-z"]
        if args.staged
        else ["git", "ls-files", "--cached", "-z"]
    )
    result = subprocess.run(command, cwd=root, stdout=subprocess.PIPE, check=True)
    files = [os.fsdecode(entry) for entry in result.stdout.split(b"\0") if entry]
    forbidden = sorted({name for name in files if is_forbidden(name)})
    for name in forbidden:
        print(f"Forbidden Git path: {name!r}", file=sys.stderr)
    if forbidden:
        return 1
    print(f"Checked {len(files)} Git paths; 0 forbidden.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
