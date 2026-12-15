"""Restore the pinned Delta Kernel fixtures used by artifact tests."""

from pathlib import Path
import re
import subprocess


def main():
    root = Path(__file__).resolve().parent.parent
    kernel = root / "build/release/rust/src/delta_kernel"
    cmake = (root / "CMakeLists.txt").read_text()
    repository, tag = re.search(r'GIT_REPOSITORY "([^"]*delta-kernel-rs)"\s+GIT_TAG (\S+)', cmake).groups()
    if not kernel.exists():
        subprocess.run(
            [
                "git",
                "clone",
                "--depth=1",
                "--filter=blob:none",
                "--sparse",
                "--branch",
                tag,
                repository,
                str(kernel),
            ],
            check=True,
        )
        subprocess.run(
            ["git", "sparse-checkout", "set", "kernel/tests/data"],
            cwd=kernel,
            check=True,
        )


if __name__ == "__main__":
    main()
