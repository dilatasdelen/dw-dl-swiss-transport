"""Compile repository Python sources without importing jobs or calling AWS.

Unlike import-based checks, this needs no Glue, Spark, API keys or SDK clients.
Compilation is in memory, so it does not leave __pycache__ files behind.
"""

from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[1]
SOURCE_DIRS = ("src", "tests", "scripts", "experiments")


def main():
    files = sorted(
        path
        for folder in SOURCE_DIRS
        for path in (ROOT / folder).rglob("*.py")
        if "__pycache__" not in path.parts
    )
    failures = []
    for path in files:
        try:
            compile(path.read_bytes(), str(path.relative_to(ROOT)), "exec")
        except (SyntaxError, UnicodeError) as error:
            failures.append(f"{path.relative_to(ROOT)}: {error}")
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return 1
    print(
        f"Python compilation passed for {len(files)} source files (no imports or AWS calls)."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
