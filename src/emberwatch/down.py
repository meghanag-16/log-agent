"""Stop what emberwatch up left running:  uv run emberwatch down

Removes the demo shop from the local cluster and stops PostgreSQL and Ollama. The stored logs,
the models and the settings are kept.
"""

from __future__ import annotations

import argparse
import sys

from emberwatch import demo, up
from emberwatch.kubernetes import KubectlError


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(
        prog="emberwatch down", description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    ).parse_args(argv)  # fmt: skip
    try:
        demo.stop_shop()
        print("shop: removed")
    except KubectlError as exc:  # no cluster, or no shop in it
        print(f"shop: nothing to remove ({exc})")
    problem = up.docker("compose", "stop")
    print(f"containers: {problem or 'stopped'}")
    return 1 if problem else 0


if __name__ == "__main__":
    sys.exit(main())
