"""Small helper script to print labels and execution context."""

import argparse
from datetime import datetime, timezone


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--label", default="default-label")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    now = datetime.now(timezone.utc).isoformat()
    print(f"label={args.label}")
    print(f"utc_now={now}")


if __name__ == "__main__":
    main()
