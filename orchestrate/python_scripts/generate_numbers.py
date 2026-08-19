"""Generate a deterministic list of numbers for demo DAGs."""

import argparse


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=5)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    values = list(range(1, args.count + 1))
    print(",".join(str(value) for value in values))


if __name__ == "__main__":
    main()
