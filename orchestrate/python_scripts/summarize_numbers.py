"""Summarize comma-separated numbers."""

import argparse


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--values", required=True, help="Comma-separated integers")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    numbers = [int(value.strip()) for value in args.values.split(",") if value.strip()]
    total = sum(numbers)
    avg = total / len(numbers) if numbers else 0
    print(f"count={len(numbers)}")
    print(f"sum={total}")
    print(f"avg={avg}")


if __name__ == "__main__":
    main()
