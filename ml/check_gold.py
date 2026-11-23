"""Validate the existing Gold table without altering the database."""

import argparse
import json
from pathlib import Path

from ml.data import describe_gold, load_gold, validate_gold


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--example", type=Path)
    args = parser.parse_args()
    frame = load_gold()
    if args.example:
        with args.example.open("x", encoding="utf-8") as stream:
            json.dump(validate_gold(frame)[0].iloc[0].to_dict(), stream, indent=2)
    print(json.dumps(describe_gold(frame), indent=2))


if __name__ == "__main__":
    main()
