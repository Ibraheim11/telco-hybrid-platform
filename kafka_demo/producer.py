"""Required producer entry point; reuse validation, keys and delivery acknowledgements.

Customer IDs must already exist in raw.customers. This publisher does not seed data.
"""

import sys

from kafka_demo.__main__ import main as kafka_main


def main(argv=None):
    return kafka_main(["produce", *(sys.argv[1:] if argv is None else argv)])


if __name__ == "__main__":
    raise SystemExit(main())
