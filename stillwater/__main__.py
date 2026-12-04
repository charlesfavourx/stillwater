import argparse
import json
import sys
import tempfile
from pathlib import Path
from .ledger import Ledger, verify_records


def main():
    parser = argparse.ArgumentParser(description="Stillwater: verifiable event journal")
    parser.add_argument("--db", default="stillwater.db")
    commands = parser.add_subparsers(dest="command", required=True)
    append = commands.add_parser("append")
    append.add_argument("stream")
    append.add_argument("kind")
    append.add_argument("payload")
    append.add_argument("--key", required=True)
    append.add_argument("--expected-version", type=int)
    verify = commands.add_parser("verify")
    verify.add_argument("--head")
    commands.add_parser("export")
    check = commands.add_parser("check-export")
    check.add_argument("file")
    check.add_argument("--head")
    commands.add_parser("demo")
    args = parser.parse_args()
    if args.command == "check-export":
        with open(args.file) as source:
            print(
                json.dumps(
                    verify_records(
                        (json.loads(line) for line in source), expected_head=args.head
                    ),
                    indent=2,
                )
            )
        return
    with tempfile.TemporaryDirectory() as temporary:
        ledger = Ledger(
            Path(temporary) / "demo.db" if args.command == "demo" else args.db
        )
        try:
            if args.command == "append":
                result = ledger.append(
                    args.stream,
                    args.kind,
                    json.loads(args.payload),
                    key=args.key,
                    expected_version=args.expected_version,
                )
            elif args.command == "export":
                ledger.export(sys.stdout)
                return
            elif args.command == "demo":
                ledger.append(
                    "deploy:api",
                    "started",
                    {"revision": "a1b2c3"},
                    key="deploy-1-start",
                    expected_version=0,
                )
                ledger.append(
                    "deploy:api",
                    "healthy",
                    {"latency_ms": 42},
                    key="deploy-1-healthy",
                    expected_version=1,
                )
                result = {"events": ledger.events(), "verification": ledger.verify()}
            else:
                result = ledger.verify(expected_head=args.head)
            print(json.dumps(result, indent=2))
        finally:
            ledger.close()


if __name__ == "__main__":
    main()
