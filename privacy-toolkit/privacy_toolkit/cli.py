"""Command line of the privacy toolkit.

privacy-toolkit redact-demo --output DIR              # PDF and Slack redaction, grouped NER corpus
privacy-toolkit emails --output DIR --key-file KEY    # mailbox de-identification, leakage-checked splits
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path


def cmd_redact_demo(args: argparse.Namespace) -> int:
    from privacy_toolkit.demo import run

    try:
        manifest = run(args.output)
    except ImportError:
        print("Install the toolkit's extras and the spaCy model as documented in its README.", file=sys.stderr)
        return 2
    except FileExistsError:
        print("Choose a new output directory.", file=sys.stderr)
        return 2
    except RuntimeError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    print(json.dumps(manifest, indent=2))
    return 0


def cmd_emails(args: argparse.Namespace) -> int:
    from privacy_toolkit.emails_demo import run

    # Presidio announces every recognizer at INFO, which would bury the manifest on stdout.
    logging.getLogger("presidio-analyzer").setLevel(logging.WARNING)
    try:
        manifest = run(args.output, args.key_file)
    except ImportError:
        print("Install the toolkit's extras and the spaCy model as documented in its README.", file=sys.stderr)
        return 2
    except FileExistsError:
        print("Choose a new output directory.", file=sys.stderr)
        return 2
    except (RuntimeError, ValueError) as exc:
        print(str(exc), file=sys.stderr)
        return 2
    print(json.dumps(manifest, indent=2))
    return 0


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="privacy-toolkit", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="command", required=True)
    redact = sub.add_parser("redact-demo", help="run the local document redaction and NER dataset demo")
    redact.add_argument("--output", required=True, type=Path, help="new output directory")
    redact.set_defaults(func=cmd_redact_demo)
    emails = sub.add_parser("emails", help="de-identify a synthetic mailbox into a leakage-checked corpus")
    emails.add_argument("--output", required=True, type=Path, help="new output directory")
    emails.add_argument("--key-file", type=Path, help="pseudonymization key, 32+ bytes (default: one per run)")
    emails.set_defaults(func=cmd_emails)
    return p


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)-7s %(name)s: %(message)s")
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
