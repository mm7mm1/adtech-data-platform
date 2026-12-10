"""Keyed pseudonyms: one value gets one token in every document, and nobody without the key can
recompute it.

A plain hash of a name is not a pseudonym: anyone can hash a list of employee names and match
them. An HMAC with a secret key keeps the mapping consistent across documents and batches (the
same person stays linkable, which the training data needs), while reversing a token takes the key.
Under GDPR the output is still personal data for whoever holds the key.
"""

from __future__ import annotations

import hashlib
import hmac
import re
import unicodedata
from collections.abc import Iterable, Mapping
from pathlib import Path

from adtech.privacy_corpus import Span

TAGS = {"PERSON": "PERSON", "EMAIL_ADDRESS": "EMAIL", "PHONE_NUMBER": "PHONE"}
# When detections of different types overlap, the longest one names the merged range; on a tie an
# email beats the name inside its local part.
PRIORITY = {"EMAIL_ADDRESS": 0, "PHONE_NUMBER": 1, "PERSON": 2}
TOKEN_HEX = 12  # 48 bits: ~0.2% chance of any collision among a million distinct values


def canonical(label: str, value: str) -> str:
    value = unicodedata.normalize("NFKC", value).casefold().strip()
    if label == "PHONE_NUMBER":
        # +1 202-555-0143, (202) 555-0143 and 202.555.0143 are one number. National numbers
        # only: a pipeline with international numbers would parse them with phonenumbers.
        return re.sub(r"\D", "", value)[-10:]
    if label == "PERSON":
        return " ".join(re.findall(r"\w+", value))
    return value


def read_key(path: Path) -> bytes:
    key = path.read_bytes().strip()
    if len(key) < 32:
        raise ValueError("The pseudonymization key file must hold at least 32 bytes")
    return key


class Pseudonymizer:
    def __init__(self, key: bytes, aliases: Mapping[str, str] | None = None):
        if len(key) < 32:
            raise ValueError("The pseudonymization key must be at least 32 bytes")
        self._key = key
        # canonical first name -> canonical full name, so "Thanks, Alice" links to Alice Johnson
        self.aliases = dict(aliases or {})

    def __repr__(self) -> str:
        return "Pseudonymizer(key=<hidden>)"

    def digest(self, kind: str, value: str, size: int = 16) -> str:
        return hmac.new(self._key, f"{kind}\x1f{value}".encode(), hashlib.sha256).hexdigest()[:size]

    def token(self, label: str, value: str) -> str:
        canon = canonical(label, value)
        if label == "PERSON":
            canon = self.aliases.get(canon, canon)
        return f"<{TAGS.get(label, label)}_{self.digest(label, canon, TOKEN_HEX)}>"


def first_name_aliases(names: Iterable[str]) -> dict[str, str]:
    by_first: dict[str, set[str]] = {}
    for name in names:
        full = canonical("PERSON", name)
        if " " in full:
            by_first.setdefault(full.split()[0], set()).add(full)
    # Two people sharing a first name keep separate tokens for a bare first name.
    return {first: next(iter(fulls)) for first, fulls in by_first.items() if len(fulls) == 1}


def merge(hits: Iterable[Span]) -> list[Span]:
    merged: list[tuple[int, int, list[Span]]] = []
    for hit in sorted(hits):
        if merged and hit.start < merged[-1][1]:
            start, end, members = merged[-1]
            merged[-1] = (start, max(end, hit.end), members + [hit])
        else:
            merged.append((hit.start, hit.end, [hit]))
    return [Span(start, end, max(members, key=lambda h: (h.end - h.start,
                                                          -PRIORITY.get(h.label, 9))).label)
            for start, end, members in merged]


def pseudonymize(text: str, hits: Iterable[Span], token) -> str:
    for span in reversed(merge(hits)):
        text = text[:span.start] + token(span.label, text[span.start:span.end]) + text[span.end:]
    return text
