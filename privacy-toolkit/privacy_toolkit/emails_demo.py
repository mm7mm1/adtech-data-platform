"""De-identify a mailbox export into a deduplicated, leakage-checked train/validation/test corpus.

Steps: intake (one record per Message-ID, quotes stripped, unreadable files quarantined), PII
detection (Presidio NER and patterns, plus a deny list of everyone named in the headers), keyed
pseudonymization, a gate that fails the run if any header identity survived, exact dedup, grouping
by thread and near-duplicate text, a hash split by group and an exact leakage audit of that split
next to a naive one. Only the de-identified corpus and its manifest are written.
"""

from __future__ import annotations

import hashlib
import json
import random
import re
import secrets
from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path
from tempfile import TemporaryDirectory

from privacy_toolkit.corpus import SPLITS, Span, normalize
from privacy_toolkit.dedup import UnionFind, leakage_audit, near_duplicates
from privacy_toolkit.email_intake import Message, load_mailbox, mailbox
from privacy_toolkit.pseudo import TOKEN_HEX, Pseudonymizer, first_name_aliases, merge, pseudonymize, read_key

SEED = 5
ENTITIES = ("EMAIL_ADDRESS", "PERSON", "PHONE_NUMBER")
PERSON_TOKEN = re.compile(rf"<PERSON_[0-9a-f]{{{TOKEN_HEX}}}>")


@dataclass(frozen=True)
class Record:
    id: str
    thread: str
    month: str  # a send time is a quasi-identifier, so it is generalized to the month
    sender: str
    recipients: tuple[str, ...]
    subject: str
    text: str


def directory(messages: list[Message]) -> list[tuple[str, str]]:
    return sorted({person for m in messages for person in (m.sender, *m.recipients)})


def deny_list(people: list[tuple[str, str]]) -> list[str]:
    names = {value for name, _ in people if name for value in (name, name.split()[0])}
    # Longest first: a regex alternation stops at the first branch that matches, and "Alice"
    # ahead of "Alice Johnson" would leave the surname in the text.
    return sorted(names, key=lambda value: (-len(value), value))


def deidentify(messages: list[Message], find, pseudo: Pseudonymizer) -> tuple[list[Record], dict]:
    records, hits = [], {}
    for m in messages:
        hits[m.message_id] = find(m.body)
        records.append(
            Record(
                id=pseudo.digest("message", m.message_id),
                thread=pseudo.digest("message", m.thread_id),
                month=m.month,
                sender=pseudo.token("EMAIL_ADDRESS", m.sender[1]),
                recipients=tuple(pseudo.token("EMAIL_ADDRESS", addr) for _, addr in m.recipients),
                subject=pseudonymize(m.subject, find(m.subject), pseudo.token),
                text=pseudonymize(m.body, hits[m.message_id], pseudo.token),
            )
        )
    return records, hits


def residual_identifiers(records: list[Record], people: list[tuple[str, str]]) -> int:
    values = sorted(
        {v for name, addr in people for v in (addr, *([name, name.split()[0]] if name else []))}, key=len, reverse=True
    )
    pattern = re.compile(r"(?<!\w)(?:" + "|".join(map(re.escape, values)) + r")(?!\w)", re.IGNORECASE)
    return sum(1 for r in records if pattern.search(r.subject) or pattern.search(r.text))


def check_residuals(records: list[Record], people: list[tuple[str, str]]) -> None:
    leaked = residual_identifiers(records, people)
    if leaked:
        # The count only: the values themselves must not reach a log either.
        raise RuntimeError(f"{leaked} records still contain a header identity; nothing was written")


def truth_spans(text: str, truth: list[tuple[str, str]]) -> list[Span]:
    spans: list[Span] = []
    for label, surface in sorted(set(truth), key=lambda item: -len(item[1])):
        for match in re.finditer(rf"(?<!\w){re.escape(surface)}(?!\w)", text):
            if all(match.end() <= s.start or s.end <= match.start() for s in spans):
                spans.append(Span(match.start(), match.end(), label))
    return spans


def score(messages: list[Message], truth: dict, hits: dict) -> dict:
    counts: dict[str, Counter[str]] = {label: Counter() for label in ENTITIES}
    over: Counter = Counter()
    for m in messages:
        found, expected = merge(hits[m.message_id]), truth_spans(m.body, truth.get(m.message_id, []))
        for span in expected:
            removed = any(h.start <= span.start and span.end <= h.end for h in found)
            counts[span.label]["removed" if removed else "missed"] += 1
        for h in found:
            if not any(h.start < s.end and s.start < h.end for s in expected):
                over[m.body[h.start : h.end]] += 1
    result: dict = {}
    for label, count in counts.items():
        total = count["removed"] + count["missed"]
        result[label] = {
            "spans": total,
            "missed": count["missed"],
            "removal_recall": round(count["removed"] / total, 3) if total else None,
        }
    result["over_redacted"] = sum(over.values())
    result["over_redacted_most_common"] = [text for text, _ in over.most_common(5)]
    return result


def bucket(key: str) -> str:
    # A hash of the group, not a shuffle: a group keeps its split when the corpus is rebuilt
    # with more data, so a new version never moves test material into train.
    value = int(hashlib.sha256(key.encode()).hexdigest(), 16) % 100
    return "train" if value < 80 else "validation" if value < 90 else "test"


def curate(records: list[Record], seed: int = SEED) -> tuple[dict[str, list[Record]], dict]:
    kept, seen, empty = [], set(), 0
    for record in records:
        key = normalize(record.text)
        if not key:
            empty += 1
        elif key not in seen:
            seen.add(key)
            kept.append(record)
    pairs = near_duplicates([r.text for r in kept])
    groups = UnionFind(len(kept))
    first_of_thread: dict[str, int] = {}
    for i, record in enumerate(kept):
        groups.union(i, first_of_thread.setdefault(record.thread, i))
    for i, j, _ in pairs:
        groups.union(i, j)
    members: dict[int, list[int]] = {}
    for i in range(len(kept)):
        members.setdefault(groups.find(i), []).append(i)
    splits: dict[str, list[Record]] = {name: [] for name in SPLITS}
    for group in members.values():
        splits[bucket(min(kept[i].id for i in group))].extend(kept[i] for i in group)
    if not all(splits.values()):
        raise ValueError("Too few independent groups for train, validation and test")

    shuffled = random.Random(seed).sample(records, len(records))
    cut = (int(len(shuffled) * 0.8), int(len(shuffled) * 0.9))
    naive = dict(zip(SPLITS, (shuffled[: cut[0]], shuffled[cut[0] : cut[1]], shuffled[cut[1] :]), strict=True))

    def rows(split: dict[str, list[Record]]) -> list[tuple[str, str, str]]:
        return [(name, r.thread, r.text) for name, part in split.items() for r in part]

    def people(part: list[Record]) -> set[str]:
        return {token for r in part for token in PERSON_TOKEN.findall(r.text)}

    test_people = people(splits["test"])
    report = {
        "exact_duplicates_dropped": len(records) - len(kept) - empty,
        "empty_after_stripping": empty,
        "near_duplicate_pairs": len(pairs),
        "groups": len(members),
        "splits": {name: len(part) for name, part in splits.items()},
        "leakage": {"naive_message_split": leakage_audit(rows(naive)), "grouped_split": leakage_audit(rows(splits))},
        # Clean text can still repeat people: in one company's mail almost everyone in test also
        # appears in train, so a score on this test set is a score on seen names.
        "test_people_seen_in_train": round(len(test_people & people(splits["train"])) / len(test_people), 3)
        if test_people
        else None,
    }
    return splits, report


def presidio_finder(analyzer, deny: list[str]):
    from presidio_analyzer import PatternRecognizer

    adhoc = [PatternRecognizer(supported_entity="PERSON", name="header_directory", deny_list=deny)] if deny else None

    def find(text: str) -> set[Span]:
        return {
            Span(hit.start, hit.end, hit.entity_type)
            for hit in analyzer.analyze(text, language="en", entities=list(ENTITIES), ad_hoc_recognizers=adhoc)
        }

    return find


def run(output: Path, key_file: Path | None = None) -> dict:
    import spacy.util

    from privacy_toolkit.demo import detector

    if output.exists() or output.is_symlink():
        raise FileExistsError(output)
    if not spacy.util.is_package("en_core_web_sm"):
        raise RuntimeError("Install en_core_web_sm as documented in the README")
    key = read_key(key_file) if key_file else secrets.token_bytes(32)
    box = mailbox(seed=SEED)
    with TemporaryDirectory() as temp:
        root = Path(temp)
        for name, raw in box.files.items():
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            (root / name).write_bytes(raw)
        messages, intake = load_mailbox(root)

    people = directory(messages)
    pseudo = Pseudonymizer(key, first_name_aliases(name for name, _ in people if name))
    analyzer = detector()
    detection = {}
    for mode, deny in (("ner_only", []), ("ner_and_header_directory", deny_list(people))):
        records, hits = deidentify(messages, presidio_finder(analyzer, deny), pseudo)
        detection[mode] = score(messages, box.truth, hits)
    check_residuals(records, people)
    splits, corpus = curate(records)

    manifest = {
        "intake": intake,
        "pseudonymization": {
            "key": "file" if key_file else "ephemeral, tokens differ between runs",
            "token_bits": TOKEN_HEX * 4,
        },
        "detection": detection,
        "residual_header_identities": 0,
        **corpus,
    }
    with TemporaryDirectory(dir=output.parent) as temp:
        staged = Path(temp) / "result"
        staged.mkdir()
        for name, part in splits.items():
            with (staged / f"{name}.jsonl").open("w", encoding="utf-8") as handle:
                for record in part:
                    handle.write(json.dumps(asdict(record), ensure_ascii=False) + "\n")
        (staged / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        staged.rename(output)
    return manifest
