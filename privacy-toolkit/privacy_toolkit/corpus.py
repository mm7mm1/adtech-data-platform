"""Curate a small, fixed NER corpus independently of customer document redaction."""

import hashlib
import json
import re
import unicodedata
from dataclasses import dataclass
from importlib.resources import files
from itertools import combinations, pairwise

SOURCE = "https://github.com/Nannigalaxy/PII-synthetic_dataset"
REVISION = "e776265d92426ab9ef11f7bea3b9989addc39b63"
SHA256 = "b5262726d69ccb005b749bc2bf599f598b05c532f9c1e0c395bb7332d6ee6a5c"
SPLITS = ("train", "validation", "test")
LABELS = {"EMAIL": "EMAIL_ADDRESS", "PHONE": "PHONE_NUMBER", "PERSON": "PERSON"}


@dataclass(frozen=True, order=True)
class Span:
    start: int
    end: int
    label: str


@dataclass(frozen=True)
class Example:
    text: str
    spans: tuple[Span, ...]
    entities: frozenset[str]


def normalize(value: str) -> str:
    return " ".join(re.findall(r"\w+", unicodedata.normalize("NFKC", value).casefold()))


def curate(rows: list[dict]) -> tuple[list[Example], int]:
    examples = []
    rejected = 0
    for row in rows:
        content = row["text"]
        spans = []
        entities = set()
        # Keep every source annotation for grouping, even labels outside the demo taxonomy.
        for item in row["NER"]:
            entity, label = item.get("entity"), item.get("label")
            if not isinstance(entity, str) or not entity or not isinstance(label, str) or not label:
                break
            occurrences = list(re.finditer(re.escape(entity), content))
            if len(occurrences) != 1:
                break
            match = occurrences[0]
            spans.append(Span(match.start(), match.end(), label))
            entities.add(normalize(entity))
        else:
            spans = sorted(set(spans))
            if all(left.end <= right.start for left, right in pairwise(spans)):
                examples.append(Example(content, tuple(spans), frozenset(entities - {""})))
                continue
        rejected += 1
    return examples, rejected


def template_shingles(example: Example) -> set[tuple[str, ...]]:
    masked = example.text
    for span in reversed(example.spans):
        masked = masked[: span.start] + " ENTITY " + masked[span.end :]
    words = normalize(masked).split()
    return {tuple(words[i : i + 3]) for i in range(max(1, len(words) - 2))}


def grouped_split(examples: list[Example]) -> dict[str, list[Example]]:
    exact = [normalize(example.text) for example in examples]
    templates = [template_shingles(example) for example in examples]
    groups = [{i} for i in range(len(examples))]
    # Connected components keep indirect matches together as well. The pinned sample
    # is small enough for pairwise comparison; larger corpora need indexed candidates.
    for i, j in combinations(range(len(examples)), 2):
        left, right = templates[i], templates[j]
        same_template = len(left & right) >= 0.8 * len(left | right)
        if exact[i] == exact[j] or examples[i].entities & examples[j].entities or same_template:
            if groups[i] is not groups[j]:
                combined = groups[i] | groups[j]
                for member in combined:
                    groups[member] = combined
    components = {frozenset(group) for group in groups}
    if len(components) < len(SPLITS):
        raise ValueError("Too few independent groups for train, validation and test")
    ordered = sorted(components, key=lambda group: (-len(group), min(exact[i] for i in group), min(group)))
    counts = {name: 0 for name in SPLITS}
    targets = dict(zip(SPLITS, (0.8, 0.1, 0.1), strict=True))
    result: dict[str, list[Example]] = {name: [] for name in SPLITS}
    for n, group in enumerate(ordered):
        available = [name for name in SPLITS if not result[name]]
        candidates = available if len(ordered) - n == len(available) else SPLITS
        name = max(candidates, key=lambda split: targets[split] * len(examples) - counts[split])
        result[name].extend(examples[i] for i in sorted(group))
        counts[name] += len(group)
    return result


def load_corpus() -> tuple[dict[str, list[Example]], int]:
    data = files("privacy_toolkit").joinpath("data", "corpus.json").read_bytes()
    if hashlib.sha256(data).hexdigest() != SHA256:
        raise ValueError("OTS dataset checksum mismatch")
    examples, rejected = curate(json.loads(data))
    return grouped_split(examples), rejected
