import itertools
import json

import pytest

from privacy_toolkit.corpus import (
    Span,
    curate,
    grouped_split,
    load_corpus,
    normalize,
    template_shingles,
)
from privacy_toolkit.demo import redact


def test_pinned_dataset_has_no_cross_split_matches():
    splits, rejected = load_corpus()
    assert splits == load_corpus()[0]
    assert all(splits.values())
    assert sum(map(len, splits.values())) + rejected == 149
    for left_split, right_split in itertools.combinations(splits.values(), 2):
        for left, right in itertools.product(left_split, right_split):
            assert normalize(left.text) != normalize(right.text)
            assert not left.entities & right.entities
            a, b = template_shingles(left), template_shingles(right)
            assert len(a & b) < 0.8 * len(a | b)


def test_grouping_preserves_transitive_matches():
    rows = [
        ("First message from Alice", [("Alice", "PERSON")]),
        ("Second message from Alice and Bob", [("Alice", "PERSON"), ("Bob", "PERSON")]),
        ("Third record from Bob", [("Bob", "PERSON")]),
        ("Independent unrelated document", []),
        ("Different material for evaluation", []),
    ]
    examples, rejected = curate(
        [
            {"text": text, "NER": [{"entity": value, "label": label} for value, label in annotations]}
            for text, annotations in rows
        ]
    )
    assert rejected == 0
    splits = grouped_split(examples)
    assert any(all(example in split for example in examples[:3]) for split in splits.values())


def test_ambiguous_annotations_are_rejected():
    examples, rejected = curate(
        [
            {"text": "Alice called Alice", "NER": [{"entity": "Alice", "label": "PERSON"}]},
            {"text": "No name here", "NER": [{"entity": "Alice", "label": "PERSON"}]},
        ]
    )
    assert examples == []
    assert rejected == 2


def test_overlapping_hits_mask_the_entire_union():
    assert redact("abc123xyz!", {Span(0, 6, "A"), Span(3, 9, "B")}) == "[REDACTED]!"


def test_real_cli_exports_separate_outputs(tmp_path):
    pytest.importorskip("en_core_web_sm")
    pytest.importorskip("presidio_analyzer")
    pytest.importorskip("reportlab")
    pytest.importorskip("pypdf")
    from privacy_toolkit.cli import main
    from privacy_toolkit.demo import extract_pdf

    dest = tmp_path / "demo"
    assert main(["redact-demo", "--output", str(dest)]) == 0
    pdf = extract_pdf((dest / "redacted.pdf").read_bytes())[0]
    assert pdf.strip() == "Contact [REDACTED] at [REDACTED]."
    assert json.loads((dest / "redacted-slack.json").read_text()) == [
        {"message_index": 0, "text": "Call [REDACTED] at [REDACTED]."},
    ]
    manifest = json.loads((dest / "manifest.json").read_text())
    assert manifest["quarantine"] == [{"document_id": "pdf-textless", "reason": "no_text_layer"}]
    for name, count in manifest["splits"].items():
        assert len((dest / "synthetic-ner" / f"{name}.jsonl").read_text().splitlines()) == count
    assert main(["redact-demo", "--output", str(dest)]) == 2
    assert json.loads((dest / "manifest.json").read_text()) == manifest
