"""Local PII redaction and dataset curation on demo data."""

import io
import json
from collections import Counter
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory

from privacy_toolkit.corpus import LABELS, REVISION, SHA256, SOURCE, Span, load_corpus

PDF_TEXT = "Contact Alice Johnson at alice.johnson@example.com."
SLACK_TEXT = "Call Robert Smith at +1 202-555-0143."
ENTITIES = sorted(LABELS.values())


def pdf_bytes(pages: list[str]) -> bytes:
    from xml.sax.saxutils import escape

    from reportlab.lib.styles import getSampleStyleSheet
    from reportlab.platypus import PageBreak, Paragraph, SimpleDocTemplate

    output = io.BytesIO()
    style = getSampleStyleSheet()["Normal"]
    story = []
    for index, text in enumerate(pages):
        if index:
            story.append(PageBreak())
        story.extend(Paragraph(escape(line), style) for line in text.splitlines() if line.strip())
    SimpleDocTemplate(output).build(story)
    return output.getvalue()


def extract_pdf(content: bytes) -> list[str]:
    from pypdf import PdfReader

    reader = PdfReader(io.BytesIO(content))
    pages = [page.extract_text() for page in reader.pages]
    if not pages or any(not text.strip() for text in pages):
        raise ValueError("PDF requires a readable text layer on every page")
    return pages


def extract_slack(content: str) -> list[str]:
    messages = json.loads(content)
    if not isinstance(messages, list) or any(
        not isinstance(message, dict) or not isinstance(message.get("text"), str) for message in messages
    ):
        raise ValueError("Expected a Slack channel export array with text messages")
    return [message["text"] for message in messages]


def detector():
    from presidio_analyzer import AnalyzerEngine
    from presidio_analyzer.nlp_engine import NlpEngineProvider

    engine = NlpEngineProvider(
        nlp_configuration={
            "nlp_engine_name": "spacy",
            "models": [{"lang_code": "en", "model_name": "en_core_web_sm"}],
        }
    ).create_engine()
    return AnalyzerEngine(nlp_engine=engine, supported_languages=["en"])


def detect(analyzer, text: str) -> set[Span]:
    return {
        Span(hit.start, hit.end, hit.entity_type) for hit in analyzer.analyze(text, language="en", entities=ENTITIES)
    }


def redact(text: str, hits: set[Span]) -> str:
    # Mask the union of overlapping detections so no suffix survives an overlap.
    ranges: list[tuple[int, int]] = []
    for hit in sorted(hits):
        if ranges and hit.start < ranges[-1][1]:
            start, end = ranges.pop()
            ranges.append((start, max(end, hit.end)))
        else:
            ranges.append((hit.start, hit.end))
    for start, end in reversed(ranges):
        text = text[:start] + "[REDACTED]" + text[end:]
    return text


def evaluate(analyzer, examples) -> dict:
    counts: dict[str, Counter[str]] = {label: Counter() for label in ENTITIES}
    for example in examples:
        expected = {Span(s.start, s.end, LABELS[s.label]) for s in example.spans if s.label in LABELS}
        found = detect(analyzer, example.text)
        for key, spans in (("tp", expected & found), ("fp", found - expected), ("fn", expected - found)):
            for span in spans:
                counts[span.label][key] += 1
    result = {}
    for label, count in counts.items():
        tp, fp, fn = count["tp"], count["fp"], count["fn"]
        result[label] = {
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "precision": tp / (tp + fp) if tp + fp else None,
            "recall": tp / (tp + fn) if tp + fn else None,
        }
    return result


def run(output: Path) -> dict:
    import spacy.util

    if output.exists() or output.is_symlink():
        raise FileExistsError(output)
    if not spacy.util.is_package("en_core_web_sm"):
        raise RuntimeError("Install en_core_web_sm as documented in the README")
    analyzer = detector()
    splits, rejected = load_corpus()
    metrics = evaluate(analyzer, splits["test"])
    quarantined = []
    with TemporaryDirectory(dir=output.parent) as temp:
        staged = Path(temp) / "result"
        staged.mkdir()
        pdf_pages = extract_pdf(pdf_bytes([PDF_TEXT]))
        slack_messages = extract_slack(
            json.dumps(
                [
                    {"text": SLACK_TEXT, "user": "U123", "ts": "1700000000.000001"},
                ]
            )
        )
        # Include an intentionally textless PDF to exercise the quarantine path.
        from pypdf import PdfWriter

        blank = io.BytesIO()
        writer = PdfWriter()
        writer.add_blank_page(width=612, height=792)
        writer.write(blank)
        try:
            extract_pdf(blank.getvalue())
        except ValueError:
            quarantined.append({"document_id": "pdf-textless", "reason": "no_text_layer"})

        (staged / "redacted.pdf").write_bytes(pdf_bytes([redact(text, detect(analyzer, text)) for text in pdf_pages]))
        (staged / "redacted-slack.json").write_text(
            json.dumps(
                [
                    {"message_index": index, "text": redact(text, detect(analyzer, text))}
                    for index, text in enumerate(slack_messages)
                ],
                indent=2,
            ),
            encoding="utf-8",
        )
        corpus = staged / "synthetic-ner"
        corpus.mkdir()
        for name, examples in splits.items():
            with (corpus / f"{name}.jsonl").open("w", encoding="utf-8") as handle:
                for example in examples:
                    record = {"text": example.text, "spans": [asdict(span) for span in example.spans]}
                    handle.write(json.dumps(record, ensure_ascii=False) + "\n")
        from importlib.resources import files

        (corpus / "LICENSE").write_bytes(files("privacy_toolkit").joinpath("data", "LICENSE").read_bytes())
        manifest = {
            "dataset": {"source": SOURCE, "revision": REVISION, "sha256": SHA256, "license": "MIT"},
            "splits": {name: len(examples) for name, examples in splits.items()},
            "rejected_annotations": rejected,
            "held_out_metrics": metrics,
            "quarantine": quarantined,
        }
        (staged / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        staged.rename(output)
    return manifest
