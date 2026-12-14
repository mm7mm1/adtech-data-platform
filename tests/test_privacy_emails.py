import json
import re

import pytest

from adtech.privacy.corpus import Span
from adtech.privacy.dedup import jaccard, near_duplicates, shingles
from adtech.privacy.email_intake import load_mailbox, mailbox, parse
from adtech.privacy.emails_demo import (
    check_residuals,
    curate,
    deidentify,
    deny_list,
    directory,
    score,
)
from adtech.privacy.pseudo import Pseudonymizer, first_name_aliases, pseudonymize

KEY = b"k" * 32


@pytest.fixture(scope="module")
def box():
    return mailbox(seed=5)


@pytest.fixture(scope="module")
def intake(box, tmp_path_factory):
    root = tmp_path_factory.mktemp("maildir")
    for name, raw in box.files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_bytes(raw)
    return load_mailbox(root)


def oracle(people):
    """A detector that knows every generated person, to test everything after detection."""
    names = sorted({v for p in people for v in (p.name, p.first, p.first.lower())}, key=len, reverse=True)
    patterns = [
        ("PERSON", re.compile(r"(?<!\w)(?:" + "|".join(map(re.escape, names)) + r")(?!\w)")),
        ("EMAIL_ADDRESS", re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")),
        ("PHONE_NUMBER", re.compile(r"(?:\+1 )?(?:\(202\) |202[-.])555[-.]\d{4}")),
    ]
    return lambda text: {Span(m.start(), m.end(), label) for label, p in patterns for m in p.finditer(text)}


@pytest.fixture(scope="module")
def records(box, intake):
    messages, _ = intake
    people = directory(messages)
    pseudo = Pseudonymizer(KEY, first_name_aliases(name for name, _ in people if name))
    return deidentify(messages, oracle(box.people), pseudo)


def test_mailbox_is_deterministic_with_a_copy_per_mailbox(box):
    assert mailbox(seed=5).files == box.files
    reply = next(raw for raw in box.files.values() if b"In-Reply-To" in raw)
    copies = [name for name, raw in box.files.items() if raw == reply]
    assert len(copies) >= 2
    assert sum("/sent_items/" in name for name in copies) == 1


def test_intake_keeps_one_message_per_id_and_hashes_quarantined_files(box, intake):
    messages, stats = intake
    assert stats["unique_messages"] == len(messages) == box.messages - 1
    assert stats["files"] == len(box.files)
    assert stats["duplicate_copies"] == stats["files"] - len(messages) - len(stats["quarantine"])
    assert sorted(q["reason"] for q in stats["quarantine"]) == ["missing_headers", "no_plain_text_part"]
    assert all(set(q) == {"sha256", "reason"} for q in stats["quarantine"])


def test_replies_lose_quotes_and_keep_their_thread(intake):
    messages, _ = intake
    replies = [m for m in messages if m.subject.startswith("RE: ")]
    assert replies
    roots = {m.message_id for m in messages}
    for m in replies:
        assert "Original Message" not in m.body and "wrote:" not in m.body
        assert not any(line.startswith(">") for line in m.body.splitlines())
        assert m.thread_id in roots and m.thread_id != m.message_id


def test_every_generated_identifier_is_in_the_stripped_body(box, intake):
    messages, _ = intake
    for m in messages:
        for _, surface in box.truth[m.message_id]:
            assert re.search(rf"(?<!\w){re.escape(surface)}(?!\w)", m.body), surface


def test_parse_reads_cc_recipients(box):
    raw = next(raw for raw in box.files.values() if b"\nCc:" in raw)
    assert len(parse(raw).recipients) >= 2


def test_pseudonyms_are_consistent_keyed_and_linked():
    pseudo = Pseudonymizer(KEY, first_name_aliases(["Alice Johnson", "Alice Novak", "Robert Okafor"]))
    assert pseudo.token("PHONE_NUMBER", "+1 202-555-0143") == pseudo.token("PHONE_NUMBER", "(202) 555-0143")
    assert pseudo.token("PERSON", "robert") == pseudo.token("PERSON", "Robert  Okafor")
    # Two Alices: a bare first name stays its own token.
    assert pseudo.token("PERSON", "Alice") not in {pseudo.token("PERSON", "Alice Johnson"),
                                                   pseudo.token("PERSON", "Alice Novak")}
    assert Pseudonymizer(b"x" * 32).token("PERSON", "Robert Okafor") != pseudo.token("PERSON", "Robert Okafor")
    assert pseudo.token("EMAIL_ADDRESS", "A@B.COM").startswith("<EMAIL_")
    assert "k" * 32 not in repr(pseudo)
    with pytest.raises(ValueError):
        Pseudonymizer(b"short")


def test_overlapping_detections_become_one_token():
    pseudo = Pseudonymizer(KEY)
    text = "Write to alice.johnson@example.com today"
    hits = {Span(9, 34, "EMAIL_ADDRESS"), Span(9, 22, "PERSON")}
    assert pseudonymize(text, hits, pseudo.token) == (
        f"Write to {pseudo.token('EMAIL_ADDRESS', 'alice.johnson@example.com')} today")


def test_lsh_finds_every_pair_that_brute_force_finds(records):
    texts = [r.text for r in records[0]]
    sets = [shingles(t) for t in texts]
    brute = {(i, j) for i in range(len(texts)) for j in range(i + 1, len(texts))
             if jaccard(sets[i], sets[j]) >= 0.8}
    assert brute
    assert {(i, j) for i, j, _ in near_duplicates(texts)} == brute


def test_grouped_split_leaks_nothing_that_a_naive_split_leaks(records):
    splits, report = curate(records[0])
    naive, grouped = report["leakage"]["naive_message_split"], report["leakage"]["grouped_split"]
    assert naive["near_duplicate_pairs_across_splits"] > 0 and naive["threads_spanning_splits"] > 0
    assert grouped["near_duplicate_pairs_across_splits"] == grouped["threads_spanning_splits"] == 0
    assert report["exact_duplicates_dropped"] == 5
    assert sum(report["splits"].values()) == len(records[0]) - 5
    assert curate(records[0])[0] == splits


def test_scoring_against_generated_truth(box, intake, records):
    messages, _ = intake
    perfect = score(messages, box.truth, records[1])
    assert all(perfect[label]["removal_recall"] == 1.0 for label in ("PERSON", "EMAIL_ADDRESS", "PHONE_NUMBER"))
    blind = score(messages, box.truth, {m.message_id: set() for m in messages})
    assert blind["PERSON"]["removal_recall"] == 0.0


def test_a_surviving_header_identity_fails_the_run(box, intake):
    messages, _ = intake
    people = directory(messages)
    emails_only = oracle([])  # finds addresses and phones, no names
    leaky, _ = deidentify(messages, emails_only, Pseudonymizer(KEY))
    with pytest.raises(RuntimeError, match="nothing was written"):
        check_residuals(leaky, people)
    clean, _ = deidentify(messages, oracle(box.people), Pseudonymizer(KEY))
    check_residuals(clean, people)


def test_deny_list_puts_full_names_before_first_names():
    names = deny_list([("Alice Johnson", "a@example.com"), ("", "noreply@example.com")])
    assert names == ["Alice Johnson", "Alice"]


def test_real_cli_writes_a_stable_corpus(tmp_path):
    pytest.importorskip("en_core_web_sm")
    pytest.importorskip("presidio_analyzer")
    from adtech.cli import main

    key = tmp_path / "key"
    key.write_bytes(b"0123456789abcdef0123456789abcdef")
    first, second = tmp_path / "a", tmp_path / "b"
    assert main(["privacy-emails", "--output", str(first), "--key-file", str(key)]) == 0
    assert main(["privacy-emails", "--output", str(second), "--key-file", str(key)]) == 0
    manifest = json.loads((first / "manifest.json").read_text())
    assert manifest["residual_header_identities"] == 0
    assert manifest["leakage"]["grouped_split"]["near_duplicate_pairs_across_splits"] == 0
    with_directory = manifest["detection"]["ner_and_header_directory"]["PERSON"]["removal_recall"]
    assert with_directory > manifest["detection"]["ner_only"]["PERSON"]["removal_recall"]
    for name in ("train", "validation", "test"):
        assert (first / f"{name}.jsonl").read_bytes() == (second / f"{name}.jsonl").read_bytes()
    assert main(["privacy-emails", "--output", str(first)]) == 2
