# privacy-toolkit

Document redaction, a grouped NER dataset and mailbox de-identification with leakage-checked
train/validation/test splits. It runs locally on generated fixtures and a bundled MIT-licensed
synthetic corpus.

This project shares the repository with `adtech-data-platform` but not its domain: it has its own
packaging, CLI, tests and CI job, and imports nothing from `adtech`. [SEPARATION.md](SEPARATION.md)
explains why it is kept apart and how it can move to its own repository.

```bash
pip install -e 'privacy-toolkit[dev]'     # from the repository root
pytest privacy-toolkit/tests             # the end-to-end CLI tests skip without the nlp extra
```

## Document privacy and NER dataset demo

Install the optional privacy dependencies and English spaCy model once:

```bash
pip install -e 'privacy-toolkit[nlp,dev]'
pip install https://github.com/explosion/spacy-models/releases/download/en_core_web_sm-3.8.0/en_core_web_sm-3.8.0-py3-none-any.whl
```

Run locally against bundled fixtures with a new output directory:

```bash
privacy-toolkit redact-demo --output privacy-demo-output
```

The demo extracts text from a generated PDF and a Slack export array. Local Presidio recognizers
detect names, emails and phone numbers. The demo rebuilds a text-only PDF from scrubbed text and
writes scrubbed Slack messages to JSON. Source PDF metadata, Slack user IDs and timestamps are
discarded. The textless PDF fixture goes to quarantine. OCR and layout preservation are outside
this demo, along with Slack attachments, custom fields and other PII categories.

The separately sourced [PII-synthetic_dataset][ots] by Nandan Manjunatha is bundled under its
[MIT license][ots-license], with the original notice. The upstream card reports synthetic or
anonymized data. The demo verifies the bundled file's SHA-256, converts entity strings to
end-exclusive character offsets and rejects ambiguous, missing or overlapping annotations.
It groups normalized exact matches, rows sharing normalized annotated values, and masked templates
with token trigram Jaccard similarity of at least 0.8 into connected components before assigning
train, validation and test. The nominal ratio is 80/10/10 and group integrity takes precedence.
This checks observable overlap. Upstream subject IDs and template family IDs are unavailable.

The `synthetic-ner/` directory contains the labeled source text and must be treated separately from
the scrubbed document exports. The manifest reports the source revision, checksum, rejected rows,
split counts, quarantine and strict span-level precision and recall on the held-out split for the
three supported labels. Results characterize this small English sample and are unsuitable as a
production privacy release gate.

[ots]: https://github.com/Nannigalaxy/PII-synthetic_dataset/tree/e776265d92426ab9ef11f7bea3b9989addc39b63
[ots-license]: https://github.com/Nannigalaxy/PII-synthetic_dataset/blob/e776265d92426ab9ef11f7bea3b9989addc39b63/LICENSE

## Mailbox de-identification and leakage-checked splits

```bash
openssl rand -hex 32 > pseudo.key      # keep it outside the repository
privacy-toolkit emails --output mail-corpus --key-file pseudo.key
```

The command generates an Enron-style maildir export of a fictional company: 753 files, because
every message sits in the sender's sent folder and in each recipient's inbox, replies that quote
the whole thread, broadcast mail, automated notifications, an HTML-only newsletter and a stray
`desktop.ini`. It turns the export into a de-identified train/validation/test corpus:

1. **Intake.** One record per Message-ID (493 copies dropped). Quoted replies, Outlook and Gmail
   style, are stripped. Unreadable files are quarantined and listed by hash, because mailbox paths
   name their owners.
2. **Detection.** Presidio (spaCy NER plus the email and phone recognizers) and a deny list of
   everyone named in the headers, longest name first.
3. **Pseudonymization.** HMAC-SHA256 with a key read from a file. A person, an address or a phone
   number gets the same token in every message and every run (`<PERSON_5b3ffdfe9b1c>`, with
   `(202) 555-0143` and `+1 202-555-0143` as one number), and "Thanks, Alice" links to Alice
   Johnson. A plain hash would not do: anyone can hash a staff list and match it. Message ids are
   keyed hashes too, and send times are generalized to the month.
4. **Gate.** If any name or address from the headers survives in a subject or a body, the run
   fails and writes nothing.
5. **Dedup and grouping.** Exact duplicates are dropped. Near-duplicates are found with MinHash
   and LSH banding (3-word shingles, Jaccard 0.8, every candidate verified exactly). A thread and
   its near-duplicates form one group.
6. **Split.** By a hash of the group, so a group keeps its split when the corpus is rebuilt with
   more data.
7. **Audit.** Every cross-split pair is compared exactly, without the LSH that built the split, for
   the grouped split and for a naive random split of messages.

The generator records every identifier it writes into a message's own text (1,095 spans), so
detection is scored against ground truth rather than against itself:

| From `manifest.json` | |
|---|---|
| Emails and phone numbers removed | 114 of 114 and 178 of 178 |
| Person names removed, NER only | 57.5% (462 of 803) |
| Person names removed, NER and the header directory | 93.8% (753 of 803). All 50 misses are people outside the company, 42 of them a bare first name |
| Over-redacted spans | 4 ("Agenda") |
| Naive message split | 30 threads on both sides, 17 near-duplicate pairs across splits (11 identical), 6 of 52 evaluation records with a twin in another split |
| Grouped split | 0 threads on both sides, 0 near-duplicate pairs |
| Test-set people who also appear in train | 90-100%, depending on the key |

What this does not show. A 94% name recall is not a release gate: the misses are outside people
the small spaCy model does not tag, and the next steps would be a transformer NER model, a
reviewed sample and a recall threshold that fails the run. The split is clean of shared text and
threads, yet nine in ten test-set people or more also appear in train: one company's mail cannot give a
test set of unseen people, which needs people held out on purpose or another source. The audit is
quadratic by design; at scale it runs on a sample, and Spark's `MinHashLSH` or `datasketch` take
over from the pure-Python LSH. With 80 threads the 80/10/10 split is nominal, and a key that leaves
a split empty fails the run.

## Decisions

### 1. Keyed pseudonyms instead of redaction

**Context.** A corpus where every name reads `[REDACTED]` loses who wrote to whom and who is
mentioned again, which is what a model trained on mail needs. A plain hash keeps that, but anyone
with a staff list can hash it and match the tokens.

**Decision.** Identifiers become HMAC-SHA256 tokens under a key read from a file, after
normalization, so formatting variants of one phone number or name share a token. A bare first
name takes the token of the only header name it matches. The key is never logged; without a key
file each run gets its own.

**Cost.** For the key holder the output is still personal data under GDPR. A collision of 48-bit
tokens merges two identities, with odds of about 0.2% across a million distinct values.

### 2. Split by group, audit without the grouping code

**Context.** A random split of messages puts replies of one thread, broadcast copies and
notifications on both sides of the split, and the test score measures memory.

**Decision.** A thread and its near-duplicates (MinHash and LSH, Jaccard 0.8) form one group. The
split is a hash of the group, so a group never changes sides when the corpus grows. A separate
audit compares every cross-split pair exactly and does not reuse LSH, so it also checks that LSH
missed nothing.

**Cost.** Ratios are nominal on a small corpus, and a split that ends up empty fails the run. The
exact audit is quadratic and runs on a sample at scale.

