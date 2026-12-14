# adtech-data-platform

A bronze / silver / gold reporting pipeline for paid media. It has collectors for Google Ads, Meta,
TikTok, DV360 and CM360, reads the media plan from a spreadsheet and daily FX rates from a public
API, builds SQL models for pacing and data quality, and runs a freshness watchdog. It runs
locally in seconds on a synthetic ad-tech world and needs no credentials.

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
adtech demo      # replays three months of scheduled runs (~3 s)
pytest           # 76 tests; without the privacy extra 74 run (~7 s)
ruff check . && ruff format --check .   # lint and format, also in CI
mypy             # type check, also in CI
```

## Case study: the production system behind it

I designed and built the reporting data platform of a media agency. I also migrated it off a
legacy GCP project while the client dashboards kept running. That code belongs to the agency, so
this repository is a from-scratch reimplementation of the architecture: it contains no production
code, data or identifiers. Every advertiser, account and number here is synthetic.

| | Production |
|---|---|
| Deployable units | 45 Cloud Functions (Gen2) and 8 Cloud Run jobs, run by 71 Cloud Scheduler jobs |
| Sources | Google Ads, DV360, CM360, Meta, TikTok, a regional ad network, Google Sheets, public APIs |
| Warehouse | BigQuery: 121 bronze tables, 13 silver, 16 gold, 50+ SQL models |
| Data volume | ~2.4 billion rows and ~590 GiB across the layers (December 2026). Bronze alone holds ~1 billion rows (230 GiB), and the largest table holds ~350 million |
| Code | ~43k lines of Python, ~9k lines of SQL, 80+ test modules |
| Delivery | 680+ commits and 155 merged pull requests in five months. CI runs the tests and a secret scan, and deploys only the packages a change reaches |
| Migration | Old and new pipelines ran side by side, with a table-by-table reconciliation of ~90 bronze pairs before the cut-over |
| Consumers | Looker Studio dashboards for clients and planners, Google Sheets, a chat alert bot |

I was responsible for the architecture, every collector, the silver and gold models, CI/CD,
monitoring and the migration.

## What this repository shows

```mermaid
flowchart LR
    subgraph sources[Sources]
        ga[Google Ads]
        meta[Meta]
        tt[TikTok]
        dv[DV360]
        cm[CM360]
        sheet[Media plan sheet]
        fx[FX API]
    end
    subgraph bronze[Bronze: raw, accumulating]
        b1[(one table per source)]
    end
    subgraph silver[Silver: one shape, USD, plan line]
        s1[(media_daily)]
        s2[(conversions_daily)]
        s3[(media_plan, fx_rates)]
    end
    subgraph gold[Gold: what people read]
        g1[(plan_line_daily)]
        g2[(pacing)]
        g3[(unmapped_spend)]
    end
    sources -->|collectors, 07:00 + retry 10:30| bronze
    bronze -->|SQL models, staged and swapped| silver --> gold
    gold --> dash[Dashboards]
    watch[Freshness watchdog] -.-> bronze
```

The design decisions are the part worth reading. Each one came from a real failure mode:

1. **Platforms restate the last days, so every run rewrites a rolling window.** The run deletes and
   reinserts the window in one transaction, so history outside the window is never touched
   ([`warehouse.replace_window`](adtech/warehouse.py)). Delivery uses 3 days and CM360 conversions
   use 7, because view-through conversions keep arriving for a week.
2. **A failed account is skipped, not cleared.** It stays out of the write scope and keeps
   yesterday's rows, and the run goes on with the other accounts. One ERROR line names every
   skipped account and its cause, e.g. `skipped: 9266...: 2` ([`collectors/base.py`](adtech/collectors/base.py)).
3. **The retry run is stateless.** At 10:30 it refetches only the accounts whose rows were not
   rewritten today. It reads that from `_loaded_at` in the table itself, so no state is kept
   between runs ([`warehouse.stale_keys`](adtech/warehouse.py)).
4. **A failure is loud, and the table stays untouched.** A run fails with no write when no
   accounts are configured, when every account failed, or when a normal run found no rows at all.
   A half-read media plan fails whole and lists the bad rows.
5. **Transient and permanent errors are told apart.** A 429, a 5xx or a failed async job is
   retried with a pause. A 403 is reported at once, since a retry would only delay the alert
   ([`errors.py`](adtech/errors.py)).
6. **Builds are staged, checked and swapped.** Each model is built into `_stg_<table>`, has to be
   non-empty and pass its checks (spend converts to USD, every account is in the registry), and
   only then replaces the table. A failed model leaves yesterday's table in place
   ([`transform/runner.py`](adtech/transform/runner.py)).
7. **A stale source is a warning, not a blocker.** Silver is built on what bronze has. The
   freshness watchdog alerts once a table falls behind by its *data date*, not by its load time.
8. **Configuration lives in the warehouse.** The account registry is a table, so adding or
   pausing an account is an `INSERT`/`UPDATE` and needs no deploy.
9. **Platform quirks are handled at the edge.** Each parser is unit-tested against them:
   - Google Ads sends cost in micros and omits zero metrics.
   - Meta reports one purchase under several action types, and its account ids need an `act_` prefix.
   - TikTok returns errors inside an HTTP 200.
   - DV360 and CM360 wrap their CSV data in preambles, totals rows and footers.
   - The spreadsheet API drops trailing empty cells.
10. **Every dollar is accounted for.** `gold_unmapped_spend` lists the spend no plan line covers:
    campaigns named off-convention, plan-line typos, and delivery after the flight ended. A test
    checks that the planned spend plus the unmapped spend equals the total spend.

## Demo

`adtech demo` replays the daily schedule from the first day of the synthetic world. On the last
morning one Meta account keeps failing through its retries and TikTok rate-limits once:

```
WARNING adtech.errors: tiktok 3709192191522381366 failed (40100), retrying in 5 s
ERROR   adtech.collectors.base: meta: skipped accounts keep their previous rows until the retry run; skipped: 926655215752976: 2
INFO    adtech.transform.runner: built 7 tables
INFO    adtech.collectors.base: google_ads [retry]: nothing stale in 2026-11-28..2026-11-30
INFO    adtech.collectors.base: meta [retry] 2026-11-28..2026-11-30: 1 accounts, 9 rows
INFO    adtech.transform.runner: built 7 tables

line    advertiser        platform    objective    budget $  spent $  expected $  index   CPA $  status
PL0012  Bluepeak Telecom  dv360       Video          20,000   20,230      19,000   1.06   92.80  on track
PL0022  Corsa Motors      dv360       AlwaysOn       15,000    9,378      11,189   0.84  721.36  under
...
reason                             campaigns   spend $
plan line not in the media plan            2  6,101.78
delivered outside the flight               6  4,910.17
no plan line in the campaign name          3  1,470.43
```

You can also run single steps against the same warehouse: `adtech collect --mode retry`,
`adtech build --tables gold_pacing`, `adtech freshness`, `adtech report`. Add `--json-logs` to get
log lines in the shape Cloud Logging parses.

## Layout

```
adtech/
  collectors/        one module per source; base.py holds the shared run loop and failure semantics
  sources/           synthetic.py: the deterministic world; fake_apis.py: APIs with their real quirks
  transform/         runner.py and sql/<model>.sql, one file per silver or gold table
  monitoring/        freshness watchdog
  warehouse.py       the bronze write contract (windowed rewrite, scoped writes, atomic swap)
  pipeline.py        the daily schedule as functions; cli.py on top of it
  privacy/           a separate demo, not part of the pipeline: document redaction, the NER
                     corpus, and mailbox de-identification: email_intake (maildir intake),
                     pseudo (keyed tokens), dedup (MinHash/LSH, leakage audit), emails_demo
tests/               hermetic: in-memory DuckDB, no network, no credentials
docs/                architecture.md, decisions.md
```

## Here vs. production

| This repository | Production |
|---|---|
| DuckDB | BigQuery: DML transactions, tables partitioned by day and clustered by account |
| `fake_apis.py` | Official SDKs and REST APIs, with credentials mounted as secrets and read inside the handler |
| `adtech collect` / `adtech build` | One Cloud Function or Cloud Run job per collector; Cloud Scheduler for 07:00, 08:25, 10:30 and 11:25 |
| JSON log lines | Cloud Logging, then an ERROR log sink, Pub/Sub and an alert bot that posts to the team chat |
| `config_platform_accounts` | A config dataset in BigQuery with the account, report and freshness registries |
| GitHub Actions: tests + demo | GitHub Actions: tests, secret scan, and a deploy of each package whose code or shared imports changed |

More detail is in [docs/architecture.md](docs/architecture.md) and
[docs/decisions.md](docs/decisions.md).

## Document privacy and NER dataset demo

Install the optional privacy dependencies and English spaCy model once:

```bash
pip install -e '.[privacy,dev]'
pip install https://github.com/explosion/spacy-models/releases/download/en_core_web_sm-3.8.0/en_core_web_sm-3.8.0-py3-none-any.whl
```

Run locally against bundled fixtures with a new output directory:

```bash
adtech privacy-demo --output privacy-demo-output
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
adtech privacy-emails --output mail-corpus --key-file pseudo.key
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
