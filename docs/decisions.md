# Decisions

Short records of the choices that shape the pipeline: the context, the decision, and its cost.

## 1. Rewrite a rolling window, never append

**Context.** Ad platforms keep updating the last days: late impressions, fraud filtering,
conversions attributed days after the click. An append-only load keeps the first, lowest number
for good.

**Decision.** Each run deletes and reinserts a window of the most recent complete days in one
transaction. The window is 3 days for delivery, 7 for conversions and FX. Older rows are never
touched, so history accumulates.

**Cost.** Each run refetches days it already has. That is cheap next to a dashboard that is
quietly 18% short on yesterday.

## 2. Skip a failed account; do not clear it

**Context.** One account losing access, or one rate-limited call, used to fail the whole run.
Worse, a run that wrote the window without that account deleted its rows.

**Decision.** An account that fails after its retries is left out of both the pool and the write
scope, so it keeps its previous rows. The run writes the rest and logs one ERROR line naming
every skipped account with its status code.

**Cost.** The skipped account's numbers stay a day old until the retry run. Dashboards show a
slightly stale number instead of a hole.

## 3. A stateless retry run

**Context.** Whatever the morning skipped should be filled in before people read the
dashboards, without a second full run and without a queue to maintain.

**Decision.** The retry run computes its own scope from the table: the accounts with rows in the
window whose `_loaded_at` is not today. It refetches only those and writes only those.

**Cost.** An account with no rows in the window at all is not retried. The next morning's run
pulls its whole window anyway.

## 4. Fail loudly when there is nothing trustworthy to write

**Context.** A platform outage can look like an empty answer. Writing it would delete the
window, and the dashboards would show zero spend without any alert.

**Decision.** The run raises and writes nothing when the registry is empty, when every account
failed, or when a normal run got no rows from any account. A media plan with any bad row fails
whole, with every bad row listed.

**Cost.** A genuinely quiet day with no delivery on any account needs a manual run. It has not
happened.

## 5. Stage, check and swap every model

**Context.** A model that fails halfway, or one that builds without error but wrong, replaces a
good table with a broken one.

**Decision.** Each model is built into `_stg_<table>`. It must be non-empty unless empty is a
valid result, and it must pass its checks. Only then does it replace the table, in one
statement.

**Cost.** Checks are SQL conditions written per model. A check that is too weak lets a bad build
through.

## 6. Build on stale sources; alert on lag separately

**Context.** If every silver build waited for all of its sources, one late platform would freeze
every dashboard.

**Decision.** Silver and gold are built on whatever bronze holds, and the late sources are named
in the summary as a WARNING. A separate watchdog compares each table's newest *data* date with
its allowed lag and alerts when it falls behind.

**Cost.** For a while a dashboard can mix today's numbers from one platform with yesterday's from
another. The watchdog bounds how long that lasts.

## 7. Configuration in the warehouse

**Context.** Account lists in code meant a deploy for every new client account, and the people
who knew about the change were not the people who could deploy.

**Decision.** The account registry is a table. Collectors read it at the start of each run.

**Cost.** Changes to the registry bypass code review. Warehouse time travel and the `_loaded_at`
column are the audit trail.

## 8. Tests without credentials or network

**Context.** Tests that needed real API credentials did not run in CI, and so did not run at all.

**Decision.** The parsers, the write contract, the failure semantics and the SQL models are
tested against an in-memory warehouse and a deterministic world with scripted faults. The whole
suite runs in seconds.

**Cost.** A change in a real API's shape is caught by the production run, not by the tests. The
parsers fail on a missing column instead of loading wrong data, so the run that catches it does
not write anything bad.

## 9. Keyed pseudonyms instead of redaction

**Context.** A corpus where every name reads `[REDACTED]` loses who wrote to whom and who is
mentioned again, which is what a model trained on mail needs. A plain hash keeps that, but anyone
with a staff list can hash it and match the tokens.

**Decision.** Identifiers become HMAC-SHA256 tokens under a key read from a file, after
normalization, so formatting variants of one phone number or name share a token. A bare first
name takes the token of the only header name it matches. The key is never logged; without a key
file each run gets its own.

**Cost.** For the key holder the output is still personal data under GDPR. A collision of 48-bit
tokens merges two identities, with odds of about 0.2% across a million distinct values.

## 10. Split by group, audit without the grouping code

**Context.** A random split of messages puts replies of one thread, broadcast copies and
notifications on both sides of the split, and the test score measures memory.

**Decision.** A thread and its near-duplicates (MinHash and LSH, Jaccard 0.8) form one group. The
split is a hash of the group, so a group never changes sides when the corpus grows. A separate
audit compares every cross-split pair exactly and does not reuse LSH, so it also checks that LSH
missed nothing.

**Cost.** Ratios are nominal on a small corpus, and a split that ends up empty fails the run. The
exact audit is quadratic and runs on a sample at scale.

