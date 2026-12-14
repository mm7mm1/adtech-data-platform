# Migration case study

This page keeps three things apart: what is known about the production migration, what this
repository reconstructs to show the technique, and what I would recommend for a migration like it.
Nothing in the second or third part is a claim about how the original migration was run.

## 1. Historical facts

These are the facts about the original system that this repository states, and nothing more:

- The reporting platform was migrated off a legacy GCP project while the client dashboards kept
  running.
- Old and new pipelines ran side by side.
- About 90 bronze table pairs were reconciled table by table before the cut-over.
- I was responsible for the migration, as for the architecture, the collectors, the silver and gold
  models, CI/CD and monitoring.
- After the migration the platform had 45 Cloud Functions (Gen2) and 8 Cloud Run jobs run by 71
  Cloud Scheduler jobs, and BigQuery held 121 bronze, 13 silver and 16 gold tables, about 2.4 billion
  rows and 590 GiB (December 2026).

The legacy schemas, the reconciliation queries, the tolerances, the duration of the parallel run and
the cut-over steps are not described here, because they are not public and are not reconstructed
from memory.

## 2. The reconstruction: `adtech migration-demo`

The demo builds a legacy warehouse from the same synthetic world in different shapes, seeds known
defects into it, and reconciles it against the new warehouse with the engine in
[`adtech/migration/`](../adtech/migration).

```bash
adtech migration-demo                      # seeded defects: exits 3, cut-over not ready
adtech migration-demo --clean              # no defects: exits 0, ready
adtech migration-demo --report recon.json  # also writes the full report as JSON
```

```mermaid
flowchart LR
    world[Synthetic world] --> new[(New warehouse:<br/>bronze tables)]
    world --> legacy[(Legacy warehouse:<br/>other names, ids, units)]
    defects[Seeded defects] --> legacy
    pairs[pairs.toml:<br/>keys, column mapping,<br/>tolerances, criticality] --> recon
    new --> recon[Reconcile each pair]
    legacy --> recon
    recon --> report[Per-pair report]
    report --> gate{Cut-over criteria}
    gate -->|all critical pairs pass| ready[READY]
    gate -->|any blocker| blocked[NOT READY, exit 3]
```

### The legacy side

`adtech/migration/legacy.py` attaches an in-memory `legacy` catalog and fills it from the new
bronze tables in the shapes an older pipeline would plausibly have used: Google Ads cost in micros
under `cost_micros`, Meta account ids with the `act_` prefix, other table and column names. The
mapping back is configuration, not code: [`pairs.toml`](../adtech/migration/pairs.toml) gives, for
each pair, the keys, `new column = legacy SQL expression` for every column, the measures and their
tolerances, and whether the pair is critical for the cut-over.

### What is compared, per pair

| Check | How |
|---|---|
| Row counts | Per side, and per date |
| Date coverage | Dates present on both sides; a critical pair needs at least `min_dates` (7) |
| Duplicate keys | Keys that occur more than once on either side |
| Missing and extra keys | A full outer join on the keys: in legacy only, in new only |
| Business measures | Per key, `abs(legacy - new) > max(abs_tolerance, rel_tolerance * abs(legacy))` is a difference; smaller ones are counted as "within tolerance" |
| Daily drift | Per date and measure, the totals may differ by at most `max_daily_drift_pct` (0.1%) |

A pair is `PASS`, `WARN` (a problem on a non-critical pair) or `FAIL`. The cut-over is ready only
when no critical pair fails.

### The seeded defects and what the demo finds

| Pair | Seeded defect | Found as |
|---|---|---|
| Google Ads | one account's day deleted from the new table | 1 key missing from the new table, daily drift on that date: FAIL |
| Meta | one legacy day loaded twice | 12 duplicate keys in legacy, impressions and spend differ, drift: FAIL |
| TikTok | legacy holds 82% of the last day's spend (an unrestated day) | 13 keys differ in spend beyond tolerance, drift: FAIL |
| DV360 | legacy revenue off by 0.004 everywhere | 133 differences, all within tolerance: PASS |
| CM360 | none | PASS |
| FX rates | legacy carries GBP, which the new pipeline does not collect | 10 keys missing, non-critical: WARN |

Output of `adtech migration-demo`, abridged:

```
pair                       critical  legacy rows  new rows  dates  missing  extra  dup keys  differ  within tol.  status
google_ads_campaign_daily  yes               121       120     14        1      0         0       0            0  FAIL
meta_campaign_daily        yes               178       166     14        0      0        12      24            0  FAIL
tiktok_campaign_daily      yes               182       182     14        0      0         0      13            0  FAIL
dv360_io_daily             yes               133       133     14        0      0         0       0          133  PASS
cm360_conversions_daily    yes               349       349     14        0      0         0       0            0  PASS
fx_rates_daily             no                 40        30     10       10      0         0       0            0  WARN

Cut-over: NOT READY
  blocker: google_ads_campaign_daily: 1 keys missing from the new table
  blocker: meta_campaign_daily: 12 duplicate keys in legacy
  blocker: tiktok_campaign_daily: 13 keys differ in spend beyond tolerance
  ...
  warning: fx_rates_daily (non-critical): 10 keys missing from the new table
```

Each comparison is SQL over the two catalogs, so it carries over to BigQuery with the two
projects' tables. [`sql/bigquery/reconcile_pair.sql`](../sql/bigquery/reconcile_pair.sql) is a
simplified BigQuery form for one pair: keys, legacy duplicates and measures with an absolute
tolerance, without the relative tolerance or the daily drift. Scenario 8 in `adtech scenarios` and `tests/test_migration.py` check that
every seeded defect is found and that the clean copy is ready.

### Cut-over criteria in the demo

1. Every critical pair is `PASS`: no missing or extra keys, no duplicate keys, no measure difference
   beyond tolerance, no day whose totals drift more than 0.1%.
2. Every critical pair is compared over at least 7 dates.
3. Non-critical pairs may warn; their warnings are listed in the report.

These numbers are the demo's configuration, not the production thresholds.

## 3. Recommendations for a migration like this

General practice, not a description of the original migration:

- Freeze the mapping as configuration and review it like code; most "differences" in a first run
  are mapping errors, not data errors.
- Compare at three grains: totals per day (cheap, catches gaps), keys (catches what is missing or
  doubled), measures per key (catches what is wrong). A day total can match while keys disagree.
- Decide tolerances per measure before the first run, and count the differences within tolerance:
  a tolerance that absorbs thousands of rows is hiding a systematic offset.
- Reconcile over a window that includes restated days and at least one full conversion window, so
  late data has settled on both sides.
- Treat duplicates in the legacy side as a finding, not noise: they are often the reason the new
  numbers are "lower".
- Cut over consumers one at a time behind views, keep the legacy pipeline running read-only for a
  fixed period, and keep the reconciliation running after the cut-over until that period ends.
- Keep the reconciliation report as an artefact of the decision: which pairs, which dates, which
  tolerances, who accepted each warning.

## Interview walkthrough, in five steps

1. **Situation.** A reporting platform on a legacy GCP project had to move without a dashboard
   outage; old and new pipelines ran side by side.
2. **Approach.** Reconcile every bronze pair (about 90 in production) before cut-over, table by
   table, rather than comparing dashboards.
3. **Technique (reconstructed here).** Mapping in configuration; counts per date, duplicate keys,
   missing and extra keys, per-key measures with explicit tolerances, daily drift; critical vs
   non-critical pairs; a cut-over gate that fails loudly.
4. **What the demo shows.** Seeded defects of each kind are all caught, a float-noise offset passes
   inside tolerance, a non-critical difference only warns, a clean copy is ready.
5. **What I would add.** Consumer-by-consumer cut-over behind views, a fixed read-only period for the
   legacy pipeline, and the report kept as the record of the decision.
