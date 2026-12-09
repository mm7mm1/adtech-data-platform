# Architecture

## Layers

| Layer | What it holds | How it is written |
|---|---|---|
| `config_*` | Account registry: platform, account id, advertiser, report id, active flag | By analysts, `INSERT`/`UPDATE` |
| `bronze_*` | What each source returned, in an explicit schema: ids as text, dates as `DATE`, `_loaded_at` on every row | Collectors; a rolling window is rewritten, everything older is kept |
| `silver_*` | All platforms in one shape: spend in USD, advertiser from the registry, media-plan line from the campaign name | SQL models, a full rebuild into `_stg_<table>` and a swap |
| `gold_*` | What dashboards read: delivery per plan line and day, pacing, unmapped spend | SQL models, the same way |

### Bronze tables

| Table | Source | Window | Key |
|---|---|---|---|
| `bronze_google_ads_campaign_daily` | Google Ads search, paged | 3 days | account |
| `bronze_meta_campaign_daily` | Meta async insights job, cursor pages | 3 days | account |
| `bronze_tiktok_campaign_daily` | TikTok integrated report, page numbers | 3 days | account |
| `bronze_dv360_io_daily` | DV360 offline report: run, poll, download CSV | 3 days | advertiser |
| `bronze_cm360_conversions_daily` | CM360 report file: run, poll, download CSV | 7 days | advertiser |
| `bronze_sheets_media_plan` | Spreadsheet values | snapshot | - |
| `bronze_fx_rates_daily` | Public FX API, one call per day | 7 days | - |

### Silver and gold models

Run in registry order (`transform/runner.py`, `MODELS`). A model must come after every model it
reads from; `validate_registry()` checks that before each run.

| Model | Reads | Checks |
|---|---|---|
| `silver_fx_rates` | FX bronze | a rate on every calendar day, with weekends carried forward |
| `silver_media_plan` | plan bronze | - |
| `silver_media_daily` | 4 platform tables, registry, FX | spend converts to USD; every account is in the registry |
| `silver_conversions_daily` | CM360 bronze, registry | - |
| `gold_plan_line_daily` | silver media, conversions, plan | - |
| `gold_pacing` | gold daily, plan | every line has a status |
| `gold_unmapped_spend` | silver media, plan | may be empty |

## A day of runs

| Time | Run | Writes |
|---|---|---|
| 07:00 | every collector, normal mode | each one its own window |
| 08:25 | silver and gold | full rebuild |
| 10:30 | account collectors, retry mode | only the accounts not rewritten at 07:00 |
| 11:25 | silver and gold, again | full rebuild, if the retry wrote anything |

`pipeline.run_day()` is that day as one function. `pipeline.simulate()` replays it over a range
of days against the synthetic world.

## Failure semantics

| Situation | Behaviour |
|---|---|
| A call fails with 429, 5xx, a timeout or a failed async job | Retried after 5 s and 30 s |
| A call fails with 403, 400 or another permanent error | No retry; the account is skipped |
| Some accounts fail after their retries | The rest are written. Each skipped account keeps its rows. One ERROR line lists `account: code` for every skipped account |
| Every account fails | `RuntimeError` naming each one; the table is untouched |
| No accounts in the registry | `RuntimeError`; the table is untouched |
| A normal run finds no rows for any account | `RuntimeError`; the table is untouched |
| The media plan has a bad row | `PlanError` listing every bad row by sheet row number; the plan is untouched |
| A rewrite fails midway | The transaction rolls back, so the delete is undone too |
| A row falls outside the window being rewritten | Refused before writing: the row would survive the next delete and double up |
| A silver/gold model fails, comes out empty or breaks a check | The previous table stays; the other models still build; the summary is an ERROR |
| A bronze source has no load today | The model is built on what is there; the summary lists the source as a WARNING |
| A table's newest date falls behind its allowed lag | The freshness watchdog reports it |

## The synthetic world

`sources/synthetic.py` derives everything from a stable hash of `(seed, entity, date)`, so the
same world can be observed on any day and gives the same answer every time. It reproduces the
traits the pipeline exists for:

- Delivery for a day is reported at 82% the next morning, 97% the day after and in full from
  day 3. Conversions take a week to mature.
- Campaigns link to plan lines only through their names, e.g. `NWR_2026Q4_Reach_PL0005`. Some
  test campaigns have no plan id, some names carry a plan id that does not exist, and about a
  quarter of flighted campaigns run a few days past their end date.
- Each advertiser's accounts report in its own currency (USD, EUR, PLN). The FX fixing skips
  weekends.

`sources/fake_apis.py` serves that world in the response shapes of the real APIs, and it can
script faults: `FaultInjector({("meta", account): [error, error, error]})` makes the next three
calls for that account fail, and `Always(error)` makes every call fail.
