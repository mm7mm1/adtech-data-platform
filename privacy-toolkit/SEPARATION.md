# Separating the privacy toolkit

## Why it is apart

`adtech-data-platform` is a reporting pipeline for paid media: collectors, a BigQuery-style
warehouse, SQL models, migration reconciliation and operations. This toolkit redacts documents,
builds an NER dataset and de-identifies a mailbox. It reads no warehouse table, shares no code and
serves a different audience. Inside the `adtech` package it made the platform harder to read, and
its optional NLP dependencies (spaCy, Presidio, PDF tooling) leaked into the platform's packaging
and type-check configuration.

## What was done in this repository

- `adtech/privacy/` moved to `privacy-toolkit/privacy_toolkit/` with `git mv`, so `git log --follow`
  still shows each file's history.
- Its tests moved to `privacy-toolkit/tests/`; nothing was deleted and every test still runs, in a
  CI job of its own.
- Its CLI commands moved from `adtech privacy-demo` / `adtech privacy-emails` to
  `privacy-toolkit redact-demo` / `privacy-toolkit emails`.
- Its README sections and decision records moved to `privacy-toolkit/README.md`.
- The platform's `pyproject.toml` lost the `privacy` extra and its mypy overrides.

## Moving it to its own repository (needs the owner's approval)

Nothing below has been run. It creates a new repository with only this directory's history and
does not rewrite the history of this one.

```bash
git clone --no-local . ../privacy-toolkit-split
cd ../privacy-toolkit-split
# git-filter-repo keeps the commits that touched these paths, from before and after the move,
# and maps both layouts onto the new repository's root.
git filter-repo \
  --path adtech/privacy/ --path tests/test_privacy_demo.py --path tests/test_privacy_emails.py \
  --path privacy-toolkit/ \
  --path-rename adtech/privacy/:privacy_toolkit/ \
  --path-rename tests/test_privacy_demo.py:tests/test_demo.py \
  --path-rename tests/test_privacy_emails.py:tests/test_emails.py \
  --path-rename privacy-toolkit/:
```

After the new repository is published, this directory and its CI job can be removed from
`adtech-data-platform` in one commit that links to the new home.
