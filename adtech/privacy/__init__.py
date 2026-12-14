"""Document redaction, the grouped NER corpus and mailbox de-identification.

Kept apart from the reporting pipeline: it shares the CLI and the packaging, not the warehouse.
The heavy dependencies (spaCy, Presidio, PDF tooling) come with the optional `privacy` extra.
"""
