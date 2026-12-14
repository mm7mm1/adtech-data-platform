"""Near-duplicate detection with MinHash and LSH banding, and an exact train/test leakage audit.

Comparing every pair of documents is quadratic. MinHash compresses each document's shingle set
into a signature whose positions agree with probability equal to the Jaccard similarity; LSH
banding then only pairs documents that agree on a whole band. With 32 bands of 4 rows a pair at
Jaccard 0.8 becomes a candidate with probability 1 - (1 - 0.8**4)**32 > 0.9999999, and every
candidate is checked against its exact Jaccard, so the result has no false positives. The audit
deliberately does not reuse LSH: it compares every cross-split pair exactly, on the whole corpus
here and on a sample at scale, so it also catches what the banding missed.
"""

from __future__ import annotations

import hashlib
import random
import re
import unicodedata
from collections import defaultdict
from itertools import combinations

MERSENNE = (1 << 61) - 1
NUM_PERM, BANDS = 128, 32
SHINGLE = 3
THRESHOLD = 0.8


def shingles(text: str, k: int = SHINGLE) -> frozenset[str]:
    words = re.findall(r"\w+", unicodedata.normalize("NFKC", text).casefold())
    if len(words) <= k:
        return frozenset([" ".join(words)]) if words else frozenset()
    return frozenset(" ".join(words[i : i + k]) for i in range(len(words) - k + 1))


def jaccard(a: frozenset, b: frozenset) -> float:
    union = a | b
    return len(a & b) / len(union) if union else 1.0


class MinHasher:
    def __init__(self, num_perm: int = NUM_PERM, seed: int = 1):
        rng = random.Random(seed)
        # Universal hashing (a*x + b) mod p stands in for num_perm random permutations.
        self.params = [(rng.randrange(1, MERSENNE), rng.randrange(MERSENNE)) for _ in range(num_perm)]

    def signature(self, items: frozenset[str]) -> tuple[int, ...]:
        if not items:
            return (MERSENNE,) * len(self.params)
        hashes = [int.from_bytes(hashlib.blake2b(item.encode(), digest_size=8).digest(), "big") for item in items]
        return tuple(min((a * h + b) % MERSENNE for h in hashes) for a, b in self.params)


def candidate_pairs(signatures: list[tuple[int, ...]], bands: int = BANDS) -> set[tuple[int, int]]:
    rows = len(signatures[0]) // bands if signatures else 0
    pairs: set[tuple[int, int]] = set()
    for band in range(bands):
        buckets: dict[tuple, list[int]] = defaultdict(list)
        for i, signature in enumerate(signatures):
            buckets[signature[band * rows : (band + 1) * rows]].append(i)
        for members in buckets.values():
            pairs.update(combinations(members, 2))
    return pairs


def near_duplicates(texts: list[str], threshold: float = THRESHOLD) -> list[tuple[int, int, float]]:
    sets = [shingles(text) for text in texts]
    hasher = MinHasher()
    signatures = [hasher.signature(s) for s in sets]
    found = []
    for i, j in sorted(candidate_pairs(signatures)):
        score = jaccard(sets[i], sets[j])
        if score >= threshold:
            found.append((i, j, score))
    return found


def leakage_audit(rows: list[tuple[str, str, str]], threshold: float = THRESHOLD) -> dict:
    """rows: (split, group, text). Exact and quadratic by design, see the module docstring."""
    sets = [shingles(text) for _, _, text in rows]
    cross = [
        (i, j, score)
        for i, j in combinations(range(len(rows)), 2)
        if rows[i][0] != rows[j][0] and (score := jaccard(sets[i], sets[j])) >= threshold
    ]
    evaluated = {k for i, j, _ in cross for k in (i, j) if rows[k][0] != "train"}
    splits_of: dict[str, set[str]] = defaultdict(set)
    for split, group, _ in rows:
        splits_of[group].add(split)
    return {
        "near_duplicate_pairs_across_splits": len(cross),
        "of_which_identical": sum(1 for *_, score in cross if score == 1.0),
        "eval_records_with_a_near_duplicate_in_another_split": len(evaluated),
        "eval_records": sum(1 for split, _, _ in rows if split != "train"),
        "threads_spanning_splits": sum(1 for splits in splits_of.values() if len(splits) > 1),
    }


class UnionFind:
    def __init__(self, n: int):
        self.parent = list(range(n))

    def find(self, x: int) -> int:
        while self.parent[x] != x:
            self.parent[x] = self.parent[self.parent[x]]
            x = self.parent[x]
        return x

    def union(self, a: int, b: int) -> None:
        self.parent[self.find(a)] = self.find(b)
