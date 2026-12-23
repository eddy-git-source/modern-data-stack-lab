"""Deterministic random streams.

Each (seed, key...) pair gets its own independent generator, so the output of one table or
chunk never depends on how many random numbers another one consumed. String keys are hashed
with CRC32 (stable across processes), never with the salted built-in ``hash``.
"""

import zlib

import numpy as np


def rng_for(seed: int, *keys: str | int) -> np.random.Generator:
    entropy = [seed, *(k if isinstance(k, int) else zlib.crc32(k.encode()) for k in keys)]
    return np.random.default_rng(np.random.SeedSequence(entropy))
