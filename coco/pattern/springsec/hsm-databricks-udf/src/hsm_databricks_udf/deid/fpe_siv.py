"""
FF1 (NIST SP 800-38G Rev. 1) and AES-SIV (RFC 5297) for the ``fpe`` and ``siv``
methods, as com.hsm.crypto.Ff1 and com.hsm.crypto.AesSiv.

FF1 is written out here over AES-ECB from ``cryptography`` (which has no FF1); AES-SIV
is ``cryptography``'s ``AESSIV``. Both are pinned by the NIST and RFC vectors in
tests/deid/test_fpe_siv.py and by the shared deid-test-vectors.json.
"""

from __future__ import annotations

import math

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from cryptography.hazmat.primitives.ciphers.aead import AESSIV
from cryptography.exceptions import InvalidTag

MIN_DOMAIN_SIZE = 1_000_000
MIN_RADIX = 2
MAX_RADIX = 256
SIV_LENGTH = 16


def min_length(radix: int) -> int:
    """The fewest numerals FF1 accepts for ``radix``: the smallest n with radix**n >= 1,000,000."""
    _check_radix(radix)
    n, size = 0, 1
    while size < MIN_DOMAIN_SIZE:
        size *= radix
        n += 1
    return n


def ff1_encrypt(key: bytes, radix: int, tweak: bytes, numerals: list[int]) -> list[int]:
    return _ff1(key, radix, tweak, numerals, True)


def ff1_decrypt(key: bytes, radix: int, tweak: bytes, numerals: list[int]) -> list[int]:
    return _ff1(key, radix, tweak, numerals, False)


def _check_radix(radix: int) -> None:
    if radix < MIN_RADIX or radix > MAX_RADIX:
        raise ValueError("FF1 radix must be %d..%d" % (MIN_RADIX, MAX_RADIX))


def _num(xs: list[int], radix: int) -> int:
    n = 0
    for x in xs:
        n = n * radix + x
    return n


def _str(x: int, radix: int, m: int) -> list[int]:
    out = [0] * m
    for i in range(m - 1, -1, -1):
        out[i] = x % radix
        x //= radix
    return out


def _ff1(key: bytes, radix: int, tweak: bytes, x: list[int], encrypt: bool) -> list[int]:
    _check_radix(radix)
    if len(key) not in (16, 24, 32):
        raise ValueError("FF1 key must be 16, 24 or 32 bytes")
    n = len(x)
    if n < min_length(radix):
        raise ValueError("FF1 needs at least %d numerals for radix %d" % (min_length(radix), radix))
    if any(v < 0 or v >= radix for v in x):
        raise ValueError("numeral out of range for radix %d" % radix)
    t = len(tweak)
    u, v = n // 2, n - n // 2
    a, b = list(x[:u]), list(x[u:])
    bb = math.ceil(math.ceil(v * math.log2(radix)) / 8)
    d = 4 * math.ceil(bb / 4) + 4
    p = bytes([1, 2, 1]) + radix.to_bytes(3, "big") + bytes([10, u % 256]) + n.to_bytes(4, "big") + t.to_bytes(4, "big")
    ecb = Cipher(algorithms.AES(bytes(key)), modes.ECB()).encryptor()

    def prf(data: bytes) -> bytes:
        y = bytes(16)
        for j in range(0, len(data), 16):
            y = ecb.update(bytes(c ^ k for c, k in zip(y, data[j:j + 16])))
        return y

    rounds = range(10) if encrypt else range(9, -1, -1)
    for i in rounds:
        if encrypt:
            m = u if i % 2 == 0 else v
            src = b
        else:
            m = u if i % 2 == 0 else v
            src = a
        q = bytes(tweak) + bytes((-t - bb - 1) % 16) + bytes([i]) + _num(src, radix).to_bytes(bb, "big")
        r = prf(p + q)
        s = bytearray(r)
        for j in range(1, math.ceil(d / 16)):
            s += ecb.update(bytes(c ^ k for c, k in zip(r, j.to_bytes(16, "big"))))
        y = int.from_bytes(bytes(s[:d]), "big")
        if encrypt:
            c = (_num(a, radix) + y) % (radix ** m)
            a, b = b, _str(c, radix, m)
        else:
            c = (_num(b, radix) - y) % (radix ** m)
            a, b = _str(c, radix, m), a
    return a + b


def siv_encrypt(key: bytes, plaintext: bytes, *associated_data: bytes) -> bytes:
    """``V ‖ C``; ``key`` is 32, 48 or 64 bytes (two AES keys)."""
    _check_siv_key(key)
    return AESSIV(bytes(key)).encrypt(plaintext, list(associated_data))


def siv_decrypt(key: bytes, siv_and_ciphertext: bytes, *associated_data: bytes) -> bytes:
    """The plaintext; ``ValueError`` when the input is too short or fails authentication."""
    _check_siv_key(key)
    if len(siv_and_ciphertext) < SIV_LENGTH:
        raise ValueError("AES-SIV input is shorter than the 16-byte SIV")
    try:
        return AESSIV(bytes(key)).decrypt(siv_and_ciphertext, list(associated_data))
    except InvalidTag:
        raise ValueError("AES-SIV authentication failed") from None


def _check_siv_key(key: bytes) -> None:
    if len(key) not in (32, 48, 64):
        raise ValueError("AES-SIV key must be 32, 48 or 64 bytes (two AES keys)")
