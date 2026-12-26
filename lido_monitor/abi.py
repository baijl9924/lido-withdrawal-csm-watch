"""Zero-dependency Keccak-256, ABI helpers, and exact integer Wei math."""

from __future__ import annotations

from decimal import Decimal, ROUND_DOWN
from typing import List

UINT256_MAX = (1 << 256) - 1
WEI_PER_ETH = 10**18
UINT64_MASK = (1 << 64) - 1

_KECCAK_RC = (
    0x0000000000000001, 0x0000000000008082, 0x800000000000808A, 0x8000000080008000,
    0x000000000000808B, 0x0000000080000001, 0x8000000080008081, 0x8000000000008009,
    0x000000000000008A, 0x0000000000000088, 0x0000000080008009, 0x000000008000000A,
    0x000000008000808B, 0x800000000000008B, 0x8000000000008089, 0x8000000000008003,
    0x8000000000008002, 0x8000000000000080, 0x000000000000800A, 0x800000008000000A,
    0x8000000080008081, 0x8000000000008080, 0x0000000080000001, 0x8000000080008008,
)

# Rotation offsets indexed by x + 5 * y
_KECCAK_ROT = (
    0, 1, 62, 28, 27,
    36, 44, 6, 55, 20,
    3, 10, 43, 25, 39,
    41, 45, 15, 21, 8,
    18, 2, 61, 56, 14,
)


def _rotl64(value: int, shift: int) -> int:
    if shift == 0:
        return value & UINT64_MASK
    return ((value << shift) | (value >> (64 - shift))) & UINT64_MASK


def keccak256(data: bytes) -> bytes:
    """Compute original Keccak-256 (0x01 domain byte, not NIST SHA3-256)."""
    rate_bytes = 136
    buf = bytearray(data)
    buf.append(0x01)
    while len(buf) % rate_bytes != 0:
        buf.append(0x00)
    buf[-1] |= 0x80

    state = [0] * 25
    for offset in range(0, len(buf), rate_bytes):
        for i in range(rate_bytes // 8):
            state[i] ^= int.from_bytes(buf[offset + 8 * i : offset + 8 * i + 8], "little")
        for round_idx in range(24):
            c = [
                state[x] ^ state[x + 5] ^ state[x + 10] ^ state[x + 15] ^ state[x + 20]
                for x in range(5)
            ]
            d = [c[(x - 1) % 5] ^ _rotl64(c[(x + 1) % 5], 1) for x in range(5)]
            for x in range(5):
                for y in range(5):
                    state[x + 5 * y] ^= d[x]
            b = [0] * 25
            for x in range(5):
                for y in range(5):
                    b[y + 5 * ((2 * x + 3 * y) % 5)] = _rotl64(
                        state[x + 5 * y], _KECCAK_ROT[x + 5 * y]
                    )
            for x in range(5):
                for y in range(5):
                    state[x + 5 * y] = b[x + 5 * y] ^ (
                        (~b[(x + 1) % 5 + 5 * y] & UINT64_MASK)
                        & b[(x + 2) % 5 + 5 * y]
                    )
            state[0] ^= _KECCAK_RC[round_idx]

    return b"".join(state[i].to_bytes(8, "little") for i in range(4))


def function_selector(signature: str) -> str:
    """Return 0x-prefixed 4-byte Ethereum function selector for signature."""
    return "0x" + keccak256(signature.encode("ascii"))[:4].hex()


def encode_uint256(value: int) -> str:
    """Encode a non-negative integer as a 64-hex-char ABI uint256 word (no 0x prefix)."""
    if value < 0 or value > UINT256_MAX:
        raise ValueError(f"uint256 out of range: {value}")
    return value.to_bytes(32, "big").hex()


def encode_call(signature: str, *uint_args: int) -> str:
    """Encode a function call taking zero or more uint256 arguments."""
    return function_selector(signature) + "".join(encode_uint256(arg) for arg in uint_args)


def decode_words(hex_data: str, expected_min_words: int = 1) -> List[int]:
    """Decode ABI return hex string into a list of unsigned 256-bit integers."""
    if not isinstance(hex_data, str) or not hex_data.startswith("0x"):
        raise ValueError(f"invalid ABI hex payload: {hex_data!r}")
    body = hex_data[2:]
    if len(body) == 0:
        raise ValueError("empty ABI return data")
    if len(body) % 64 != 0:
        raise ValueError(f"ABI return length {len(body)} is not a multiple of 64 hex chars")
    raw = bytes.fromhex(body)
    words = [int.from_bytes(raw[i : i + 32], "big") for i in range(0, len(raw), 32)]
    if len(words) < expected_min_words:
        raise ValueError(f"expected at least {expected_min_words} ABI words, got {len(words)}")
    return words


def decode_uint256(hex_data: str) -> int:
    """Decode a single ABI uint256 return value."""
    words = decode_words(hex_data, expected_min_words=1)
    if len(words) != 1:
        raise ValueError(f"expected exactly 1 ABI word for uint256, got {len(words)}")
    return words[0]


def decode_bool(hex_data: str) -> bool:
    """Decode a single ABI bool return value strictly (must be 0 or 1)."""
    value = decode_uint256(hex_data)
    if value not in (0, 1):
        raise ValueError(f"invalid ABI bool word: {value}")
    return value == 1


def decode_hex_quantity(hex_qty: str) -> int:
    """Decode a JSON-RPC hex quantity string (e.g. '0x1a') to an integer."""
    if not isinstance(hex_qty, str) or not hex_qty.startswith("0x"):
        raise ValueError(f"invalid hex quantity: {hex_qty!r}")
    if hex_qty == "0x":
        return 0
    return int(hex_qty, 16)


def format_wei_to_eth(wei: int, decimals: int = 6) -> str:
    """Format an exact integer Wei value into a fixed-decimal ETH string (truncated)."""
    sign = "-" if wei < 0 else ""
    abs_wei = abs(wei)
    scale = 10**decimals
    whole = abs_wei // WEI_PER_ETH
    frac = ((abs_wei % WEI_PER_ETH) * scale) // WEI_PER_ETH
    if decimals == 0:
        return f"{sign}{whole}"
    return f"{sign}{whole}.{frac:0{decimals}d}"


def format_ratio_decimal(numerator: int, denominator: int, decimals: int = 6) -> str | None:
    """Compute exact integer-scaled ratio numerator / denominator, truncated."""
    if denominator == 0:
        return None
    if numerator < 0 or denominator < 0:
        raise ValueError("ratio inputs must be non-negative")
    quant = Decimal(10) ** (-decimals)
    ratio = (Decimal(numerator) / Decimal(denominator)).quantize(quant, rounding=ROUND_DOWN)
    return format(ratio, f".{decimals}f")


def format_percent_decimal(numerator: int, denominator: int, decimals: int = 4) -> str | None:
    """Compute exact integer-scaled percentage (numerator * 100) / denominator, truncated."""
    if denominator == 0:
        return None
    if numerator < 0 or denominator < 0:
        raise ValueError("percentage inputs must be non-negative")
    quant = Decimal(10) ** (-decimals)
    pct = (Decimal(numerator) * Decimal(100) / Decimal(denominator)).quantize(
        quant, rounding=ROUND_DOWN
    )
    return format(pct, f".{decimals}f")
