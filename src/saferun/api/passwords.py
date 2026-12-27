"""Standard-library password hashing and session token helpers."""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import secrets
from dataclasses import dataclass

MIN_PASSWORD_LENGTH = 12
SCRYPT_N = 2**14
SCRYPT_R = 8
SCRYPT_P = 1
SCRYPT_SALT_BYTES = 16
SCRYPT_DKLEN = 32

_MAX_SCRYPT_N = 2**20
_MAX_SCRYPT_R = 32
_MAX_SCRYPT_P = 16
_MAX_SCRYPT_RP = 128
_MAX_SCRYPT_MEM = 64 * 1024 * 1024
_MIN_SALT_BYTES = 16
_MIN_DKLEN = 16
_MAX_DKLEN = 128


class InvalidPasswordHashError(ValueError):
    """Raised when a configured password hash string is malformed."""


class PasswordTooShortError(ValueError):
    """Raised when a password is shorter than MIN_PASSWORD_LENGTH."""


@dataclass(frozen=True, repr=False)
class ParsedPasswordHash:
    n: int
    r: int
    p: int
    salt: bytes
    digest: bytes

    def __repr__(self) -> str:
        return (
            f"ParsedPasswordHash(n={self.n}, r={self.r}, p={self.p}, "
            f"salt_len={len(self.salt)}, digest_len={len(self.digest)})"
        )


def _parse_strict_positive_int(raw: str) -> int:
    if not raw or not raw.isascii() or not raw.isdigit():
        raise InvalidPasswordHashError("Malformed password hash")
    if len(raw) > 1 and raw.startswith("0"):
        raise InvalidPasswordHashError("Malformed password hash")
    return int(raw)


def _decode_strict_b64(raw: str) -> bytes:
    if not raw or not raw.isascii():
        raise InvalidPasswordHashError("Malformed password hash")
    try:
        decoded = base64.b64decode(raw, validate=True)
    except (ValueError, binascii.Error):
        raise InvalidPasswordHashError("Malformed password hash") from None
    if base64.b64encode(decoded).decode("ascii") != raw:
        raise InvalidPasswordHashError("Malformed password hash")
    return decoded


def parse_password_hash(encoded: str) -> ParsedPasswordHash:
    """Parse and validate ``scrypt:n:r:p:salt_b64:hash_b64`` without leaking the value."""
    if not isinstance(encoded, str) or not encoded or "$" in encoded:
        raise InvalidPasswordHashError("Malformed password hash")
    parts = encoded.split(":")
    if len(parts) != 6:
        raise InvalidPasswordHashError("Malformed password hash")
    scheme, n_raw, r_raw, p_raw, salt_raw, digest_raw = parts
    if scheme != "scrypt":
        raise InvalidPasswordHashError("Malformed password hash")

    n = _parse_strict_positive_int(n_raw)
    r = _parse_strict_positive_int(r_raw)
    p = _parse_strict_positive_int(p_raw)

    if n < 2 or n > _MAX_SCRYPT_N or (n & (n - 1)) != 0:
        raise InvalidPasswordHashError("Malformed password hash")
    if r < 1 or r > _MAX_SCRYPT_R:
        raise InvalidPasswordHashError("Malformed password hash")
    if p < 1 or p > _MAX_SCRYPT_P:
        raise InvalidPasswordHashError("Malformed password hash")
    if r * p > _MAX_SCRYPT_RP:
        raise InvalidPasswordHashError("Malformed password hash")
    # OpenSSL scrypt memory requirement is approximately 128 * r * (n + p + 2).
    if 128 * r * (n + p + 2) > _MAX_SCRYPT_MEM:
        raise InvalidPasswordHashError("Malformed password hash")

    salt = _decode_strict_b64(salt_raw)
    digest = _decode_strict_b64(digest_raw)
    if len(salt) < _MIN_SALT_BYTES:
        raise InvalidPasswordHashError("Malformed password hash")
    if len(digest) < _MIN_DKLEN or len(digest) > _MAX_DKLEN:
        raise InvalidPasswordHashError("Malformed password hash")

    return ParsedPasswordHash(n=n, r=r, p=p, salt=salt, digest=digest)


def hash_password(password: str, *, min_length: int = MIN_PASSWORD_LENGTH) -> str:
    """Hash a password using stdlib scrypt formatted without '$' characters."""
    if not isinstance(password, str):
        raise ValueError("Password must be a string")
    if len(password) < min_length:
        raise PasswordTooShortError(f"Password must be at least {min_length} characters")

    salt = secrets.token_bytes(SCRYPT_SALT_BYTES)
    digest = hashlib.scrypt(
        password.encode("utf-8"),
        salt=salt,
        n=SCRYPT_N,
        r=SCRYPT_R,
        p=SCRYPT_P,
        dklen=SCRYPT_DKLEN,
        maxmem=_MAX_SCRYPT_MEM,
    )
    salt_b64 = base64.b64encode(salt).decode("ascii")
    hash_b64 = base64.b64encode(digest).decode("ascii")
    return f"scrypt:{SCRYPT_N}:{SCRYPT_R}:{SCRYPT_P}:{salt_b64}:{hash_b64}"


def verify_password_parsed(password: str, parsed: ParsedPasswordHash) -> bool:
    """Verify a password against an already-parsed scrypt hash in constant time."""
    if not isinstance(password, str):
        return False
    try:
        derived = hashlib.scrypt(
            password.encode("utf-8"),
            salt=parsed.salt,
            n=parsed.n,
            r=parsed.r,
            p=parsed.p,
            dklen=len(parsed.digest),
            maxmem=_MAX_SCRYPT_MEM,
        )
    except ValueError:
        return False
    return hmac.compare_digest(derived, parsed.digest)


def verify_password(password: str, encoded_hash: str) -> bool:
    """Verify a password against an encoded ``scrypt:n:r:p:salt_b64:hash_b64`` string."""
    parsed = parse_password_hash(encoded_hash)
    return verify_password_parsed(password, parsed)


def generate_session_token() -> str:
    """Generate a high-entropy URL-safe session token."""
    return secrets.token_urlsafe(32)


def hash_session_token(token: str) -> str:
    """Return the SHA-256 hex digest stored in ``auth_sessions.token_hash``."""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


# Precomputed dummy target so unknown-user and misconfigured-hash logins perform identical work.
DUMMY_PARSED_HASH: ParsedPasswordHash = parse_password_hash(
    hash_password(secrets.token_urlsafe(32))
)
