"""API token verification shared by the HTTP and gRPC servers."""

import hashlib
import hmac
from typing import Optional

_BEARER = "bearer"


class TokenVerifier:
    """Checks presented tokens against a stored SHA-256 digest.

    Both sides are hashed to the same 32-byte length and compared with
    ``hmac.compare_digest``, so the comparison time does not depend on how
    much of the token matches or on its length.
    """

    __slots__ = ("_digest",)

    def __init__(self, digest: bytes) -> None:
        if len(digest) != hashlib.sha256().digest_size:
            raise ValueError("digest must be a SHA-256 digest")
        self._digest = digest

    def verify(self, presented: Optional[str]) -> bool:
        if not presented:
            return False
        candidate = hashlib.sha256(presented.encode("utf-8")).digest()
        return hmac.compare_digest(candidate, self._digest)

    def verify_authorization(self, header_value: Optional[str]) -> bool:
        """Verify an ``Authorization: Bearer <token>`` value."""

        return self.verify(parse_bearer(header_value))

    def __repr__(self) -> str:
        return "TokenVerifier(<redacted>)"


def parse_bearer(value: Optional[str]) -> Optional[str]:
    """Return the token from ``Bearer <token>``, or None if malformed.

    The scheme is case-insensitive (RFC 7235); the token must be one non-empty
    value with no inner whitespace.
    """

    if not value:
        return None
    parts = value.split()
    if len(parts) != 2 or parts[0].lower() != _BEARER:
        return None
    return parts[1]
