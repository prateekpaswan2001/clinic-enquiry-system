"""HMAC signature verification for incoming webhooks.

The sender signs the exact raw request body with a shared secret.
We recompute the signature and compare in constant time. Signing the
raw bytes matters: re-serialising parsed JSON can change key order or
spacing and would break otherwise valid signatures.
"""
import hashlib
import hmac


def sign_body(secret: str, raw_body: bytes) -> str:
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return "sha256=" + digest


def verify_signature(secret: str, raw_body: bytes, signature: str) -> bool:
    if not secret or not signature:
        return False
    expected = sign_body(secret, raw_body)
    provided = signature.strip()
    if not provided.startswith("sha256="):
        provided = "sha256=" + provided
    return hmac.compare_digest(expected, provided)
