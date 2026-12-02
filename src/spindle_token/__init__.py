"""A module containing the main API of spindle-token.

Most users will only need to use the 3 main functions in this top-level module along with the provided
configuration objects corresponding to OPPRL tokenization.

The main functions provide tokenization and transcryption capabilities for data senders and recipients
respectively.

"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from functools import lru_cache
from importlib import import_module
from typing import TYPE_CHECKING, Literal
from warnings import warn

from cryptography.hazmat.primitives.asymmetric import mlkem, rsa
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    PublicFormat,
)

from spindle_token._compat import _is_missing_pyspark
from spindle_token.core import PiiAttribute, Token, TokenProtocol

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

__version__ = "3.0.0"

__all__ = [
    "PiiAttribute",
    "Token",
    "TokenProtocol",
    "tokenize",
    "transcrypt_out",
    "transcrypt_in",
    "transcode_out",
    "transcode_in",
    "generate_pem_keys",
    "generate_mlkem_keys",
    "generate_keys",
]


@lru_cache(maxsize=1)
def _spark_api():
    try:
        return import_module("spindle_token._spark")
    except ModuleNotFoundError as exc:
        if _is_missing_pyspark(exc):
            raise ImportError(
                "spindle-token Spark functionality requires the optional 'spark' extra. "
                "Install with `pip install spindle-token[spark]`."
            ) from exc
        raise


def tokenize(
    df: DataFrame,
    col_mapping: Mapping[PiiAttribute, str],
    tokens: Iterable[Token],
    private_key: bytes | None = None,
) -> DataFrame:
    return _spark_api().tokenize(df, col_mapping, tokens, private_key)


def transcrypt_out(
    df: DataFrame,
    tokens: Iterable[Token],
    recipient_public_key: bytes | None = None,
    private_key: bytes | None = None,
) -> DataFrame:
    return _spark_api().transcrypt_out(df, tokens, recipient_public_key, private_key)


def transcrypt_in(
    df: DataFrame,
    tokens: Iterable[Token],
    private_key: bytes | None = None,
) -> DataFrame:
    return _spark_api().transcrypt_in(df, tokens, private_key)


def transcode_out(
    df: DataFrame,
    tokens: Iterable[Token],
    recipient_public_key: bytes | None = None,
    private_key: bytes | None = None,
) -> DataFrame:
    warn(
        "transcode_out() is deprecated; use transcrypt_out() instead.",
        DeprecationWarning,
        stacklevel=2,
    )
    return transcrypt_out(df, tokens, recipient_public_key, private_key)


def transcode_in(
    df: DataFrame,
    tokens: Iterable[Token],
    private_key: bytes | None = None,
) -> DataFrame:
    warn(
        "transcode_in() is deprecated; use transcrypt_in() instead.",
        DeprecationWarning,
        stacklevel=2,
    )
    return transcrypt_in(df, tokens, private_key)


def generate_pem_keys(key_size: int = 2048) -> tuple[bytes, bytes]:
    """Generates a fresh RSA key pair.

    Arguments:
        key_size:
            The size (in bits) of the key.

    Returns:
        A tuple containing the private key and public key bytes. Both in the PEM encoding.

    """
    key = rsa.generate_private_key(
        public_exponent=65537,
        key_size=key_size,
    )
    private = key.private_bytes(
        encoding=Encoding.PEM,
        format=PrivateFormat.PKCS8,
        encryption_algorithm=NoEncryption(),
    )
    public = key.public_key().public_bytes(
        encoding=Encoding.PEM,
        format=PublicFormat.SubjectPublicKeyInfo,
    )
    return private, public


def generate_mlkem_keys() -> tuple[bytes, bytes]:
    """Generate an ML-KEM-1024 private seed and corresponding raw public key.

    Returns:
        A tuple containing the 64-byte private seed and 1,568-byte public key.

    Raises:
        cryptography.exceptions.UnsupportedAlgorithm: If the cryptographic backend
            does not support ML-KEM.
    """
    private_key = mlkem.MLKEM1024PrivateKey.generate()
    private_seed = private_key.private_bytes_raw()
    public_key = private_key.public_key().public_bytes(
        encoding=Encoding.Raw,
        format=PublicFormat.Raw,
    )
    return private_seed, public_key


def generate_keys(algorithm: Literal["ml-kem", "rsa"] = "ml-kem") -> tuple[bytes, bytes]:
    """Generate a key pair for the chosen algorithm. Defaults to post-quantum ML-KEM.

    Use `"ml-kem"` keys with OPPRL v3 tokens and `"rsa"` keys with OPPRL v1/v2 tokens.

    Arguments:
        algorithm:
            `"ml-kem"` (default) returns a raw ML-KEM private seed and raw public key, as
            [`generate_mlkem_keys`][spindle_token.generate_mlkem_keys] does. `"rsa"` returns a
            2048-bit RSA key pair in PEM, as [`generate_pem_keys`][spindle_token.generate_pem_keys] does.

    Returns:
        A tuple containing the private key and public key bytes.
    """
    if algorithm == "ml-kem":
        return generate_mlkem_keys()
    if algorithm == "rsa":
        return generate_pem_keys()
    raise ValueError(f"Unknown key algorithm {algorithm!r}; expected 'ml-kem' or 'rsa'.")
