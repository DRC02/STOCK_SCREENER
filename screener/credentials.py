"""Read and write the FYERS app secret through Windows Credential Manager."""

from __future__ import annotations

import os

SERVICE_NAME = "NSE Market Screener"


def _keyring():
    if os.name != "nt":
        raise RuntimeError("Secure FYERS credential storage is configured for Windows Credential Manager.")
    try:
        import keyring
    except ImportError as exc:
        raise RuntimeError("Install the app dependencies first: python -m pip install -r requirements.txt") from exc
    backend = keyring.get_keyring()
    if "WinVaultKeyring" not in type(backend).__name__:
        raise RuntimeError("Windows Credential Manager is unavailable; the FYERS app secret was not saved.")
    return keyring


def get_secret(name: str) -> str:
    """Return a named stored secret, or an empty string when none is saved."""
    keyring = _keyring()
    return keyring.get_password(SERVICE_NAME, name) or ""


def save_secret(name: str, secret: str) -> None:
    """Save a named secret in Windows Credential Manager."""
    if not secret:
        raise ValueError("Enter a value before saving this secret.")
    _keyring().set_password(SERVICE_NAME, name, secret)


def get_fyers_secret() -> str:
    return get_secret("FYERS app secret")


def save_fyers_secret(secret: str) -> None:
    save_secret("FYERS app secret", secret)
