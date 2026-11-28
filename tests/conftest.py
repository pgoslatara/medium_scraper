"""Shared fixtures for the weekly email tests."""

import os
import smtplib
from pathlib import Path

import pytest  # type: ignore[import-not-found]


@pytest.fixture  # type: ignore[untyped-decorator]
def email_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> list[str]:
    """Point DATA_DIR at tmp_path and record SMTP connections instead of sending."""
    monkeypatch.setitem(os.environ, "DATA_DIR", str(tmp_path))
    monkeypatch.setitem(os.environ, "SENDER_EMAIL_ADDRESS", "sender@example.com")
    monkeypatch.setitem(os.environ, "SENDER_EMAIL_PASSWORD", "unused")
    monkeypatch.setitem(os.environ, "RECIPIENT_EMAIL_ADDRESS", "recipient@example.com")
    monkeypatch.delenv("CICD_RUN", raising=False)

    smtp_hosts: list[str] = []

    class FakeSMTP:
        def __init__(self, host: str, port: int) -> None:
            smtp_hosts.append(host)

        def __enter__(self) -> "FakeSMTP":
            return self

        def __exit__(self, *args: object) -> None:
            pass

        def __getattr__(self, name: str) -> object:
            return lambda *args, **kwargs: None

    monkeypatch.setattr(smtplib, "SMTP", FakeSMTP)
    return smtp_hosts
