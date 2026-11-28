"""Tests for falling back to another browser fingerprint when Cloudflare challenges one."""

from dataclasses import dataclass
from typing import Any, Dict, Iterator, List

import pytest  # type: ignore[import-not-found]

import utils.utils as utils_module
from utils.utils import MediumGraphQLError, medium_post_graphql_request

CHALLENGE_BODY = '<!DOCTYPE html><html lang="en-US"><head><title>Just a moment...</title>'
GRAPHQL_PAYLOAD: List[Dict[str, Any]] = [{"data": {"ok": True}}]


@dataclass
class FakeResponse:
    status_code: int
    text: str

    @property
    def ok(self) -> bool:
        return self.status_code < 400

    def json(self) -> List[Dict[str, Any]]:
        return GRAPHQL_PAYLOAD


class FakeSession:
    def __init__(self, impersonate: str, blocked: List[str], calls: List[str]) -> None:
        self.impersonate = impersonate
        self.blocked = blocked
        self.calls = calls

    def request(self, method: str, url: str, **kwargs: Any) -> FakeResponse:
        self.calls.append(self.impersonate)
        if self.impersonate in self.blocked:
            return FakeResponse(status_code=403, text=CHALLENGE_BODY)
        return FakeResponse(status_code=200, text="[]")


@pytest.fixture(autouse=True)  # type: ignore[untyped-decorator]
def reset_impersonation() -> Iterator[None]:
    utils_module._medium_impersonation.index = 0
    yield
    utils_module._medium_impersonation.index = 0


def _patch_sessions(monkeypatch: pytest.MonkeyPatch, blocked: List[str]) -> List[str]:
    calls: List[str] = []
    monkeypatch.setattr(
        utils_module,
        "_create_impersonated_session",
        lambda impersonate: FakeSession(impersonate, blocked, calls),
    )
    return calls


def _post() -> Any:
    # __wrapped__ skips @retry so the test does not sleep between attempts.
    return medium_post_graphql_request.__wrapped__(  # type: ignore[attr-defined]
        headers={}, json=[]
    )


def test_first_fingerprint_used_when_not_challenged(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _patch_sessions(monkeypatch, blocked=[])

    assert _post() == GRAPHQL_PAYLOAD
    assert calls == ["chrome"]


def test_falls_back_and_keeps_working_fingerprint(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _patch_sessions(monkeypatch, blocked=["chrome", "firefox"])

    assert _post() == GRAPHQL_PAYLOAD
    assert calls == ["chrome", "firefox", "safari"]

    # Later requests (GraphQL and author pages share the session) start on the working one.
    assert utils_module.get_medium_impersonation() == "safari"
    _post()
    assert calls[-1] == "safari"


def test_raises_when_every_fingerprint_is_challenged(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _patch_sessions(monkeypatch, blocked=list(utils_module.MEDIUM_BROWSER_IMPERSONATIONS))

    with pytest.raises(MediumGraphQLError, match="status 403"):
        _post()
    assert calls == list(utils_module.MEDIUM_BROWSER_IMPERSONATIONS)


def test_plain_403_does_not_rotate(monkeypatch: pytest.MonkeyPatch) -> None:
    """Only a Cloudflare challenge page triggers a fingerprint switch."""

    class Plain403Session(FakeSession):
        def request(self, method: str, url: str, **kwargs: Any) -> FakeResponse:
            self.calls.append(self.impersonate)
            return FakeResponse(status_code=403, text="Forbidden")

    calls: List[str] = []
    monkeypatch.setattr(
        utils_module,
        "_create_impersonated_session",
        lambda impersonate: Plain403Session(impersonate, [], calls),
    )

    with pytest.raises(MediumGraphQLError):
        _post()
    assert calls == ["chrome"]


def test_concurrent_challenges_rotate_once() -> None:
    """Threads challenged on the same fingerprint must not skip past working ones."""
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(max_workers=8) as executor:
        active = list(
            executor.map(lambda _: utils_module.rotate_medium_impersonation("chrome"), range(8))
        )

    assert utils_module.get_medium_impersonation() == "firefox"
    assert set(active) == {"firefox"}
