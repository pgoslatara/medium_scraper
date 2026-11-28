"""Tests for parsing Medium author pages and MediumWebScraper.scrape_authors."""

import json
from dataclasses import dataclass
from typing import Any, Dict, List

import pytest  # type: ignore[import-not-found]

from src.ingestion import medium_web_scraper
from src.ingestion.medium_web_scraper import MediumWebScraper, parse_author_page

AUTHOR_URL = "https://medium.com/@karenbajador"


def _author_page(users: List[Dict[str, Any]]) -> str:
    """Mimic a real profile page: Apollo state assigned with a trailing `;` in a script."""
    state: Dict[str, Any] = {"ROOT_QUERY": {"__typename": "Query"}}
    for user in users:
        state[f"User:{user['id']}"] = {"__typename": "User", **user}
    return (
        "<html><head><title>Profile</title></head><body><div>...</div>"
        f"<script>window.__APOLLO_STATE__ = {json.dumps(state)};</script>"
        "<script>window.__MIDDLEWARE_STATE__ = {};</script></body></html>"
    )


KAREN = {
    "id": "1b81896648c3",
    "name": "Karen Bajador Valencia",
    "username": "karenbajador",
    "bio": "I write about Cloud and Data Engineering.",
    "socialStats": {"__typename": "SocialStats", "followerCount": 352, "followingCount": 122},
}
EDITOR = {
    "id": "aaaa",
    "name": "Some Editor",
    "username": "someeditor",
    "bio": "Editor",
    "socialStats": {"followerCount": 9999},
}


def test_parses_matching_user_from_apollo_state() -> None:
    page = _author_page([EDITOR, KAREN])

    assert parse_author_page(html=page, author_url=AUTHOR_URL) == {
        "author_name": "Karen Bajador Valencia",
        "num_followers": 352,
        "short_bio": "I write about Cloud and Data Engineering.",
    }


def test_username_match_is_case_insensitive() -> None:
    page = _author_page([KAREN])

    author = parse_author_page(html=page, author_url="https://medium.com/@KarenBajador/")

    assert author is not None
    assert author["author_name"] == "Karen Bajador Valencia"


def test_missing_bio_and_stats_default() -> None:
    page = _author_page([{"id": "1", "name": "No Bio", "username": "karenbajador"}])

    assert parse_author_page(html=page, author_url=AUTHOR_URL) == {
        "author_name": "No Bio",
        "num_followers": 0,
        "short_bio": "",
    }


@pytest.mark.parametrize(  # type: ignore[untyped-decorator]
    "html",
    [
        "",
        "Too Many Requests",
        "<html><head><title>Just a moment...</title></head><body><div></div></body></html>",
        "<script>window.__APOLLO_STATE__ = {not json</script>",
        _author_page([EDITOR]),  # Page loads but the author is not in the cache.
    ],
)
def test_unparseable_pages_return_none(html: str) -> None:
    assert parse_author_page(html=html, author_url=AUTHOR_URL) is None


@dataclass
class FakeResponse:
    status_code: int
    text: str


def _scrape(monkeypatch: pytest.MonkeyPatch, response: FakeResponse) -> List[Dict[str, object]]:
    blogs = [{"extraction_id": "test-extraction", "author_url": AUTHOR_URL}]
    monkeypatch.setattr(medium_web_scraper, "get_json_content", lambda domain: blogs)
    monkeypatch.setattr(medium_web_scraper, "medium_request", lambda method, url: response)
    monkeypatch.setattr("src.ingestion.medium_web_scraper.time.sleep", lambda seconds: None)
    return MediumWebScraper(tags=[], lookback_days=7).scrape_authors(
        extraction_id="test-extraction"
    )


def test_scrape_authors_returns_parsed_author(monkeypatch: pytest.MonkeyPatch) -> None:
    authors = _scrape(monkeypatch, FakeResponse(status_code=200, text=_author_page([KAREN])))

    assert len(authors) == 1
    assert authors[0]["author_url"] == AUTHOR_URL
    assert authors[0]["author_name"] == "Karen Bajador Valencia"
    assert authors[0]["num_followers"] == 352
    assert set(authors[0]) == {
        "author_name",
        "author_url",
        "extracted_at",
        "extracted_at_epoch",
        "extraction_id",
        "num_followers",
        "short_bio",
    }


@pytest.mark.parametrize(  # type: ignore[untyped-decorator]
    "body",
    ["", "Too Many Requests", "<html><body><p>Error</p></body></html>"],
)
def test_unparseable_page_yields_placeholder(monkeypatch: pytest.MonkeyPatch, body: str) -> None:
    authors = _scrape(monkeypatch, FakeResponse(status_code=429, text=body))

    assert len(authors) == 1
    assert authors[0]["author_name"] == "Unable to parse"
    assert authors[0]["num_followers"] == 0
    assert authors[0]["short_bio"] == ""
