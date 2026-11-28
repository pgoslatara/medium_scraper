"""Tests for MediumWebScraper.scrape_authors on unparseable author pages."""

from dataclasses import dataclass
from typing import Any, Dict, List

import pytest  # type: ignore[import-not-found]

from src.ingestion import medium_web_scraper
from src.ingestion.medium_web_scraper import MediumWebScraper


@dataclass
class FakeResponse:
    status_code: int
    text: str


class FakeSession:
    def __init__(self, response: FakeResponse) -> None:
        self.response = response

    def get(self, url: str, **kwargs: Any) -> FakeResponse:
        return self.response


def _scrape(monkeypatch: pytest.MonkeyPatch, response: FakeResponse) -> List[Dict[str, object]]:
    blogs = [{"extraction_id": "test-extraction", "author_url": "https://medium.com/@someone"}]
    monkeypatch.setattr(medium_web_scraper, "get_json_content", lambda domain: blogs)
    monkeypatch.setattr(
        medium_web_scraper, "create_requests_session", lambda: FakeSession(response)
    )
    monkeypatch.setattr("src.ingestion.medium_web_scraper.time.sleep", lambda seconds: None)
    return MediumWebScraper(tags=[], lookback_days=7).scrape_authors(
        extraction_id="test-extraction"
    )


@pytest.mark.parametrize(  # type: ignore[untyped-decorator]
    "body",
    ["", "Too Many Requests", "<html><body><p>Error</p></body></html>"],
)
def test_page_without_divs_yields_placeholder(monkeypatch: pytest.MonkeyPatch, body: str) -> None:
    authors = _scrape(monkeypatch, FakeResponse(status_code=429, text=body))

    assert len(authors) == 1
    assert authors[0]["author_name"] == "Unable to parse"
    assert authors[0]["num_followers"] == 0
    assert authors[0]["short_bio"] == ""
