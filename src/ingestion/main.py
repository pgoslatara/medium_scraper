from src.ingestion.github_repo_interactors import main as github_repo_interactors_run
from src.ingestion.medium_web_scraper import MediumWebScraper
from utils.utils import get_ingestion_lookback_days


def main() -> None:
    tags = [
        "analytics-engineering",
        "databricks",
        "dbt",
    ]

    # Medium runs first: Cloudflare blocks some runner IPs outright, so fail within a
    # minute (and let retry_pipeline.yml re-run on a fresh runner) instead of after the
    # ~25 minute GitHub ingestion.
    MediumWebScraper(
        lookback_days=get_ingestion_lookback_days(),
        tags=tags,
    ).run()
    github_repo_interactors_run()


if __name__ == "__main__":
    main()
