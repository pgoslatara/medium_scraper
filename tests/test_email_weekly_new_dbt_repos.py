"""Tests for skipping the weekly dbt repos email when there is nothing new."""

from pathlib import Path

import duckdb

from src.data_products.email_weekly_new_dbt_repos import SendNewDbtRepoEmail


def write_repos_parquet(tmp_path: Path, first_extracted_days_ago: int) -> None:
    """Write a one-row dim_dbt_repos mart extracted N days ago."""
    (tmp_path / "marts").mkdir()
    duckdb.execute(f"""
        COPY (
            SELECT
                'dbt-labs/new-repo' AS repo_name,
                'https://github.com/dbt-labs/new-repo' AS html_url,
                CURRENT_TIMESTAMP AS created_at,
                epoch(CURRENT_TIMESTAMP - INTERVAL {first_extracted_days_ago} DAY) AS first_extracted_at,
                'dbt-labs' AS repo_owner
        ) TO '{tmp_path / "marts" / "dim_dbt_repos.parquet"}' (FORMAT PARQUET)
    """)


def test_run_skips_email_when_no_new_repos(tmp_path: Path, email_env: list[str]) -> None:
    write_repos_parquet(tmp_path, first_extracted_days_ago=30)

    SendNewDbtRepoEmail(lookback_days=7).run()

    assert email_env == []


def test_run_sends_email_when_new_repos(tmp_path: Path, email_env: list[str]) -> None:
    write_repos_parquet(tmp_path, first_extracted_days_ago=1)

    SendNewDbtRepoEmail(lookback_days=7).run()

    assert email_env == ["smtp.gmail.com"]
