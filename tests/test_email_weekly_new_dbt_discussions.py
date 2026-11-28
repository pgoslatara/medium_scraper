"""Tests for skipping the weekly dbt discussions email when there is nothing new."""

from pathlib import Path

import duckdb

from src.data_products.email_weekly_new_dbt_discussions import (
    SendNewDbtDiscussionEmail,
)


def write_discussions_parquet(tmp_path: Path, created_days_ago: int) -> None:
    """Write a one-row dim_dbt_discussions mart created N days ago."""
    (tmp_path / "marts").mkdir()
    duckdb.execute(f"""
        COPY (
            SELECT
                'New discussion' AS discussion_title,
                'https://github.com/dbt-labs/dbt-core/discussions/1' AS discussion_url,
                'dbt-core' AS repo_name,
                CURRENT_TIMESTAMP AS first_extracted_at,
                CURRENT_TIMESTAMP - INTERVAL {created_days_ago} DAY AS created_at,
                'dbt-labs' AS repo_owner
        ) TO '{tmp_path / "marts" / "dim_dbt_discussions.parquet"}' (FORMAT PARQUET)
    """)


def test_run_skips_email_when_no_new_discussions(tmp_path: Path, email_env: list[str]) -> None:
    write_discussions_parquet(tmp_path, created_days_ago=30)

    SendNewDbtDiscussionEmail(lookback_days=7).run()

    assert email_env == []


def test_run_sends_email_when_new_discussions(tmp_path: Path, email_env: list[str]) -> None:
    write_discussions_parquet(tmp_path, created_days_ago=1)

    SendNewDbtDiscussionEmail(lookback_days=7).run()

    assert email_env == ["smtp.gmail.com"]
