# medium_scraper

A slightly sarcastic, highly over-engineered GitHub-as-a-Data-Platform Proof-of-Concept.

# Development setup

1. Create virtual env and install required packages:

    ```bash
    python3.11 -m virtualenv .venv
    source .venv/bin/activate
    pip install -e .
    pre-commit install
    ```

1. Required environment variables:

    ```bash
    set -gx DATA_DIR $(pwd)/local_output
    ```

# CI runners

Medium's Cloudflare intermittently blocks GitHub-hosted runner IPs (every request returns a 403 "Just a moment..." page). Two mitigations are in place:

1. `retry_pipeline.yml` re-runs a failed scheduled or dispatch `pipeline` run on a fresh runner, up to 3 attempts in total, but only when the failure is in the `Ingestion` step. The Medium scrape runs first in ingestion, so a blocked runner fails within about a minute.
1. Scheduled and dispatch runs can use a self-hosted runner on an IP that Medium does not block. Run `scripts/setup_self_hosted_runner.sh` on that machine, then set the repo variable it prints (`PIPELINE_RUNNER_LABEL`). Delete the variable to go back to GitHub-hosted runners. Pull request runs always stay on GitHub-hosted runners, because this repo is public. The script also sets fork PR workflow runs to need approval for all external contributors, because a fork PR can edit `runs-on`. If the variable is set and the runner is offline, scheduled runs wait in the queue (up to 24 hours) and do not fall back.
