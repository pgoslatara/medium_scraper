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

Medium's Cloudflare blocks some clients outright (every request returns a 403 "Just a moment..." page). The block depends on the runner IP and on the browser fingerprint that `curl_cffi` impersonates. On a challenge, `medium_post_graphql_request` moves to the next fingerprint in `MEDIUM_BROWSER_IMPERSONATIONS` and keeps whichever one passes. Two further mitigations cover blocked IPs:

1. `retry_pipeline.yml` re-runs a failed scheduled or dispatch `pipeline` run on a fresh runner, up to 3 attempts in total, but only when the failure is in the `Ingestion` step. The Medium scrape runs first in ingestion, so a blocked runner fails within about a minute.
1. Scheduled and dispatch runs use a self-hosted runner on `bmax`, which has a home IP that Medium does not block. The repo variable `PIPELINE_RUNNER_LABEL` (value `bmax`) sends them there. Delete the variable to go back to GitHub-hosted `ubuntu-24.04`. The runner is an isolated Docker container (no host Docker socket and no bind mounts), managed in `/srv/homeserver/runners` on `bmax`. To add or remove this repo, edit `GH_REPOS` in that setup's env file, then run `generate-compose.sh` and `docker compose up -d` (see the README there). If the variable is set and the runner is offline, scheduled runs wait in the queue (up to 24 hours) and do not fall back.
1. Pull request runs always stay on GitHub-hosted runners, because this repo is public. Fork PR workflow runs need approval for all external contributors (Settings → Actions → General), because a fork PR can edit `runs-on` to target the self-hosted runner. Keep that setting.
