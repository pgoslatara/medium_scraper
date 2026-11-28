#!/usr/bin/env bash
# Registers this machine as a self-hosted GitHub Actions runner for the pipeline workflow
# and installs it as a systemd service. Run on a Linux x64 host whose IP Medium does not
# block (e.g. a home network), as a non-root user with sudo. Requires: curl, gh (authenticated
# with admin rights on the repo), git, tar.
#
# The runner is NOT used until the PIPELINE_RUNNER_LABEL repo variable is set (printed at the
# end), so this can be run and verified before switching over. Re-running is safe.
set -euo pipefail

REPOSITORY="${REPOSITORY:-pgoslatara/medium_scraper}"
RUNNER_DIR="${RUNNER_DIR:-$HOME/actions-runner-medium-scraper}"
RUNNER_LABEL="${RUNNER_LABEL:-medium-scraper}"
RUNNER_NAME="${RUNNER_NAME:-$(hostname)-medium-scraper}"

if [ "$(id -u)" -eq 0 ]; then
    echo "Run as a non-root user; the runner refuses to configure as root." >&2
    exit 1
fi

# The repo is public and a fork PR can edit runs-on to target this runner. Require manual
# approval for every outside contributor's workflow run before anything can reach it.
echo "Requiring approval for workflow runs from all external contributors..."
gh api -X PUT "repos/$REPOSITORY/actions/permissions/fork-pr-contributor-approval" \
    -f approval_policy=all_external_contributors

if [ ! -x "$RUNNER_DIR/config.sh" ]; then
    runner_version=$(gh api repos/actions/runner/releases/latest --jq '.tag_name | ltrimstr("v")')
    echo "Downloading actions runner v$runner_version to $RUNNER_DIR..."
    mkdir -p "$RUNNER_DIR"
    curl --fail --location --silent --show-error \
        "https://github.com/actions/runner/releases/download/v$runner_version/actions-runner-linux-x64-$runner_version.tar.gz" \
        | tar -xz -C "$RUNNER_DIR"
    sudo "$RUNNER_DIR/bin/installdependencies.sh"
fi

cd "$RUNNER_DIR"

if [ ! -f .runner ]; then
    echo "Registering runner '$RUNNER_NAME' with label '$RUNNER_LABEL'..."
    # Short-lived (1 hour) registration token; kept in a variable and never printed.
    registration_token=$(gh api -X POST "repos/$REPOSITORY/actions/runners/registration-token" --jq .token)
    ./config.sh \
        --unattended \
        --url "https://github.com/$REPOSITORY" \
        --token "$registration_token" \
        --name "$RUNNER_NAME" \
        --labels "$RUNNER_LABEL" \
        --replace
    unset registration_token
fi

if [ ! -f .service ]; then
    sudo ./svc.sh install "$USER"
fi
sudo ./svc.sh start

gh api "repos/$REPOSITORY/actions/runners" \
    --jq ".runners[] | select(.name == \"$RUNNER_NAME\") | \"Runner \(.name): \(.status)\""

cat <<EOF

Runner installed. To route scheduled and dispatch pipeline runs to it:
    gh variable set PIPELINE_RUNNER_LABEL --repo $REPOSITORY --body $RUNNER_LABEL
To revert to GitHub-hosted runners:
    gh variable delete PIPELINE_RUNNER_LABEL --repo $REPOSITORY
EOF
