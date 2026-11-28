import json
import os
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime
from functools import lru_cache, partial
from glob import glob
from pathlib import Path
from typing import Any, Collection, Dict, List, Mapping, Optional, Union

import pytz
from curl_cffi import requests as curl_requests  # type: ignore[import-not-found]
from dbt.cli.main import dbtRunner, dbtRunnerResult
from dbt_common.events.base_types import EventMsg  # type: ignore[import-not-found]
from graphql_query import (  # type: ignore[import-not-found]
    Argument,
    Field,
    Operation,
    Query,
)
from retry import retry

from utils.logger import logger

# GitHub throttles in two distinct ways. A primary rate limit publishes a reset time
# that can be polled, whereas a secondary (abuse detection) limit publishes nothing and
# only clears by backing off.
RATE_LIMIT_POLL_SECONDS = 60  # Longest single sleep before re-checking the allocation.
RATE_LIMIT_MIN_SLEEP_SECONDS = 5  # Floor between attempts, so retries cannot spin.
RATE_LIMIT_MAX_WAIT_SECONDS = 60 * 90  # Primary allocations reset hourly.
SECONDARY_RATE_LIMIT_BACKOFF_SECONDS = 60
SECONDARY_RATE_LIMIT_MAX_BACKOFF_SECONDS = 60 * 15  # Guards against a bogus header.
SECONDARY_RATE_LIMIT_MAX_RETRIES = 5
# Gateway errors (typically an HTML 502 from GitHub's edge) are transient; the requests
# are read-only, so retrying them, GraphQL POSTs included, is safe.
TRANSIENT_SERVER_ERROR_STATUS_CODES = frozenset({502, 503, 504})
TRANSIENT_SERVER_ERROR_BACKOFF_SECONDS = 5
TRANSIENT_SERVER_ERROR_MAX_RETRIES = 5
# Backstop against a response that always looks retryable, e.g. a malformed query
# returning no data key while the allocation is healthy.
MAX_RETRIES = 20


class GitHubAPIError(Exception):
    """GitHub returned an unusable response: a non-JSON body or an auth failure."""


class GitHubAPIRateLimitError(Exception):
    """The REST API primary rate limit did not reset within the allowed wait."""


class GitHubGraphqlRateLimitError(Exception):
    """The GraphQL API primary rate limit did not reset within the allowed wait."""


class GitHubSecondaryRateLimitError(Exception):
    """GitHub applied a secondary rate limit that did not clear after backing off."""


def get_rest_api_reset_time() -> Optional[datetime]:
    """Return when the REST allocation resets, or None if it could not be read.

    The rate_limit endpoint does not itself consume allocation, but it can still be
    refused under a secondary rate limit, hence the optional return.
    """
    r = call_github_api("GET", "rate_limit", raise_on_rate_limit=False)
    if not isinstance(r, dict) or "rate" not in r:
        logger.warning(f"Could not read REST rate limit state: {r=}")
        return None

    return datetime.fromtimestamp(r["rate"]["reset"])


def get_graphql_api_reset_info() -> Optional[dict[str, Union[int, datetime, str]]]:
    """Return the GraphQL allocation state, or None if it could not be read."""
    ratelimit_query = Query(
        name="rateLimit",
        fields=[
            Field(name="limit"),
            Field(name="remaining"),
            Field(name="used"),
            Field(name="resetAt"),
        ],
    )

    # raise_on_rate_limit=False is essential: this probe runs *because* a call was
    # throttled, so re-entering rate limit handling here would recurse indefinitely.
    r = call_github_api(
        method="graphql",
        json={"query": Operation(type="query", queries=[ratelimit_query]).render()},
        raise_on_rate_limit=False,
    )
    rate_limit = r.get("data", {}).get("rateLimit") if isinstance(r, dict) else None
    if rate_limit is None:
        logger.warning(f"Could not read GraphQL rate limit state: {r=}")
        return None

    return {
        "remaining": rate_limit["remaining"],
        "used": rate_limit["used"],
        "resetAt": pytz.utc.localize(
            datetime.strptime(rate_limit["resetAt"], "%Y-%m-%dT%H:%M:%SZ")
        ),
    }


def is_secondary_rate_limit(payload: Any) -> bool:
    """Detect a secondary rate limit response from either the REST or GraphQL API.

    The two APIs link to different documentation anchors, so match on the shared
    substring as well as on the message text.
    """
    if not isinstance(payload, dict):
        return False

    documentation_url = payload.get("documentation_url") or ""
    message = payload.get("message") or ""

    return "secondary-rate-limits" in documentation_url or "secondary rate limit" in message


def is_retryable_response(method: str, payload: Any) -> bool:
    """Detect responses that clear by waiting: rate limits and transient API errors."""
    if not isinstance(payload, dict):
        return False

    if is_secondary_rate_limit(payload):
        return True

    message = payload.get("message") or ""
    if message.startswith("API rate limit exceeded for user ID"):
        return True

    if method.lower() != "graphql":
        return False

    errors = payload.get("errors")
    if errors:
        first_error = errors[0]
        if first_error.get("type") == "RATE_LIMITED" or first_error.get("message") in [
            "A query attribute must be specified and must be a string."
        ]:
            return True

    # A GraphQL response with no data key is an error or a server-side timeout, both
    # of which are worth retrying.
    return "data" not in payload.keys()


def request_github_api(
    method: str,
    endpoint: Optional[str] = None,
    json: Optional[Mapping[str, Union[int, str]]] = None,
    params: Optional[Mapping[str, Union[int, str]]] = None,
) -> Any:
    """Issue a single GitHub API request with no rate limit handling."""
    headers = {
        "Accept": "application/vnd.github+json",
        "Authorization": f"Bearer {os.getenv('PAT_GITHUB')}",
        "X-GitHub-Api-Version": "2022-11-28",
    }

    if method.lower() == "get":
        return create_requests_session().get(
            f"https://api.github.com/{endpoint}",
            headers=headers,
            params=params,
        )
    elif method.lower() == "graphql":
        return create_requests_session().post(
            url="https://api.github.com/graphql",
            headers=headers,
            json=json,
        )

    raise ValueError(f"Unsupported GitHub API method: {method}")


def seconds_until(target: datetime) -> float:
    """Return the seconds remaining until target, never negative."""
    now = datetime.now(pytz.utc) if target.tzinfo else datetime.now()
    return max(0.0, (target - now).total_seconds())


def get_retry_after_seconds(response: Any) -> Optional[float]:
    """Read GitHub's own back-off hint from a throttled response.

    GitHub asks clients to honour Retry-After first, then x-ratelimit-reset once the
    remaining allocation is zero. Returns None when neither header is usable.
    """
    headers = getattr(response, "headers", None) or {}

    retry_after = headers.get("Retry-After") or headers.get("retry-after")
    if retry_after:
        try:
            return max(0.0, float(retry_after))
        except (TypeError, ValueError):
            logger.warning(f"Could not parse Retry-After header: {retry_after!r}")

    if str(headers.get("x-ratelimit-remaining", "")).strip() == "0":
        reset_at = headers.get("x-ratelimit-reset")
        if reset_at is not None:
            try:
                return max(0.0, float(reset_at) - time.time())
            except (TypeError, ValueError):
                logger.warning(f"Could not parse x-ratelimit-reset header: {reset_at!r}")

    return None


def wait_for_rest_rate_limit_reset() -> None:
    """Wait until the REST allocation is available again.

    Sleeps up to the published reset time rather than in fixed polling intervals, so a
    reset that is seconds away does not cost a full poll interval.
    """
    deadline = time.monotonic() + RATE_LIMIT_MAX_WAIT_SECONDS
    while time.monotonic() < deadline:
        reset_time = get_rest_api_reset_time()
        if reset_time is None:
            logger.info("REST rate limit query was refused, continuing to wait...")
            sleep_seconds = float(RATE_LIMIT_POLL_SECONDS)
        elif reset_time <= datetime.now():
            return
        else:
            logger.info(f"Waiting until {reset_time} for REST allocation to reset...")
            sleep_seconds = seconds_until(reset_time)

        time.sleep(min(max(sleep_seconds, RATE_LIMIT_MIN_SLEEP_SECONDS), RATE_LIMIT_POLL_SECONDS))

    raise GitHubAPIRateLimitError(
        f"REST allocation still exhausted after {RATE_LIMIT_MAX_WAIT_SECONDS} seconds."
    )


def wait_for_graphql_rate_limit_reset() -> None:
    """Wait until the GraphQL allocation is available again."""
    deadline = time.monotonic() + RATE_LIMIT_MAX_WAIT_SECONDS
    while time.monotonic() < deadline:
        reset_info = get_graphql_api_reset_info()
        if reset_info is None:
            logger.info("GraphQL rate limit query was refused, continuing to wait...")
            sleep_seconds = float(RATE_LIMIT_POLL_SECONDS)
        elif int(reset_info["remaining"]) > 0:  # type: ignore[arg-type]
            return
        else:
            logger.info(f"Waiting until {reset_info['resetAt']} UTC...")
            sleep_seconds = seconds_until(reset_info["resetAt"])  # type: ignore[arg-type]

        time.sleep(min(max(sleep_seconds, RATE_LIMIT_MIN_SLEEP_SECONDS), RATE_LIMIT_POLL_SECONDS))

    raise GitHubGraphqlRateLimitError(
        f"GraphQL allocation still exhausted after {RATE_LIMIT_MAX_WAIT_SECONDS} seconds."
    )


def call_github_api(
    method: str,
    endpoint: Optional[str] = None,
    json: Optional[Mapping[str, Union[int, str]]] = None,
    params: Optional[Mapping[str, Union[int, str]]] = None,
    raise_on_rate_limit: bool = True,
) -> Any:
    """Call the GitHub REST or GraphQL API, waiting out any rate limits.

    Set raise_on_rate_limit to False to receive the raw payload instead of triggering
    rate limit handling; the rate limit probes rely on this to avoid recursing.
    """
    secondary_rate_limit_retries = 0
    transient_server_error_retries = 0

    for attempt in range(MAX_RETRIES + 1):
        r = request_github_api(method=method, endpoint=endpoint, json=json, params=params)

        # Checked before parsing, as gateway errors carry an HTML body rather than JSON.
        if r.status_code in TRANSIENT_SERVER_ERROR_STATUS_CODES:
            transient_server_error_retries += 1
            if transient_server_error_retries > TRANSIENT_SERVER_ERROR_MAX_RETRIES:
                raise GitHubAPIError(
                    f"GitHub API still returning status {r.status_code} after "
                    f"{TRANSIENT_SERVER_ERROR_MAX_RETRIES} retries: {r.text[:200]!r}"
                )

            backoff_seconds = TRANSIENT_SERVER_ERROR_BACKOFF_SECONDS * 2 ** (
                transient_server_error_retries - 1
            )
            logger.warning(
                f"GitHub API returned status {r.status_code}, retrying in "
                f"{backoff_seconds} seconds..."
            )
            time.sleep(backoff_seconds)
            continue

        # Abuse protections can return a non-JSON body (e.g. an HTML 401). Guard the parse
        # so it surfaces as a diagnosable error rather than a bare JSONDecodeError.
        try:
            payload = r.json()
        except ValueError as exc:
            raise GitHubAPIError(
                f"GitHub API returned a non-JSON body (status {r.status_code}): "
                f"{r.text[:200]!r}"
            ) from exc

        # A 401 is an authentication failure (expired/insufficient PAT, or abuse
        # protection demanding auth). It never clears by waiting, so fail fast instead of
        # letting the data-less body be mistaken for a retryable rate limit.
        if r.status_code == 401:
            raise GitHubAPIError(f"GitHub API authentication failed (status 401): {payload}")

        if not raise_on_rate_limit or not is_retryable_response(method, payload):
            logger.debug(f"Response: {r.status_code} {r.reason}")
            return payload

        logger.warning(f"Error detected on attempt {attempt + 1}, returned data: {payload=}")

        if is_secondary_rate_limit(payload):
            secondary_rate_limit_retries += 1
            if secondary_rate_limit_retries > SECONDARY_RATE_LIMIT_MAX_RETRIES:
                raise GitHubSecondaryRateLimitError(
                    f"Still secondary rate limited after {SECONDARY_RATE_LIMIT_MAX_RETRIES} retries."
                )

            # Prefer GitHub's own hint; fall back to exponential back-off when the
            # response carries no usable header.
            backoff_seconds = get_retry_after_seconds(r)
            if backoff_seconds is None:
                backoff_seconds = SECONDARY_RATE_LIMIT_BACKOFF_SECONDS * 2 ** (
                    secondary_rate_limit_retries - 1
                )
            backoff_seconds = min(
                max(backoff_seconds, RATE_LIMIT_MIN_SLEEP_SECONDS),
                SECONDARY_RATE_LIMIT_MAX_BACKOFF_SECONDS,
            )
            logger.info(f"Secondary rate limit hit, retrying in {backoff_seconds:.0f} seconds...")
            time.sleep(backoff_seconds)
        else:
            wait_started = time.monotonic()
            if method.lower() == "graphql":
                wait_for_graphql_rate_limit_reset()
            else:
                wait_for_rest_rate_limit_reset()

            # The wait returns immediately when the allocation is already healthy, so
            # enforce a floor to stop a persistently retryable response spinning.
            remaining_floor = RATE_LIMIT_MIN_SLEEP_SECONDS - (time.monotonic() - wait_started)
            if remaining_floor > 0:
                time.sleep(remaining_floor)

    raise GitHubAPIRateLimitError(
        f"GitHub API still returning retryable errors after {MAX_RETRIES} retries."
    )


def extract_graphql_page(
    payload: Any,
    parent_field: str,
    connection_field: str,
    label: str,
) -> tuple[List[Any], Optional[str]]:
    """Read the nodes and next cursor from one GraphQL connection page.

    Returns (nodes, end_cursor). A partial response (e.g. a FORBIDDEN/NOT_FOUND error)
    nulls the parent object while still returning HTTP 200 with an errors array; in that
    case this returns ([], None) after logging, so the caller skips the resource rather
    than crashing on a null subscript. Null edges or nodes within a page are skipped too.
    """
    data = payload.get("data") if isinstance(payload, dict) else None
    parent = data.get(parent_field) if isinstance(data, dict) else None
    if parent is None:
        errors = payload.get("errors") if isinstance(payload, dict) else None
        logger.warning(
            f"No {parent_field!r} data returned for {label}; skipping. GraphQL errors: {errors}"
        )
        return [], None

    connection = parent[connection_field]
    end_cursor: Optional[str] = connection["pageInfo"]["endCursor"]
    nodes: List[Any] = []
    for edge in connection["edges"]:
        if edge is None or edge.get("node") is None:
            logger.warning(f"Skipping null edge for {label}.")
            continue
        nodes.append(edge["node"])
    return nodes, end_cursor


# Medium sits behind Cloudflare bot management, which challenges clients whose TLS
# fingerprint does not match their User-Agent. curl_cffi impersonates a real browser's
# TLS/HTTP2 handshake and headers. Cloudflare's verdict per fingerprint changes over time
# (edge passed every probe on 2026-11-20 and was challenged on every request a week later
# while the others passed), so on a challenge the next fingerprint is tried, and the one
# that works stays active for the rest of the run.
MEDIUM_BROWSER_IMPERSONATIONS = ("chrome", "firefox", "safari", "edge")


@dataclass
class _ImpersonationState:
    index: int = 0


_medium_impersonation = _ImpersonationState()


def get_medium_impersonation() -> str:
    return MEDIUM_BROWSER_IMPERSONATIONS[_medium_impersonation.index]


# Author pages are fetched from a thread pool, so rotation must be atomic.
_medium_impersonation_lock = threading.Lock()


def rotate_medium_impersonation(challenged: str) -> str:
    """Move past the challenged fingerprint (wrapping around) and return the active one.

    A no-op if another thread already rotated away from it, so concurrent challenges on
    the same fingerprint advance the rotation once rather than skipping working ones.
    """
    with _medium_impersonation_lock:
        if get_medium_impersonation() == challenged:
            _medium_impersonation.index = (_medium_impersonation.index + 1) % len(
                MEDIUM_BROWSER_IMPERSONATIONS
            )
        return get_medium_impersonation()


@lru_cache
def _create_impersonated_session(impersonate: str) -> curl_requests.Session:
    logger.info(f"Creating re-usable requests session impersonating '{impersonate}'...")
    return curl_requests.Session(impersonate=impersonate)


def create_requests_session() -> curl_requests.Session:
    """Shared session using the currently active browser fingerprint."""
    return _create_impersonated_session(get_medium_impersonation())


def is_cloudflare_challenge(response: Any) -> bool:
    return response.status_code == 403 and "<title>Just a moment...</title>" in response.text


def medium_request(method: str, url: str, **kwargs: Any) -> Any:
    """Send a request to Medium, trying each fingerprint once until one is not challenged.

    Returns the last response, which is still a challenge if every fingerprint was.
    """
    for _ in MEDIUM_BROWSER_IMPERSONATIONS:
        impersonation = get_medium_impersonation()
        response = _create_impersonated_session(impersonation).request(method, url, **kwargs)
        if not is_cloudflare_challenge(response):
            break
        logger.warning(
            f"Cloudflare challenged the '{impersonation}' fingerprint, "
            f"switching to '{rotate_medium_impersonation(impersonation)}'."
        )
    return response


@lru_cache
def get_environment() -> str:
    if os.getenv("CICD_RUN") == "True":
        env = "dev"
    else:
        env = "prod"

    logger.info(f"Running on environment: {env}")

    return env


@lru_cache
def get_extracted_at() -> datetime:
    return datetime.utcnow()


@lru_cache
def get_extracted_at_epoch() -> int:
    return int((datetime.utcnow() - datetime(1970, 1, 1)).total_seconds())


@lru_cache
def get_extraction_id() -> str:
    return str(uuid.uuid4())


def get_ingestion_lookback_days(default_lookback_days: int = 7) -> int:
    # INGESTION_LOOKBACK_WINDOW is "" when action is triggered from main branch
    try:
        return int(os.getenv("INGESTION_LOOKBACK_WINDOW", default_lookback_days))
    except ValueError:
        return default_lookback_days


@lru_cache
def get_output_dir() -> str:
    if get_environment() == "prod":
        dir = "./output/landing_zone"
    else:
        dir = "./local_output/landing_zone"

    return dir


@lru_cache
def get_json_content(domain: str) -> List[Mapping[str, Union[str, int]]]:
    contents = []
    for file_name in glob(f"{get_output_dir()}/domain={domain}/*/*/*.json"):
        with open(file_name) as f:
            d = json.loads(f.read())
            for x in d:
                x["file_name"] = file_name
        contents += d

    logger.info(f"Read {len(contents)} blogs from json files")
    return contents


def dbt_invoke(dbt_cli_args: List[str], suppress_log: bool = False) -> dbtRunnerResult:
    """
    Takes a list of dbt command line arguments and calls `invoke` with
    a custom callback that makes logs available.
    """

    def capture_dbt_log(event: EventMsg, log_level: int, suppress_log: bool) -> None:
        from utils.logger import logger  # needs to be inside callback function

        # Small clean up of event data from dbt
        cleaned_info = {
            "level": event.info.level,
            "msg": event.info.msg,
            "name": event.info.name,
            "time": datetime.fromtimestamp(
                event.info.ts.seconds + (event.info.ts.nanos * (10**-9))
            ),
        }

        log_level_map = {
            "debug": 10,
            "info": 20,
            "warn": 30,
            "error": 40,
        }

        # This callback runs for every log message, we want to only log events
        # that have a log level >= the log level the package is running with.
        if suppress_log is False and log_level <= log_level_map[cleaned_info["level"]]:
            # i.e log message
            if cleaned_info["level"] == "debug":
                logger.debug(cleaned_info["msg"])
            elif cleaned_info["level"] == "info":
                logger.info(cleaned_info["msg"])
            elif cleaned_info["level"] == "warn":
                logger.warning(cleaned_info["msg"])
            elif cleaned_info["level"] == "error":
                logger.error(cleaned_info["msg"])

    standard_cli_args = [
        "--project-dir",
        os.getenv("DBT_PROJECT_DIR"),
        "--profiles-dir",
        os.getenv("DBT_PROFILES_DIR"),
        "--log-level",
        "none",  # logger will be handled by callback function
    ]
    args_to_pass = dbt_cli_args + standard_cli_args

    logger.info(f"Calling `dbtRunner.invoke` with args: {args_to_pass}")

    res = dbtRunner(
        callbacks=[
            partial(
                capture_dbt_log,
                log_level=logger.getEffectiveLevel(),
                suppress_log=suppress_log,
            )
        ]
    ).invoke(args_to_pass)

    if not res.success:
        raise RuntimeError(f"dbt_invoke failed with args: {dbt_cli_args}")
    return res


class MediumGraphQLError(Exception):
    """Medium's GraphQL endpoint returned an unusable (non-JSON or error) response."""


@retry(delay=5, tries=5)
def medium_post_graphql_request(
    headers: dict[str, str], json: list[dict[str, Collection[str]]]
) -> dict[str, Any]:
    # Each attempt tries every fingerprint; @retry then backs off and cycles through again.
    response = medium_request("POST", "https://medium.com/_/graphql", headers=headers, json=json)

    # Medium intermittently blocks/throttles unauthenticated GraphQL requests, returning
    # an empty or HTML body instead of JSON. Surface the status and a body snippet so the
    # cause is diagnosable rather than a bare JSONDecodeError.
    if not response.ok:
        raise MediumGraphQLError(
            f"Medium GraphQL request failed with status {response.status_code}: "
            f"{response.text[:200]!r}"
        )

    try:
        # requests raises a JSONDecodeError (a ValueError subclass) on an empty/HTML body.
        return response.json()  # type: ignore[no-any-return]
    except ValueError as exc:
        raise MediumGraphQLError(
            f"Medium GraphQL returned a non-JSON body (status {response.status_code}): "
            f"{response.text[:200]!r}"
        ) from exc


def save_to_landing_zone(data: List[Dict[str, object]], file_name: str) -> None:
    file_name = f"{get_output_dir()}/{file_name}"
    logger.info(f"Saving {len(data)} entries to {file_name}...")

    Path(file_name[: file_name.rfind("/")]).mkdir(parents=True, exist_ok=True)
    with open(file_name, "w", encoding="utf-8") as f_write:
        json.dump(
            data,
            f_write,
            ensure_ascii=False,
            indent=4,
            default=str,
        )
