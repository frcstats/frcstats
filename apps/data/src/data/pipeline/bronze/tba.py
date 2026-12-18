"""Bronze for TBA: every response exactly as TBA sent it, append-only.

`bronze.tba` gets a row each time a URL's response changes: a 200 with a new ETag,
or a 404 where there was data. A 304 writes nothing. `bronze.tba_latest` is the
newest row per URL.
"""

import itertools
import json
import logging
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import dataframely as dy
import polars as pl

from data.lake import Lake, LakeTable
from data.sources.tba import Endpoint, RawResponse, TBAClient

logger = logging.getLogger(__name__)

FIRST_SEASON = 1992
EVENT_ENDPOINTS = (
    Endpoint.EVENT_TEAMS,
    Endpoint.EVENT_MATCHES,
    Endpoint.EVENT_RANKINGS,
    Endpoint.EVENT_ALLIANCES,
    Endpoint.EVENT_AWARDS,
)


class TBAResponses(dy.Schema):
    path = dy.String(nullable=False)
    endpoint = dy.String(nullable=False)
    season = dy.Int16(nullable=True)
    status = dy.Int16(nullable=False)
    etag = dy.String(nullable=True)
    fetched_at = dy.Datetime(nullable=False, time_zone="UTC", time_unit="us")
    body = dy.String(nullable=True)


TBA = LakeTable("bronze.tba", TBAResponses, partition_by="season")
LATEST = "bronze.tba_latest"


@dataclass(frozen=True)
class Request:
    endpoint: Endpoint
    path: str
    season: int | None


def request(
    endpoint: Endpoint, season: int | None = None, **params: str | int
) -> Request:
    return Request(endpoint, endpoint.path(**params), season)


def season_requests(season: int) -> list[Request]:
    return [
        request(Endpoint.EVENTS, season, year=season),
        request(Endpoint.DISTRICTS, season, year=season),
    ]


def event_requests(season: int, event_keys: Sequence[str]) -> list[Request]:
    return [
        request(endpoint, season, event_key=key)
        for key in event_keys
        for endpoint in EVENT_ENDPOINTS
    ]


def setup(lake: Lake) -> None:
    """Create the bronze table and its latest view if they are missing."""
    lake.create(TBA)
    lake.execute(f"""
        CREATE VIEW IF NOT EXISTS {LATEST} AS
        SELECT * FROM {TBA.name}
        QUALIFY row_number() OVER (PARTITION BY path ORDER BY fetched_at DESC) = 1
    """)


def _latest_versions(lake: Lake, paths: list[str]) -> dict[str, tuple[int, str | None]]:
    """The latest status and ETag stored for each of `paths`."""
    result = lake.query(
        f"SELECT path, status, etag FROM {LATEST} WHERE list_contains(?, path)", [paths]
    )
    return {path: (status, etag) for path, status, etag in result.iter_rows()}


def _row(req: Request, res: RawResponse) -> dict[str, Any]:
    return {
        "path": req.path,
        "endpoint": req.endpoint.name,
        "season": req.season,
        "status": res.status,
        "etag": res.etag,
        "fetched_at": res.fetched_at,
        "body": res.body.decode() if res.body is not None else None,
    }


def fetch(
    client: TBAClient, lake: Lake, requests: Sequence[Request], *, batch_size: int = 100
) -> Counter[int]:
    """Fetch each request with its latest ETag and append what changed. Counts by status."""
    latest = _latest_versions(lake, [req.path for req in requests])
    counts: Counter[int] = Counter()
    rows: list[dict[str, Any]] = []

    for i, req in enumerate(requests, start=1):
        prev_status, prev_etag = latest.get(req.path, (None, None))
        res = client.get(req.path, etag=prev_etag)
        counts[res.status] += 1
        if res.status == 200 or (res.status == 404 and prev_status != 404):
            rows.append(_row(req, res))
        if len(rows) >= batch_size:
            lake.append(TBA, pl.DataFrame(rows))
            rows.clear()
        if i % 100 == 0:
            logger.info("fetched %d/%d (%s)", i, len(requests), dict(counts))

    lake.append(TBA, pl.DataFrame(rows))
    return counts


def _latest_json(lake: Lake, path: str) -> Any:
    """The latest body stored for `path`, parsed; None if never fetched or a 404."""
    result = lake.query(f"SELECT body FROM {LATEST} WHERE path = ?", [path])
    body = None if result.is_empty() else result.item()
    return None if body is None else json.loads(body)


def fetch_teams(client: TBAClient, lake: Lake) -> Counter[int]:
    """Fetch `/teams/{page}` until TBA returns an empty page."""
    counts: Counter[int] = Counter()
    for page in itertools.count():
        req = request(Endpoint.TEAMS, page=page)
        counts += fetch(client, lake, [req])
        if not _latest_json(lake, req.path):
            break
    return counts


def event_keys(lake: Lake, season: int) -> list[str]:
    events = _latest_json(lake, Endpoint.EVENTS.path(year=season)) or []
    return sorted(event["key"] for event in events)
