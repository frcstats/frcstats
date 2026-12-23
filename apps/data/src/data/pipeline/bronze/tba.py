"""Bronze for TBA: every response exactly as TBA sent it, append-only.

`bronze.tba` gets a row each time a URL's response changes: a 200 with a new ETag,
or a 404 where there was data. The newest row per URL is its current response.
"""

import itertools
import json
import logging
from collections import Counter
from collections.abc import Sequence
from typing import Any

import dataframely as dy
import polars as pl

from data import lake
from data.sources.tba import Endpoint, TBAClient

logger = logging.getLogger(__name__)


class TBAResponses(dy.Schema):
    path = dy.String(nullable=False)
    endpoint = dy.String(nullable=False)
    season = dy.Int16(nullable=True)
    status = dy.Int16(nullable=False)
    etag = dy.String(nullable=True)
    fetched_at = dy.Datetime(nullable=False, time_zone="UTC", time_unit="us")
    body = dy.String(nullable=True)


TBA = lake.Table("bronze.tba", TBAResponses, partition_by=TBAResponses.season.name)


def _stored(season: int | None) -> pl.LazyFrame:
    """Rows for one season, or those without one. Reads only that partition."""
    column = pl.col("season")
    return pl.scan_delta(lake.table(TBA)).filter(
        column.is_null() if season is None else column == season
    )


def _latest_json(path: str, season: int | None = None) -> Any:
    """The current body stored for `path`; None if it is missing or a 404."""
    rows = (
        _stored(season)
        .filter(pl.col("path") == path)
        .sort("fetched_at")
        .select("body")
        .collect()
    )
    body = rows["body"].last() if rows.height else None
    return json.loads(body) if isinstance(body, str) else None


def _fetch(
    client: TBAClient,
    requests: Sequence[tuple[Endpoint, str]],
    season: int | None = None,
) -> Counter[int]:
    """Append the responses that changed, even if a request fails. Counts by status."""
    stored = (
        _stored(season)
        .filter(pl.col("path").is_in([path for _, path in requests]))
        .sort("fetched_at")
        .unique("path", keep="last")
        .select("path", "status", "etag")
        .collect()
    )
    previous = {path: (status, etag) for path, status, etag in stored.iter_rows()}
    counts: Counter[int] = Counter()
    rows: list[dict[str, Any]] = []

    try:
        for i, (endpoint, path) in enumerate(requests, start=1):
            prev_status, prev_etag = previous.get(path, (None, None))
            res = client.get(path, etag=prev_etag)
            counts[res.status] += 1
            if res.status == 200 or (res.status == 404 and prev_status != 404):
                rows.append(
                    {
                        "path": path,
                        "endpoint": endpoint.name,
                        "season": season,
                        "status": res.status,
                        "etag": res.etag,
                        "fetched_at": res.fetched_at,
                        "body": res.body.decode() if res.body is not None else None,
                    }
                )
            if i % 100 == 0:
                logger.info("fetched %d/%d (%s)", i, len(requests), dict(counts))
    finally:
        if rows:
            frame = pl.DataFrame(rows, infer_schema_length=None)
            valid = TBA.schema.validate(frame, cast=True)
            valid.write_delta(lake.table(TBA), mode="append")

    return counts


def fetch_status(client: TBAClient) -> Counter[int]:
    """Fetch `/status`."""
    return _fetch(client, [(Endpoint.STATUS, Endpoint.STATUS.path())])


def fetch_teams(client: TBAClient) -> Counter[int]:
    """Fetch `/teams/{page}` until TBA returns an empty page."""
    counts: Counter[int] = Counter()
    for page in itertools.count():
        path = Endpoint.TEAMS.path(page=page)
        counts += _fetch(client, [(Endpoint.TEAMS, path)])
        if not _latest_json(path):
            break
    return counts


def fetch_events(client: TBAClient, season: int) -> Counter[int]:
    """Fetch `/events/{year}` and `/districts/{year}` for one season."""
    requests = [
        (endpoint, endpoint.path(year=season))
        for endpoint in (Endpoint.EVENTS, Endpoint.DISTRICTS)
    ]
    return _fetch(client, requests, season)


def fetch_event_details(client: TBAClient, season: int) -> tuple[Counter[int], int]:
    """Fetch every endpoint for each stored event. Also returns the number of events."""
    path = Endpoint.EVENTS.path(year=season)
    events = _latest_json(path, season)
    if events is None:
        raise LookupError(f"{path} is not stored yet; fetch the season's events first")
    keys = sorted(event["key"] for event in events)

    requests = [
        (endpoint, endpoint.path(event_key=key))
        for key in keys
        for endpoint in (
            Endpoint.EVENT_TEAMS,
            Endpoint.EVENT_MATCHES,
            Endpoint.EVENT_RANKINGS,
            Endpoint.EVENT_ALLIANCES,
            Endpoint.EVENT_AWARDS,
        )
    ]
    return _fetch(client, requests, season), len(keys)
