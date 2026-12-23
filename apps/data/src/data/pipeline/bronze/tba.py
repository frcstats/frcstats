"""Bronze for TBA: every response exactly as TBA sent it, append-only.

`bronze.tba` gets a row each time a URL's response changes: a 200 with a new ETag,
or a 404 where there was data. The newest row per URL is its current response.
"""

import itertools
import json
import logging
from collections import Counter
from collections.abc import Sequence
from datetime import date, timedelta
from typing import Any

import dataframely as dy
import polars as pl

from data import lake
from data.sources.tba import (
    Endpoint,
    TBAAuthError,
    TBAClient,
    TBAError,
    TBATransientError,
)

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
) -> tuple[Counter[int], list[TBAError]]:
    """Append the responses that changed. Returns counts by status, and the failures.

    A failed request does not stop the rest, unless they would fail too: the key is
    rejected, TBA asks to wait, or over 5 in a row fail (one event has 5 endpoints).
    """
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
    errors: list[TBAError] = []
    failed_in_a_row = 0
    rows: list[dict[str, Any]] = []

    try:
        for i, (endpoint, path) in enumerate(requests, start=1):
            prev_status, prev_etag = previous.get(path, (None, None))
            try:
                res = client.get(path, etag=prev_etag)
            except TBAError as exc:
                logger.warning("skipped: %s", exc)
                errors.append(exc)
                failed_in_a_row += 1
                told_to_wait = isinstance(exc, TBATransientError) and (
                    exc.status == 429 or exc.retry_after
                )
                if isinstance(exc, TBAAuthError) or told_to_wait or failed_in_a_row > 5:
                    raise
                continue
            failed_in_a_row = 0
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

    return counts, errors


def _raise_failed(errors: list[TBAError]) -> None:
    """Raise one error for all of them: a transient one if any, as it can be retried."""
    if errors:
        error = next((e for e in errors if isinstance(e, TBATransientError)), errors[0])
        error.add_note(f"{len(errors)} failed: {', '.join(e.path for e in errors)}")
        raise error


def fetch_teams(client: TBAClient) -> Counter[int]:
    """Fetch `/teams/{page}` until TBA returns an empty page."""
    counts: Counter[int] = Counter()
    for page in itertools.count():
        path = Endpoint.TEAMS.path(page=page)
        page_counts, errors = _fetch(client, [(Endpoint.TEAMS, path)])
        _raise_failed(errors)
        counts += page_counts
        if not _latest_json(path):
            break
    return counts


def event_keys(season: int, ongoing_on: date | None = None) -> list[str]:
    """Stored events of a season, or only those ongoing on a date.

    Event dates are local to the event, so "ongoing" allows a day either side.
    """
    events = _latest_json(Endpoint.EVENTS.path(year=season), season) or []
    if ongoing_on is not None:
        day = timedelta(days=1)
        events = [
            event
            for event in events
            if date.fromisoformat(event["start_date"]) - day
            <= ongoing_on
            <= date.fromisoformat(event["end_date"]) + day
        ]
    return sorted(event["key"] for event in events)


def fetch_season(
    client: TBAClient, season: int, ongoing_on: date | None = None
) -> tuple[Counter[int], int]:
    """Fetch a season's events and districts, then every endpoint for each event.

    `ongoing_on` limits the second step to events ongoing on that date. Also returns
    the number of events. Raises for failed requests only after trying them all.
    """
    counts, errors = _fetch(
        client,
        [
            (endpoint, endpoint.path(year=season))
            for endpoint in (Endpoint.EVENTS, Endpoint.DISTRICTS)
        ],
        season,
    )
    keys = event_keys(season, ongoing_on)
    event_counts, event_errors = _fetch(
        client,
        [
            (endpoint, endpoint.path(event_key=key))
            for key in keys
            for endpoint in (
                Endpoint.EVENT_TEAMS,
                Endpoint.EVENT_MATCHES,
                Endpoint.EVENT_RANKINGS,
                Endpoint.EVENT_ALLIANCES,
                Endpoint.EVENT_AWARDS,
            )
        ],
        season,
    )
    _raise_failed(errors + event_errors)
    return counts + event_counts, len(keys)
