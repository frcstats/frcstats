import logging
import random
import re
import time
from datetime import UTC, datetime
from email.utils import mktime_tz, parsedate_tz
from typing import Literal, Self

import httpx
from pydantic import BaseModel, ConfigDict, Field

from .settings import TBASettings

logger = logging.getLogger(__name__)

BASE_URL = "https://www.thebluealliance.com/api/v3"

type Status = Literal[200, 304, 404]


class RawResponse(BaseModel):
    """A TBA response as raw bytes; `body` is set only for 200."""

    model_config = ConfigDict(frozen=True)

    path: str
    status: Status
    body: bytes | None = Field(default=None, repr=False)
    etag: str | None = None
    max_age: int | None = None
    fetched_at: datetime


class TBAError(Exception):
    """Base for TBA failures; raised directly for statuses the client does not handle.

    `args` holds every constructor argument, so errors survive pickling (process pools).
    """

    def __init__(self, message: str, path: str, status: int | None = None) -> None:
        super().__init__(message, path, status)
        self.path = path
        self.status = status

    def __str__(self) -> str:
        return f"{self.args[0]} ({self.path})"


class TBAAuthError(TBAError):
    """The API key was rejected (401/403); retrying will not help."""


class TBATransientError(TBAError):
    """TBA was unreachable, overloaded or rate limiting; trying later may work."""

    def __init__(
        self,
        message: str,
        path: str,
        status: int | None = None,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message, path, status)
        self.args = (message, path, status, retry_after)
        self.retry_after = retry_after


class TBAClient:
    """Synchronous, thread-safe TBA API v3 client.

    Retries 408, 429, 5xx and network errors before raising `TBATransientError`.
    """

    def __init__(self, settings: TBASettings | None = None) -> None:
        self._settings = settings or TBASettings()
        self._http = httpx.Client(
            base_url=BASE_URL,
            headers={"X-TBA-Auth-Key": self._settings.api_key.get_secret_value()},
            timeout=self._settings.timeout_s,
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self._http.close()

    def get(self, path: str, etag: str | None = None) -> RawResponse:
        settings = self._settings
        headers = {"If-None-Match": etag} if etag else {}
        attempt = 0

        while True:
            status: int | None = None
            cause: httpx.RequestError | None = None
            retry_after: float | None = None
            try:
                response = self._http.get(path, headers=headers)
            except httpx.RequestError as exc:
                cause = exc
            else:
                match response.status_code:
                    case 200 | 304 | 404 as ok:
                        max_age = re.search(
                            r"max-age=(\d+)",
                            response.headers.get("Cache-Control", ""),
                        )

                        return RawResponse(
                            path=path,
                            status=ok,
                            body=response.content if ok == 200 else None,
                            etag=response.headers.get("ETag")
                            or (etag if ok == 304 else None),
                            max_age=int(max_age.group(1)) if max_age else None,
                            fetched_at=datetime.now(UTC),
                        )
                    case 401 | 403 as status:
                        raise TBAAuthError("API key rejected", path=path, status=status)
                    case status if status in (408, 429) or status >= 500:
                        header = response.headers.get("Retry-After", "")
                        if header.isdigit():
                            retry_after = float(header)
                        elif date := parsedate_tz(header):
                            retry_after = max(mktime_tz(date) - time.time(), 0) or None
                    case status:
                        raise TBAError(
                            f"unexpected status {status}", path=path, status=status
                        )

            failure = f"request failed: {cause!r}" if cause else f"status {status}"
            limit = settings.max_retry_wait_s
            if retry_after is not None and retry_after > limit:
                raise TBATransientError(
                    f"{failure}, Retry-After {retry_after:.0f}s is over the {limit:.0f}s limit",
                    path=path,
                    status=status,
                    retry_after=retry_after,
                )
            if attempt >= settings.max_retries:
                raise TBATransientError(
                    f"{failure} after {attempt + 1} attempts",
                    path=path,
                    status=status,
                    retry_after=retry_after,
                ) from cause

            if retry_after is not None:
                wait = retry_after
            else:
                wait = random.uniform(
                    0, min(settings.backoff_base_s * 2**attempt, limit)
                )
            attempt += 1
            logger.warning(
                "%s (%s); retry %d/%d in %.1fs",
                failure,
                path,
                attempt,
                settings.max_retries,
                wait,
            )
            time.sleep(wait)
