import re
from enum import StrEnum

_SAFE_PARAM = re.compile(r"[a-z0-9_]+")


class Endpoint(StrEnum):
    """TBA API v3 path templates."""

    STATUS = "/status"
    TEAMS = "/teams/{page}"
    EVENTS = "/events/{year}"
    DISTRICTS = "/districts/{year}"
    EVENT_TEAMS = "/event/{event_key}/teams/keys"
    EVENT_MATCHES = "/event/{event_key}/matches"
    EVENT_RANKINGS = "/event/{event_key}/rankings"
    EVENT_ALLIANCES = "/event/{event_key}/alliances"
    EVENT_AWARDS = "/event/{event_key}/awards"

    def path(self, **params: str | int) -> str:
        """`Endpoint.EVENT_MATCHES.path(event_key="2025wasno")` -> `/event/2025wasno/matches`."""
        values = {name: str(value) for name, value in params.items()}
        if bad := [v for v in values.values() if not _SAFE_PARAM.fullmatch(v)]:
            raise ValueError(f"{self.name}: invalid path params {bad}")
        try:
            return self.value.format(**values)
        except KeyError as exc:
            raise ValueError(f"{self.name}: missing path param {exc}") from None
