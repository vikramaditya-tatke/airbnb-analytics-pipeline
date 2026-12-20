"""Two-phase source discovery: identify TracingInsights files, then finalize paths per entity."""

from functools import cached_property
from typing import Any, Self

import httpx
import orjson
import structlog
from airflow.sdk.exceptions import AirflowFailException

from .constants import (
    DRIVER_META_TIMEOUT_SECONDS,
    ENTITY_PATTERNS,
    GITHUB_TREE_URL_TEMPLATE,
    SESSION_NAME_MAP,
    STATS_URL_TEMPLATE,
)

_log = structlog.get_logger(component="clickf1.source_structure")


class TracingInsightsDiscovery:
    """Context-managed source discovery for one (season, month) slice of TracingInsights."""

    def __init__(self, season: int, month: int) -> None:
        self.season = season
        self.month = month
        self._http_client = httpx.Client(
            headers={"User-Agent": "clickf1", "Accept": "application/vnd.github+json"},
            timeout=DRIVER_META_TIMEOUT_SECONDS,
            transport=httpx.HTTPTransport(retries=3),
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self._http_client.close()

    @cached_property
    def races(self) -> list[dict[str, Any]]:
        response = self._make_request(STATS_URL_TEMPLATE.format(season=self.season))
        payload = self._parse_response(response)
        races: list[dict[str, Any]] = payload["MRData"]["RaceTable"]["Races"]
        return races

    @cached_property
    def schedule(self) -> dict[str, int]:
        month_prefix = f"{self.season:04d}-{self.month:02d}-"
        schedule = {
            race["raceName"].strip().lower(): int(race["round"])
            for race in self.races
            if race["date"].startswith(month_prefix)
        }
        return schedule

    @cached_property
    def repo_root_directories(self) -> list[dict[str, Any]]:
        url = GITHUB_TREE_URL_TEMPLATE.format(season=self.season, ref="main")
        response = self._make_request(url)
        tree = self._parse_response(response)["tree"]
        directories = [entry for entry in tree if entry["type"] == "tree"]
        return directories

    @cached_property
    def round_lookups(self) -> tuple[dict[str, int], dict[str, str]]:
        round_lookup: dict[str, int] = {}
        grand_prix_shas: dict[str, str] = {}
        for entry in self.repo_root_directories:
            if round_number := self._match_round(entry["path"]):
                grand_prix = entry["path"]
                round_lookup[grand_prix] = round_number
                grand_prix_shas[grand_prix] = entry["sha"]
        return round_lookup, grand_prix_shas

    def fetch_paths(self) -> list[str]:
        _, grand_prix_shas = self.round_lookups
        paths: list[str] = []
        for grand_prix, tree_sha in grand_prix_shas.items():
            url = GITHUB_TREE_URL_TEMPLATE.format(season=self.season, ref=tree_sha)
            response = self._make_request(url, recursive="1")
            tree = self._parse_response(response)["tree"]
            grand_prix_paths = [
                f"{grand_prix}/{item['path']}"
                for item in tree
                if item["type"] == "blob" and item["path"].endswith(".json")
            ]
            paths.extend(grand_prix_paths)
        return paths

    def identify(self) -> dict[str, Any]:
        """Stage 1: Discover TracingInsights JSON file paths for (season, month)."""
        if not self.schedule:
            empty = {"season": self.season, "month": self.month, "round_lookup": {}, "paths": []}
            return empty
        round_lookup, _ = self.round_lookups
        paths = self.fetch_paths()
        _log.info(
            "source.identified",
            season=self.season,
            month=self.month,
            rounds=len(round_lookup),
            files=len(paths),
        )
        result = {
            "season": self.season,
            "month": self.month,
            "round_lookup": round_lookup,
            "paths": paths,
        }
        return result

    def _make_request(self, url: str, **params: str) -> httpx.Response:
        try:
            response = self._http_client.get(url, params=params or None)
            response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            status_code = exc.response.status_code
            _log.error(
                "http.status_error",
                url=str(exc.request.url),
                status_code=status_code,
                rate_limit_remaining=exc.response.headers.get("X-RateLimit-Remaining"),
            )
            if status_code < 500 and status_code != 429:
                raise AirflowFailException(
                    f"Non-retryable HTTP {status_code} for {exc.request.url}"
                ) from exc
            raise
        except httpx.RequestError as exc:
            _log.error("http.request_error", url=str(exc.request.url), error=str(exc))
            raise
        return response

    @staticmethod
    def _parse_response(response: httpx.Response) -> dict[str, Any]:
        payload: dict[str, Any] = orjson.loads(response.content)
        return payload

    def _match_round(self, grand_prix: str) -> int | None:
        normalized_name = grand_prix.strip().lower()
        matched_round = self.schedule.get(normalized_name) or next(
            (
                round_number
                for race_name, round_number in self.schedule.items()
                if race_name in normalized_name or normalized_name in race_name
            ),
            None,
        )
        return matched_round


def finalize_source_structure(raw_structure: dict[str, Any]) -> dict[str, Any]:
    """Stage 2: Group discovered paths by entity type and return the extraction manifest."""
    paths = raw_structure["paths"]
    entities: dict[str, list[str]] = {}
    for entity, pattern in ENTITY_PATTERNS.items():
        matched_paths = [
            path
            for path in paths
            if (match := pattern.match(path)) and match["session"].strip() in SESSION_NAME_MAP
        ]
        entities[entity] = matched_paths

    entity_counts = {entity: len(entity_paths) for entity, entity_paths in entities.items()}
    _log.info(
        "source.finalized",
        season=raw_structure["season"],
        month=raw_structure["month"],
        **entity_counts,
    )
    manifest = {
        "season": raw_structure["season"],
        "month": raw_structure["month"],
        "round_lookup": raw_structure["round_lookup"],
        "entities": entities,
    }
    return manifest
