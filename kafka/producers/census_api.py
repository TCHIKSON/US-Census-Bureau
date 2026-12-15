"""Client minimal et robuste pour l'API Census (https://api.census.gov/data).

L'API renvoie un tableau JSON de tableaux : la 1re ligne est l'en-tête.
    [["NAME","B01003_001E","state","county"], ["Autauga County, Alabama","58761","01","001"], ...]

Particularités gérées :
  * clé d'API obligatoire : sans clé (ou clé invalide) l'API répond 302 vers une page
    HTML "missing_key"/"invalid_key" -> MissingApiKeyError explicite ;
  * 204 No Content = requête valide sans données ;
  * erreurs 429 / 5xx / coupures réseau -> nouvelles tentatives avec backoff exponentiel ;
  * erreurs 400 (variable inconnue...) -> CensusApiError immédiate (inutile de réessayer).
"""

from __future__ import annotations

import logging
import re
import time
from dataclasses import dataclass
from typing import Any, Callable, Mapping

import requests

log = logging.getLogger(__name__)

BASE_URL = "https://api.census.gov/data"
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class CensusApiError(RuntimeError):
    pass


class MissingApiKeyError(CensusApiError):
    pass


@dataclass
class ApiTable:
    url: str
    header: list[str]
    rows: list[list[str]]
    raw: bytes

    def records(self) -> list[dict[str, str]]:
        return [dict(zip(self.header, row)) for row in self.rows]


def parse_table(payload: Any) -> tuple[list[str], list[list[str]]]:
    if not isinstance(payload, list) or not payload or not isinstance(payload[0], list):
        raise CensusApiError("réponse inattendue : tableau JSON de tableaux attendu")
    header = [str(h) for h in payload[0]]
    rows = []
    for row in payload[1:]:
        if not isinstance(row, list) or len(row) != len(header):
            raise CensusApiError(f"ligne mal formée dans la réponse : {row!r}")
        rows.append(["" if v is None else str(v) for v in row])
    return header, rows


class CensusApiClient:
    def __init__(
        self,
        api_key: str | None,
        *,
        base_url: str = BASE_URL,
        session: requests.Session | None = None,
        timeout: float = 60.0,
        max_retries: int = 5,
        backoff: float = 2.0,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.api_key = api_key
        self.base_url = base_url.rstrip("/")
        self.session = session or requests.Session()
        self.session.headers.setdefault("User-Agent", "census-bigdata-ingestion/1.0")
        self.timeout = timeout
        self.max_retries = max_retries
        self.backoff = backoff
        self._sleep = sleep

    def get_table(self, path: str, params: Mapping[str, str]) -> ApiTable:
        if not self.api_key:
            raise MissingApiKeyError(
                "CENSUS_API_KEY non définie. Clé gratuite : https://api.census.gov/data/key_signup.html"
            )
        url = f"{self.base_url}/{path.strip('/')}"
        query = {**params, "key": self.api_key}
        attempt = 0
        while True:
            attempt += 1
            try:
                resp = self.session.get(url, params=query, timeout=self.timeout, allow_redirects=False)
            except requests.RequestException as exc:
                if attempt > self.max_retries:
                    raise CensusApiError(f"{url}: échec réseau après {attempt} tentatives: {exc}") from exc
                self._wait(attempt, f"erreur réseau {exc.__class__.__name__}")
                continue

            if resp.headers.get("X-DataWebAPI-KeyError") or (
                resp.status_code in (301, 302, 303, 307) and "key" in resp.headers.get("Location", "")
            ):
                raise MissingApiKeyError("clé CENSUS_API_KEY absente ou invalide (refusée par l'API)")
            if resp.status_code in RETRYABLE_STATUS:
                if attempt > self.max_retries:
                    raise CensusApiError(f"{url}: HTTP {resp.status_code} après {attempt} tentatives")
                self._wait(attempt, f"HTTP {resp.status_code}")
                continue
            if resp.status_code == 204:
                return ApiTable(resp.url, [], [], b"")
            if resp.status_code != 200:
                raise CensusApiError(f"{url}: HTTP {resp.status_code}: {resp.text[:300]}")
            try:
                payload = resp.json()
            except ValueError as exc:
                raise CensusApiError(f"{url}: réponse non JSON: {resp.text[:200]}") from exc
            header, rows = parse_table(payload)
            return ApiTable(_redact(resp.url), header, rows, resp.content)

    def _wait(self, attempt: int, reason: str) -> None:
        delay = self.backoff * (2 ** (attempt - 1))
        log.warning("API Census : %s, nouvelle tentative %d/%d dans %.0fs", reason, attempt, self.max_retries, delay)
        self._sleep(delay)


def _redact(url: str) -> str:
    """Retire la clé d'API des URL que l'on journalise ou publie dans Kafka."""
    return re.sub(r"([?&]key=)[^&]+", r"\1***", url)
