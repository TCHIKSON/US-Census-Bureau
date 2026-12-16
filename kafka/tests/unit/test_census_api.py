import json

import pytest
import requests

from producers.api_producers import poll_eits_once, run_acs_api
from producers.census_api import CensusApiClient, CensusApiError, MissingApiKeyError, parse_table
from producers.checkpoint import CheckpointStore
from producers.kafka_utils import IngestionProducer


class FakeResponse:
    def __init__(self, status=200, payload=None, headers=None, url="https://api.census.gov/data/x?key=SECRET"):
        self.status_code = status
        self._payload = payload
        self.headers = headers or {}
        self.url = url
        self.content = json.dumps(payload).encode() if payload is not None else b""
        self.text = self.content.decode()

    def json(self):
        if self._payload is None:
            raise ValueError("no json")
        return self._payload


class FakeSession:
    """Renvoie les réponses dans l'ordre ; une exception dans la liste est levée."""

    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []
        self.headers = {}

    def get(self, url, params=None, timeout=None, allow_redirects=True):
        self.calls.append((url, dict(params or {})))
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def client(*responses, key="SECRET"):
    session = FakeSession(*responses)
    return CensusApiClient(key, session=session, sleep=lambda s: None), session


ACS_PAYLOAD = [
    ["NAME", "B01003_001E", "B19013_001E", "state", "county"],
    ["Autauga County, Alabama", "58761", "69841", "01", "001"],
    ["Los Angeles County, California", "9848406", "87760", "06", "037"],
]


# ------------------------------------------------------------------------- client -----
def test_missing_key_fails_fast_without_http_call():
    c, session = client(key=None)
    with pytest.raises(MissingApiKeyError, match="key_signup"):
        c.get_table("2023/acs/acs5", {"get": "NAME"})
    assert session.calls == []


def test_key_rejected_by_api_is_detected():
    c, _ = client(FakeResponse(302, headers={"X-DataWebAPI-KeyError": "1",
                                             "Location": "https://api.census.gov/data/invalid_key.html"}))
    with pytest.raises(MissingApiKeyError):
        c.get_table("2023/acs/acs5", {"get": "NAME"})


def test_transient_errors_are_retried():
    c, session = client(requests.ConnectionError("reset"), FakeResponse(503), FakeResponse(200, ACS_PAYLOAD))
    table = c.get_table("2023/acs/acs5", {"get": "NAME", "for": "county:*"})
    assert len(session.calls) == 3
    assert table.records()[1]["county"] == "037"
    assert "SECRET" not in table.url                     # clé masquée
    assert session.calls[0][1]["key"] == "SECRET"


def test_retries_are_bounded():
    c, _ = client(*[FakeResponse(503)] * 10)
    c.max_retries = 2
    with pytest.raises(CensusApiError, match="503"):
        c.get_table("x", {})


def test_client_error_is_not_retried():
    c, session = client(FakeResponse(400, None), FakeResponse(200, ACS_PAYLOAD))
    with pytest.raises(CensusApiError, match="400"):
        c.get_table("2023/acs/acs5", {"get": "BAD_VAR"})
    assert len(session.calls) == 1


def test_no_content_means_empty_table():
    c, _ = client(FakeResponse(204))
    assert c.get_table("x", {}).rows == []


@pytest.mark.parametrize("payload", [{}, [], ["a"], [["a", "b"], ["1"]]])
def test_parse_table_rejects_unexpected_shapes(payload):
    with pytest.raises(CensusApiError):
        parse_table(payload)


# ------------------------------------------------------------------------ ACS -----
ACS_CFG = {
    "topic": "census.acs.county",
    "dataset": "acs/acs5",
    "years": [2022, 2023],
    "geography": {"for": "county:*"},
    "variables": {"NAME": "name", "B01003_001E": "total_population", "B19013_001E": "median_household_income"},
}


def test_acs_publishes_renamed_fields_and_saves_raw(tmp_path, fake_kafka, ingestion):
    c, session = client(FakeResponse(400, None), FakeResponse(200, ACS_PAYLOAD))
    store = CheckpointStore(tmp_path / "cp.json")
    summary = run_acs_api({**ACS_CFG, "raw_dir": str(tmp_path / "raw")}, c, ingestion, store)

    assert summary["years_ok"] == [2023] and 2022 in summary["years_failed"]  # 2022 en échec n'empêche pas 2023
    msgs = fake_kafka.on("census.acs.county")
    assert [m.key() for m in msgs] == [b"2023:01001", b"2023:06037"]
    data = json.loads(msgs[1].value())["data"]
    assert data["total_population"] == "9848406" and data["name"].startswith("Los Angeles")
    assert data["geoid"] == "06037" and data["year"] == 2023
    assert json.loads((tmp_path / "raw/2023/acs5_county.json").read_text()) == ACS_PAYLOAD
    assert session.calls[1][1]["get"] == "NAME,B01003_001E,B19013_001E"

    c2, session2 = client(FakeResponse(200, ACS_PAYLOAD))
    run_acs_api(ACS_CFG, c2, ingestion, store)                 # 2023 déjà fait : seule 2022 est retentée
    assert [call[0].split("/data/")[1] for call in session2.calls] == ["2022/acs/acs5"]


def test_acs_reingests_completed_years_when_variables_change(tmp_path, fake_kafka, ingestion):
    store = CheckpointStore(tmp_path / "cp.json")
    cfg = {**ACS_CFG, "years": [2023]}
    run_acs_api(cfg, client(FakeResponse(200, ACS_PAYLOAD))[0], ingestion, store)

    c, session = client()                                      # même liste : aucun appel API
    run_acs_api(cfg, c, ingestion, store)
    assert session.calls == []

    gini_payload = [row[:3] + [g] + row[3:] for row, g in zip(ACS_PAYLOAD, ["B19083_001E", "0.4578", "0.5165"])]
    cfg2 = {**cfg, "variables": {**cfg["variables"], "B19083_001E": "gini_index"}}
    c, session = client(FakeResponse(200, gini_payload))
    run_acs_api(cfg2, c, ingestion, store)                     # variable ajoutée : 2023 republiée
    assert session.calls[0][1]["get"] == "NAME,B01003_001E,B19013_001E,B19083_001E"
    last = fake_kafka.values("census.acs.county")[-1]
    assert last["data"]["gini_index"] == "0.5165"
    assert fake_kafka.on("census.acs.county")[-1].key() == b"2023:06037"   # même clé : remplace l'ancien


def test_acs_rejects_more_variables_than_the_api_allows(tmp_path, ingestion):
    cfg = {**ACS_CFG, "variables": {f"B{i:05d}_001E": f"v{i}" for i in range(51)}}
    c, session = client()
    with pytest.raises(ValueError, match="50"):
        run_acs_api(cfg, c, ingestion, CheckpointStore(tmp_path / "cp.json"))
    assert session.calls == []


def test_declared_acs_variables_fit_in_one_request():
    from producers.settings import load_sources
    variables = load_sources()["acs_api"]["variables"]
    assert len(variables) <= 50
    assert len(set(variables.values())) == len(variables)      # noms lisibles uniques
    assert {"gini_index", "below_poverty_black", "median_earnings_female"} <= set(variables.values())


# ----------------------------------------------------------------------- EITS -----
EITS_CFG = {
    "topic": "census.eits.indicators",
    "time": "from 2024",
    "fields": ["cell_value", "error_data", "geo_level_code", "category_code", "data_type_code", "seasonally_adj",
               "time_slot_id"],
    "datasets": {"marts": "Advance Monthly Retail Trade"},
}
EITS_HEADER = ["cell_value", "error_data", "geo_level_code", "category_code", "data_type_code", "seasonally_adj",
               "time_slot_id", "time"]


def eits(values, geo="US"):
    return [EITS_HEADER] + [[v, "no", geo, "44X72", "SM", "yes", "0", t] for t, v in values]


def test_eits_publishes_only_new_and_revised_observations(tmp_path, fake_kafka, ingestion):
    store = CheckpointStore(tmp_path / "eits.json")
    cfg = {**EITS_CFG, "raw_dir": str(tmp_path / "raw")}
    c, _ = client(
        FakeResponse(200, eits([("2024-01", "700"), ("2024-02", "705")])),
        FakeResponse(200, eits([("2024-01", "700"), ("2024-02", "705")])),                     # rien de neuf
        FakeResponse(200, eits([("2024-01", "700"), ("2024-02", "707"), ("2024-03", "710")])),  # révision + nouveau
    )
    assert poll_eits_once(cfg, c, ingestion, store) == {"marts": 2}
    assert poll_eits_once(cfg, c, ingestion, store) == {"marts": 0}
    assert poll_eits_once(cfg, c, ingestion, store) == {"marts": 2}

    values = fake_kafka.values("census.eits.indicators")
    assert [v["event_type"] for v in values] == ["new_observation", "new_observation", "revision", "new_observation"]
    assert values[2]["data"]["cell_value"] == "707"
    assert fake_kafka.on("census.eits.indicators")[2].key() == b"marts|US|44X72|SM|yes|0|2024-02"
    assert len(list((tmp_path / "raw/marts").glob("*.json"))) >= 1   # brut sauvé seulement si changement


def test_eits_regional_series_are_not_mistaken_for_revisions(tmp_path, fake_kafka, ingestion):
    """resconst publie le total US et 4 régions pour la même période : 5 séries distinctes,
    et une 2e interrogation identique ne doit RIEN republier (bug corrigé)."""
    rows = [EITS_HEADER] + [[v, "no", geo, "APERMITS", "TOTAL", "yes", "0", "2024-01"]
                            for geo, v in [("US", "1500"), ("NO", "120"), ("MW", "200"), ("SO", "800"), ("WE", "380")]]
    c, _ = client(FakeResponse(200, rows), FakeResponse(200, rows))
    store = CheckpointStore(tmp_path / "s.json")
    cfg = {**EITS_CFG, "datasets": {"resconst": "New Residential Construction"}}
    assert poll_eits_once(cfg, c, ingestion, store) == {"resconst": 5}
    assert poll_eits_once(cfg, c, ingestion, store) == {"resconst": 0}
    keys = {m.key() for m in fake_kafka.on("census.eits.indicators")}
    assert len(keys) == 5 and b"resconst|MW|APERMITS|TOTAL|yes|0|2024-01" in keys


def test_eits_dataset_specific_params_are_sent(tmp_path, ingestion):
    rows = [EITS_HEADER + ["us"], ["1077", "no", "US", "NAICS55", "BA_HBA", "no", "0", "2025-01", "1"]]
    c, session = client(FakeResponse(200, rows))
    cfg = {**EITS_CFG, "datasets": {"bfs": {"label": "Business Formation Statistics", "params": {"for": "us:*"}}}}
    assert poll_eits_once(cfg, c, ingestion, CheckpointStore(tmp_path / "s.json")) == {"bfs": 1}
    assert session.calls[0][1]["for"] == "us:*"
    assert session.calls[0][1]["get"].split(",")[2] == "geo_level_code"


def test_eits_ambiguous_keys_are_reported(tmp_path, fake_kafka, ingestion):
    rows = eits([("2024-01", "700")]) + eits([("2024-01", "999")])[1:]   # même clé, deux valeurs
    c, _ = client(FakeResponse(200, rows))
    poll_eits_once(EITS_CFG, c, ingestion, CheckpointStore(tmp_path / "s.json"))
    events = fake_kafka.values("census.ingestion.events")
    assert events[0]["event"] == "ambiguous_series_key" and events[0]["duplicates"] == 1


def test_eits_dataset_error_does_not_stop_the_stream(tmp_path, fake_kafka, ingestion):
    cfg = {**EITS_CFG, "datasets": {"bad": "x", "marts": "y"}}
    c, _ = client(FakeResponse(400, None), FakeResponse(200, eits([("2024-01", "1")])))
    assert poll_eits_once(cfg, c, ingestion, CheckpointStore(tmp_path / "s.json")) == {"marts": 1}
    events = [e["event"] for e in fake_kafka.values("census.ingestion.events")]
    assert events == ["api_request_failed", "poll_completed"]


def test_eits_without_key_stops_with_clear_error(tmp_path, ingestion):
    c, _ = client(key=None)
    with pytest.raises(MissingApiKeyError):
        poll_eits_once(EITS_CFG, c, ingestion, CheckpointStore(tmp_path / "s.json"))


def test_real_config_files_are_consistent():
    """Les sources référencent des topics déclarés dans topics.yaml."""
    from producers.settings import load_sources, load_topics

    declared = {t["name"] for t in load_topics()["topics"]}
    sources = load_sources()
    used = {s["topic"] for s in sources["file_sources"].values()}
    used |= {sources["acs_api"]["topic"], sources["eits_stream"]["topic"]}
    assert used <= declared
    assert {"census.ingestion.dlq", "census.ingestion.events"} <= declared
