"""NMBGMR AMP carries release status + qualifier through to the parameter
record, for both water levels and analytes. Network-free."""
from types import SimpleNamespace

from backend.config import Config
from backend.constants import (
    CALCIUM,
    APPROVAL_STATUS,
    QUALIFIER,
    PARAMETER_VALUE,
    DT_MEASURED,
    SOURCE_PARAMETER_NAME,
    SOURCE_PARAMETER_UNITS,
)
from backend.connectors.nmbgmr.source import (
    NMBGMRWaterLevelSource,
    NMBGMRAnalyteSource,
)


def test_waterlevel_maps_publicrelease_and_levelstatus():
    s = NMBGMRWaterLevelSource()
    c = Config()
    c.parameter = "waterlevels"
    s.set_config(c)
    raw = {
        "og_value": 12.3,
        "og_parameter_units": "ft",
        "og_parameter_name": "groundwater level below ground surface",
        "datetime_measured": "2024-01-15T08:30:00",
        "og_approval_status": "approved",
        "og_qualifier": "Water level affected by pumping",
    }
    out = s._extract_parameter_record(raw)
    assert out["og_approval_status"] == "approved"
    assert out["og_qualifier"] == "Water level affected by pumping"
    


def _analyte_source(parameter=CALCIUM):
    s = NMBGMRAnalyteSource()
    c = Config()
    c.parameter = parameter
    s.set_config(c)
    return s


def test_analyte_maps_qualifier_and_approval_status():
    s = _analyte_source()
    raw = {
        "id": 27,
        "og_value": 0.5,
        "og_parameter_units": "mg/L",
        "og_parameter_name": "Ca",
        "datetime_measured": "2000-08-13",
        "og_approval_status": "approved",
        "og_qualifier": "Non-detect, below the detection limit",
    }
    out = s._extract_parameter_record(raw)
    assert out[PARAMETER_VALUE] == 0.5
    assert out[DT_MEASURED] == "2000-08-13"
    assert out[SOURCE_PARAMETER_NAME] == "Ca"
    assert out[SOURCE_PARAMETER_UNITS] == "mg/L"
    # approval status is not reported by the water_chemistry collection yet
    assert out[APPROVAL_STATUS] == "approved"
    assert out[QUALIFIER] == "Non-detect, below the detection limit"


def test_analyte_missing_qualifier_is_none():
    s = _analyte_source()
    raw = {
        "id": 27,
        "og_value": 13.4,
        "og_parameter_units": "mg/L",
        "og_parameter_name": "Ca",
        "datetime_measured": "2000-08-13",
        "og_approval_status": "approved",
        "og_qualifier": None,
    }
    out = s._extract_parameter_record(raw)
    assert out[APPROVAL_STATUS] == "approved" and out[QUALIFIER] is None


def _coverage_response(analyte, unit, datetimes, values, qualifiers):
    """Minimal CoverageJSON as returned by
    /collections/water_chemistry/locations/{id}?parameter-name=<a>,<a> qualifier"""
    return {
        "type": "CoverageCollection",
        "parameters": {
            analyte: {"unit": {"symbol": unit}},
            f"{analyte} qualifier": {},
        },
        "coverages": [
            {
                "domain": {"axes": {"t": {"values": datetimes}}},
                "ranges": {
                    analyte: {"values": values},
                    f"{analyte} qualifier": {"values": qualifiers},
                },
            }
        ],
    }


def test_analyte_get_records_flattens_coverage(monkeypatch):
    s = _analyte_source()
    response = _coverage_response(
        "Ca",
        "mg/L",
        ["2000-08-13", "2005-03-02"],
        [13.4, 0.5],
        [None, "Non-detect, below the detection limit"],
    )
    requested = []

    def fake_request(url, params=None, **kw):
        requested.append((url, params))
        return response

    monkeypatch.setattr(s, "_execute_json_request", fake_request)
    records = s.get_records([SimpleNamespace(id=27)])

    assert requested[0][0].endswith("/water_chemistry/locations/27")
    assert requested[0][1] == {"parameter-name": "Ca,Ca qualifier"}
    assert records == [
        {
            "id": 27,
            "og_value": 13.4,
            "datetime_measured": "2000-08-13",
            "og_parameter_units": "mg/L",
            "og_parameter_name": "Ca",
            "og_approval_status": "approved",
            "og_qualifier": None,
        },
        {
            "id": 27,
            "og_value": 0.5,
            "datetime_measured": "2005-03-02",
            "og_parameter_units": "mg/L",
            "og_parameter_name": "Ca",
            "og_approval_status": "approved",
            "og_qualifier": "Non-detect, below the detection limit",
        },
    ]
    # records are matched back to their site by id
    assert s._extract_site_records(records, SimpleNamespace(id=27)) == records
    assert s._extract_site_records(records, SimpleNamespace(id=1)) == []


def test_analyte_get_records_skips_204(monkeypatch):
    s = _analyte_source()
    # _execute_json_request returns None for a 204 No Content
    monkeypatch.setattr(s, "_execute_json_request", lambda *a, **kw: None)
    assert s.get_records([SimpleNamespace(id=27)]) == []
