"""NMBGMR AMP carries release status + qualifier through to the parameter
record, for both water levels and analytes. Network-free."""
from backend.config import Config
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
        "og_approval_status": None,
        "og_qualifier": "Water level affected by pumping",
    }
    out = s._extract_parameter_record(raw)
    assert out["og_approval_status"] is None
    assert out["og_qualifier"] == "Water level affected by pumping"
    


def test_analyte_maps_symbol_and_nested_publicrelease():
    s = NMBGMRAnalyteSource()
    c = Config()
    c.parameter = "arsenic"
    s.set_config(c)
    raw = {
        "SampleValue": 1.2,
        "Units": "ug/L",
        "AnalyteMeaning": "Arsenic",
        "Symbol": "<",
        "info": {"CollectionDate": "2024-01-15", "PublicRelease": False},
    }
    out = s._extract_parameter_record(raw)
    assert out["approval_status"] is False
    assert out["qualifier"] == "<"


def test_analyte_missing_metadata_is_none():
    s = NMBGMRAnalyteSource()
    c = Config()
    c.parameter = "arsenic"
    s.set_config(c)
    raw = {
        "SampleValue": 1.2,
        "Units": "ug/L",
        "AnalyteMeaning": "Arsenic",
        "Symbol": "",
        "info": {"CollectionDate": "2024-01-15"},
    }
    out = s._extract_parameter_record(raw)
    assert out["approval_status"] is None and out["qualifier"] is None
