"""WQP "Specific conductance" results split into specific_conductance (at the
standard 25 deg C) and conductivity (everything else) by their temperature
basis. Network-free."""
import pytest

from backend.config import Config
from backend.connectors.wqp.source import WQPAnalyteSource


def _raw(basis, unit):
    return {
        "CharacteristicName": "Specific conductance",
        "ResultMeasureValue": "500",
        "ResultMeasure/MeasureUnitCode": unit,
        "ResultTemperatureBasisText": basis,
    }


def _clean(parameter, records):
    s = WQPAnalyteSource()
    c = Config()
    c.parameter = parameter
    s.set_config(c)
    return s._clean_records(records)


# The basis and unit pairs that NM well results in WQP actually report.
@pytest.mark.parametrize(
    "basis,unit,at_25c",
    [
        ("25 deg C", "uS/cm @25C", True),
        ("25 Deg C", "umho/cm", True),
        ("25 Deg C", "uS/cm", True),
        ("", "uS/cm", False),
        ("", "umho/cm", False),
    ],
)
def test_split_by_temperature_basis(basis, unit, at_25c):
    record = _raw(basis, unit)
    assert (_clean("specific_conductance", [record]) == [record]) is at_25c
    assert (_clean("conductivity", [record]) == [record]) is not at_25c
