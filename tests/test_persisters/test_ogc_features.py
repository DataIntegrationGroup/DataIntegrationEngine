import json
import os
import tempfile
from datetime import datetime, timezone

import pytest

from backend.persisters.ogc_features import (
    dump_summary_collection,
    dump_timeseries_collection,
    dump_major_chemistry_collection,
)
from backend.record import SummaryRecord, SiteRecord, ParameterRecord


def _make_summary_record(
    source="nmbgmr_amp",
    rid="RA-1234",
    lat=35.0,
    lon=-106.5,
    parameter_name="waterlevels",
    parameter_units="ft",
    latest_value=220.0,
    latest_units="ft",
    earliest_units="ft",
):
    return SummaryRecord(
        {
            "source": source,
            "id": rid,
            "name": "Test Well",
            "usgs_site_id": "",
            "alternate_site_id": "",
            "latitude": lat,
            "longitude": lon,
            "horizontal_datum": "WGS84",
            "elevation": 1650.0,
            "elevation_units": "ft",
            "well_depth": None,
            "well_depth_units": "ft",
            "parameter_name": parameter_name,
            "parameter_units": parameter_units,
            "nrecords": 10,
            "min": 200.0,
            "max": 250.0,
            "mean": 225.0,
            "earliest_date": "1990-01-01",
            "earliest_time": "00:00:00",
            "earliest_value": 200.0,
            "earliest_units": earliest_units,
            "latest_date": "2024-01-01",
            "latest_time": "00:00:00",
            "latest_value": latest_value,
            "latest_units": latest_units,
        }
    )


def _make_site_record(source="nmbgmr_amp", rid="RA-1234", lat=35.0, lon=-106.5):
    return SiteRecord(
        {
            "source": source,
            "id": rid,
            "name": "Test Well",
            "latitude": lat,
            "longitude": lon,
            "elevation": 1650.0,
            "elevation_units": "ft",
            "horizontal_datum": "WGS84",
            "vertical_datum": "",
            "usgs_site_id": "",
            "alternate_site_id": "",
            "formation": "",
            "aquifer": "",
            "well_depth": None,
            "well_depth_units": "ft",
        }
    )


def _make_wl_record(source="nmbgmr_amp", rid="RA-1234", date="2024-01-15", value=212.4):
    return ParameterRecord(
        {
            "source": source,
            "id": rid,
            "parameter_name": "waterlevels",
            "parameter_value": value,
            "parameter_units": "ft",
            "date_measured": date,
            "time_measured": "00:00:00",
            "source_parameter_name": "depth_to_water",
            "source_parameter_units": "ft",
            "conversion_factor": 1.0,
            "record_type": "waterlevels",
        }
    )


class TestDumpSummaryCollection:
    def test_ogc_required_fields(self, tmp_path):
        """§V: OGC FC MUST include top-level id, type, numberReturned, timeStamp."""
        records = [_make_summary_record()]
        out = tmp_path / "summary.geojson"
        result = dump_summary_collection(str(out), records, {"id": "nm_waterlevels"})

        assert result["type"] == "FeatureCollection"
        assert result["id"] == "nm_waterlevels"
        assert "timeStamp" in result
        assert "numberReturned" in result
        assert result["numberReturned"] == 1

    def test_feature_has_top_level_id(self, tmp_path):
        """§V: Each Feature MUST have top-level id (not only in properties)."""
        records = [_make_summary_record(source="nmbgmr_amp", rid="RA-1234")]
        out = tmp_path / "summary.geojson"
        result = dump_summary_collection(str(out), records, {"id": "test"})

        feature = result["features"][0]
        assert "id" in feature
        assert feature["id"] == "nmbgmr_amp:RA-1234"

    def test_writes_valid_geojson_file(self, tmp_path):
        records = [_make_summary_record(), _make_summary_record(rid="RA-5678")]
        out = tmp_path / "summary.geojson"
        dump_summary_collection(str(out), records, {"id": "test"})

        with open(str(out)) as f:
            data = json.load(f)
        assert data["numberReturned"] == 2
        assert len(data["features"]) == 2

    def test_geometry_has_coordinates(self, tmp_path):
        records = [_make_summary_record(lat=35.123, lon=-106.456)]
        out = tmp_path / "summary.geojson"
        result = dump_summary_collection(str(out), records, {"id": "test"})

        geom = result["features"][0]["geometry"]
        assert geom["type"] == "Point"
        assert geom["coordinates"][0] == -106.456
        assert geom["coordinates"][1] == 35.123

    def test_empty_records(self, tmp_path):
        out = tmp_path / "summary.geojson"
        result = dump_summary_collection(str(out), [], {"id": "empty"})
        assert result["numberReturned"] == 0
        assert result["features"] == []

    def test_non_tds_parameter_has_no_tds_class(self, tmp_path):
        records = [_make_summary_record()]
        out = tmp_path / "summary.geojson"
        result = dump_summary_collection(str(out), records, {"id": "nm_waterlevels"})

        assert "tds_class" not in result["features"][0]["properties"]
        assert "tds_class_method" not in result

    def test_tds_class_boundaries(self, tmp_path):
        cases = [
            (999.0, "fresh"),
            (1000.0, "brackish"),
            (9999.0, "brackish"),
            (10000.0, "saline"),
            (34999.0, "saline"),
            (35000.0, "brine"),
            (None, "insufficient"),
        ]
        records = [
            _make_summary_record(
                rid=f"RA-{i}",
                parameter_name="tds",
                parameter_units="mg/L",
                latest_value=value,
                latest_units="mg/L",
            )
            for i, (value, _) in enumerate(cases)
        ]
        out = tmp_path / "tds_summary.geojson"
        result = dump_summary_collection(str(out), records, {"id": "nm_tds_summary"})

        by_id = {f["id"]: f["properties"] for f in result["features"]}
        for i, (_, expected) in enumerate(cases):
            assert by_id[f"nmbgmr_amp:RA-{i}"]["tds_class"] == expected
        assert "tds_class_method" in result


class TestDumpTimeseriesCollection:
    def test_flat_one_feature_per_observation(self, tmp_path):
        """§V: ogc_timeseries MUST be flat (one per observation)."""
        site = _make_site_record()
        obs1 = _make_wl_record(date="2024-01-15", value=212.4)
        obs2 = _make_wl_record(date="2024-04-20", value=218.1)

        out = tmp_path / "ts.geojson"
        result = dump_timeseries_collection(
            str(out), [site], [obs1, obs2], {"id": "nm_wl_ts"}
        )

        assert result["numberReturned"] == 2
        assert len(result["features"]) == 2

    def test_iso8601_datetime_property(self, tmp_path):
        """§V: MUST have ISO 8601 `datetime` property on each feature."""
        site = _make_site_record()
        obs = _make_wl_record(date="2024-01-15")

        out = tmp_path / "ts.geojson"
        result = dump_timeseries_collection(str(out), [site], [obs], {"id": "test"})

        props = result["features"][0]["properties"]
        assert "datetime" in props
        assert props["datetime"].startswith("2024-01-15T")

    def test_feature_has_top_level_id(self, tmp_path):
        """§V: Each Feature MUST have top-level id."""
        site = _make_site_record()
        obs = _make_wl_record(date="2024-01-15")

        out = tmp_path / "ts.geojson"
        result = dump_timeseries_collection(str(out), [site], [obs], {"id": "test"})

        feature = result["features"][0]
        assert "id" in feature
        assert "nmbgmr_amp" in feature["id"]
        assert "RA-1234" in feature["id"]

    def test_ogc_required_fields(self, tmp_path):
        """§V: OGC FC MUST include type, id, numberReturned, timeStamp."""
        out = tmp_path / "ts.geojson"
        result = dump_timeseries_collection(str(out), [], [], {"id": "nm_ts"})

        assert result["type"] == "FeatureCollection"
        assert result["id"] == "nm_ts"
        assert "timeStamp" in result
        assert "numberReturned" in result


class TestUnitlessPH:
    """pH has no units: config.analyte_output_units is "" for it. The empty
    units must survive the GeoJSON dump and the GeoParquet write as empty
    strings, not turn into nulls or drop the column."""

    def test_summary_keeps_empty_units(self, tmp_path):
        import pyarrow.parquet as pq

        from backend.persisters.geodataframe import collection_to_geoparquet

        summary = _make_summary_record(
            parameter_name="ph",
            parameter_units="",
            latest_value=7.4,
            latest_units="",
            earliest_units="",
        )
        collection = dump_summary_collection(
            str(tmp_path / "s.geojson"), [summary], {"id": "nm_ph_summary"}
        )
        props = collection["features"][0]["properties"]
        assert props["parameter_name"] == "ph"
        assert props["parameter_units"] == ""
        assert props["earliest_units"] == ""
        assert props["latest_units"] == ""

        out = tmp_path / "summary.parquet"
        collection_to_geoparquet(collection, out)
        table = pq.read_table(out)
        for column in ("parameter_units", "earliest_units", "latest_units"):
            assert table.column(column).to_pylist() == [""]

    def test_timeseries_keeps_empty_units(self, tmp_path):
        import pyarrow.parquet as pq

        from backend.persisters.geodataframe import collection_to_geoparquet

        obs = ParameterRecord(
            {
                "source": "nmbgmr_amp",
                "id": "RA-1234",
                "parameter_name": "ph",
                "parameter_value": 7.4,
                "parameter_units": "",
                "date_measured": "2024-01-15",
                "time_measured": "00:00:00",
                "source_parameter_name": "pH",
                "source_parameter_units": "",
                "conversion_factor": 1.0,
                "record_type": "analytes",
            }
        )
        collection = dump_timeseries_collection(
            str(tmp_path / "t.geojson"),
            [_make_site_record()],
            [obs],
            {"id": "nm_ph_timeseries"},
        )
        props = collection["features"][0]["properties"]
        assert props["parameter_name"] == "ph"
        assert props["parameter_units"] == ""

        out = tmp_path / "timeseries.parquet"
        collection_to_geoparquet(collection, out)
        assert pq.read_table(out).column("parameter_units").to_pylist() == [""]


def _make_chem_record(
    source, rid, analyte, value, units="mg/L", date="2024-05-01", well_depth=None
):
    return SummaryRecord(
        {
            "source": source,
            "id": rid,
            "name": f"Well {rid}",
            "latitude": 34.0,
            "longitude": -106.0,
            "elevation": None,
            "well_depth": well_depth,
            "well_depth_units": "ft",
            "parameter_name": analyte,
            "latest_value": value,
            "latest_units": units,
            "latest_date": date,
        }
    )


class TestMajorChemistryCollection:
    def test_pivots_analytes_into_one_feature_per_well(self, tmp_path):
        records = [
            _make_chem_record("NMBGMR", "W1", "calcium", 42.0, well_depth=120.0),
            _make_chem_record("NMBGMR", "W1", "chloride", 15.0),
            _make_chem_record("WQP", "W2", "calcium", 55.0),
        ]
        out = tmp_path / "mc.geojson"
        result = dump_major_chemistry_collection(
            str(out), records, {"id": "nm_major_chemistry"}
        )

        assert result["numberReturned"] == 2  # two distinct wells
        by_id = {f["id"]: f for f in result["features"]}

        w1 = by_id["NMBGMR:W1"]["properties"]
        assert w1["calcium"] == 42.0
        assert w1["calcium_units"] == "mg/L"
        assert w1["calcium_date"] == "2024-05-01"
        assert w1["chloride"] == 15.0
        assert w1["well_depth"] == 120.0  # carried from the record that had it

        w2 = by_id["WQP:W2"]["properties"]
        assert w2["calcium"] == 55.0
        # Features are serialized through a GeoDataFrame (uniform column set), so a
        # well missing an analyte carries it as an explicit null rather than
        # omitting the key. See docs/framework-migration-plan.md (ragged decision).
        assert w2["chloride"] is None
        assert w2["chloride_units"] is None
        assert w2["chloride_date"] is None

    def test_geometry_and_required_fields(self, tmp_path):
        out = tmp_path / "mc.geojson"
        result = dump_major_chemistry_collection(
            str(out),
            [_make_chem_record("NMBGMR", "W1", "sodium", 30.0)],
            {"id": "nm_major_chemistry"},
        )
        assert result["type"] == "FeatureCollection"
        assert "timeStamp" in result
        feat = result["features"][0]
        assert feat["geometry"]["coordinates"] == [-106.0, 34.0]


from backend.persisters.ogc_features import dump_trend_collection


# The trend dumper consumes payload dicts directly (no record rebuild).
def _trend_site(source="NMBGMR", rid="W1", well_depth=100.0):
    return {
        "source": source,
        "id": rid,
        "name": f"Well {rid}",
        "latitude": 34.0,
        "longitude": -106.0,
        "elevation": None,
        "well_depth": well_depth,
        "well_depth_units": "ft",
    }


def _trend_obs(date, value):
    return {"parameter_value": value, "date_measured": date, "time_measured": None}


class TestWaterLevelTrendCollection:
    def test_classifies_trends_and_carries_method(self, tmp_path):
        increasing = [
            _trend_obs(f"{2010 + i}-01-01", 50.0 + 0.5 * i) for i in range(12)
        ]
        stable = [_trend_obs(f"{2010 + i}-01-01", 50.0) for i in range(12)]
        sparse = [
            _trend_obs("2010-01-01", 50.0),
            _trend_obs("2011-01-01", 51.0),
            _trend_obs("2012-01-01", 52.0),
        ]
        decreasing = [_trend_obs(f"{2010 + i}-01-01", 60.0 - 1.0 * i) for i in range(5)]

        sites = [
            _trend_site(rid="A"),
            _trend_site(rid="B"),
            _trend_site("NWIS", "C"),
            _trend_site("PVACD", "D"),
        ]
        series = [increasing, stable, sparse, decreasing]

        out = tmp_path / "tr.geojson"
        result = dump_trend_collection(
            str(out),
            sites,
            series,
            {"id": "nm_waterlevel_trends"},
            slope_units="ft/year",
        )

        assert result["numberReturned"] == 4
        assert "trend_method" in result and result["trend_method"]
        by_id = {f["id"]: f["properties"] for f in result["features"]}

        assert by_id["NMBGMR:A"]["trend_category"] == "increasing"
        assert round(by_id["NMBGMR:A"]["slope_per_year"], 2) == 0.5
        assert by_id["NMBGMR:B"]["trend_category"] == "stable"
        assert by_id["NWIS:C"]["trend_category"] == "not enough data"  # only 3 records
        assert (
            by_id["PVACD:D"]["trend_category"] == "decreasing"
        )  # 5 records / 4 yr span

    def test_required_fields_and_geometry(self, tmp_path):
        sites = [_trend_site(rid="W1")]
        series = [[_trend_obs("2010-01-01", 50.0)]]
        out = tmp_path / "tr.geojson"
        result = dump_trend_collection(
            str(out),
            sites,
            series,
            {"id": "nm_waterlevel_trends"},
            slope_units="ft/year",
        )
        assert result["type"] == "FeatureCollection"
        assert "timeStamp" in result
        feat = result["features"][0]
        assert feat["geometry"]["coordinates"] == [-106.0, 34.0]
        assert (
            feat["properties"]["trend_category"] == "not enough data"
        )  # single record


class TestWaterLevelTrendMonthlyMedian:
    def test_reduces_to_monthly_median(self, tmp_path):
        # Three readings in January -> one point (median 50); one in February.
        # record_count counts months, observation_count raw readings.
        obs = [
            _trend_obs("2020-01-01", 40.0),
            _trend_obs("2020-01-15", 50.0),
            _trend_obs("2020-01-31", 90.0),
            _trend_obs("2020-02-02", 52.0),
        ]
        out = tmp_path / "tr.geojson"
        result = dump_trend_collection(
            str(out),
            [_trend_site(rid="W1")],
            [obs],
            {"id": "nm_waterlevel_trends"},
            slope_units="ft/year",
        )
        props = result["features"][0]["properties"]
        assert props["observation_count"] == 4
        assert props["record_count"] == 2  # two distinct months
        assert props["first_observation_datetime"] == "2020-01-01T00:00:00Z"
        assert props["last_observation_datetime"] == "2020-02-01T00:00:00Z"


class TestWaterLevelTrendWindows:
    """Fixed-window layers (5/10/20 yr) and the full-record (overall) layer,
    as built for production: monthly medians."""

    NOW = datetime(2026, 11, 10, tzinfo=timezone.utc)

    @pytest.fixture(autouse=True)
    def _set_tmp(self, tmp_path):
        self._tmp = tmp_path

    def _dump(self, series, window_years=None):
        return dump_trend_collection(
            str(self._tmp / "tr.geojson"),
            [_trend_site(rid=f"W{i}") for i in range(len(series))],
            series,
            {"id": "nm_waterlevel_trends"},
            slope_units="ft/year",
            window_years=window_years,
            now=self.NOW,
        )

    def test_window_uses_only_readings_inside_window(self):
        # Rising 2000-2014 (outside the 5-yr window), flat 2022-2026 (inside).
        old = [_trend_obs(f"{2000 + i}-06-01", 50.0 + 5 * i) for i in range(15)]
        recent = [_trend_obs(f"{2022 + i // 12}-{i % 12 + 1:02d}-15", 100.0) for i in range(48)]
        series = [old + recent]

        full = self._dump(series)["features"][0]["properties"]
        win = self._dump(series, window_years=5)["features"][0]["properties"]

        assert full["trend_period"] == "full record"
        assert full["window_start"] is None and full["window_end"] is None
        assert full["trend_category"] == "increasing"

        assert win["trend_period"] == "5 years"
        assert win["window_years"] == 5
        assert win["window_start"] == "2021-11-01T00:00:00Z"
        assert win["window_end"] == "2026-10-31T23:59:59Z"
        assert win["observation_count"] == 48
        assert win["record_count"] == 48
        assert win["first_observation_datetime"] == "2022-01-01T00:00:00Z"
        assert win["trend_category"] == "stable"

    def test_window_is_whole_months_before_the_run_month(self):
        # Run on 2026-11-10: 5-yr window is 2021-11-01 .. 2026-10-31. Readings
        # before it and in the partial run month are left out.
        obs = [
            _trend_obs("2021-10-31", 1.0),  # day before the window
            _trend_obs("2021-11-01", 2.0),  # first day of the window
            _trend_obs("2026-10-31", 3.0),  # last day of the window
            _trend_obs("2026-11-05", 4.0),  # partial run month
        ]
        props = self._dump([obs], window_years=5)["features"][0]["properties"]
        assert props["observation_count"] == 2
        assert props["first_observation_datetime"] == "2021-11-01T00:00:00Z"
        assert props["last_observation_datetime"] == "2026-10-01T00:00:00Z"

    def test_well_with_only_old_data_is_not_enough_data_with_reason(self):
        old = [_trend_obs(f"{2000 + i}-06-01", 50.0 + i) for i in range(15)]
        props = self._dump([old], window_years=10)["features"][0]["properties"]
        assert props["trend_category"] == "not enough data"
        assert props["insufficient_reason"] == "no measurements in the window"
        assert props["slope_per_year"] is None

    def test_minimum_data_rule_applies_inside_window(self):
        # 4 monthly points spanning >= 2 yr inside the window -> classified.
        ok = [_trend_obs(d, v) for d, v in [
            ("2022-01-01", 50.0), ("2023-01-01", 51.0), ("2024-01-01", 52.0), ("2025-01-01", 53.0),
        ]]
        # 3 points in the window (plus older ones outside) -> not enough data.
        thin = [_trend_obs(f"{2000 + i}-01-01", 40.0) for i in range(10)] + [
            _trend_obs(d, 50.0) for d in ("2023-01-01", "2024-01-01", "2025-01-01")
        ]
        # 5 points inside the window but spanning < 2 yr -> not enough data.
        short = [_trend_obs(f"2025-{m:02d}-01", 50.0 + m) for m in range(1, 6)]
        by_id = {
            f["id"]: f["properties"]
            for f in self._dump([ok, thin, short], window_years=5)["features"]
        }
        assert by_id["NMBGMR:W0"]["trend_category"] != "not enough data"
        assert by_id["NMBGMR:W0"]["insufficient_reason"] is None
        assert by_id["NMBGMR:W1"]["trend_category"] == "not enough data"
        assert by_id["NMBGMR:W1"]["insufficient_reason"].startswith(
            "only 3 monthly values in the window;"
        )
        assert by_id["NMBGMR:W2"]["trend_category"] == "not enough data"
        assert by_id["NMBGMR:W2"]["insufficient_reason"].startswith(
            "5 monthly values in the window span only"
        )

    def test_dense_logger_is_tested_on_monthly_medians(self):
        # Daily readings for 12 months: one value per month in the test.
        obs = [
            _trend_obs(f"2024-{m:02d}-{d:02d}", 50.0 + m + (0.5 if d % 2 else -0.5))
            for m in range(1, 13)
            for d in range(1, 29)
        ]
        props = self._dump([obs])["features"][0]["properties"]
        assert props["observation_count"] == 12 * 28
        assert props["record_count"] == 12

    def test_collection_method_states_the_window(self):
        series = [[_trend_obs("2025-01-01", 50.0)]]
        windowed = self._dump(series, window_years=20)
        full = self._dump(series)
        assert "2006-11-01T00:00:00Z" in windowed["trend_method"]
        assert "2026-10-31T23:59:59Z" in windowed["trend_method"]
        assert "monthly MEDIAN" in windowed["trend_method"]
        assert "full record" in full["trend_method"]


class TestSourceDatastreamLink:
    def test_trend_feature_includes_source_datastream_link(self, tmp_path):
        site = _trend_site(source="PVACD", rid="W1")
        obs = [
            {
                **_trend_obs(f"{2010 + i}-01-01", 50.0 + 0.5 * i),
                "source_datastream_link": "https://st2/FROST-Server/v1.1/Datastreams(42)",
            }
            for i in range(12)
        ]
        out = tmp_path / "tr.geojson"
        result = dump_trend_collection(
            str(out),
            [site],
            [obs],
            {"id": "nm_waterlevel_trends"},
            slope_units="ft/year",
        )
        assert (
            result["features"][0]["properties"]["source_datastream_link"]
            == "https://st2/FROST-Server/v1.1/Datastreams(42)"
        )

    def test_trend_feature_omits_link_when_absent(self, tmp_path):
        site = _trend_site(source="NWIS", rid="W2")
        obs = [_trend_obs(f"{2010 + i}-01-01", 50.0) for i in range(12)]
        out = tmp_path / "tr.geojson"
        result = dump_trend_collection(
            str(out),
            [site],
            [obs],
            {"id": "nm_waterlevel_trends"},
            slope_units="ft/year",
        )
        assert "source_datastream_link" not in result["features"][0]["properties"]

    def test_summary_feature_includes_source_datastream_link(self, tmp_path):
        rec = _make_summary_record(source="PVACD", rid="W1")
        rec.update(source_datastream_link="https://st2/Datastreams(9)")
        out = tmp_path / "s.geojson"
        result = dump_summary_collection(
            str(out), [rec], {"id": "nm_waterlevels_summary"}
        )
        assert (
            result["features"][0]["properties"]["source_datastream_link"]
            == "https://st2/Datastreams(9)"
        )


from backend.persisters.ogc_features import (
    dump_mcl_exceedance_collection,
    dump_monitoring_recency_collection,
)


def _mcl_record(source, rid, analyte, value, date="2024-05-01"):
    return SummaryRecord(
        {
            "source": source,
            "id": rid,
            "name": f"Well {rid}",
            "latitude": 34.0,
            "longitude": -106.0,
            "elevation": None,
            "well_depth": None,
            "well_depth_units": "ft",
            "parameter_name": analyte,
            "latest_value": value,
            "latest_date": date,
        }
    )


class TestMCLExceedanceCollection:
    def test_flags_exceedances(self, tmp_path):
        recs = [
            _mcl_record(
                "WQP", "W1", "arsenic", 0.02, date="2024-03-10"
            ),  # > 0.01 -> exceeds
            _mcl_record("WQP", "W1", "nitrate", 5.0, date="2024-06-20"),  # < 10 -> ok
        ]
        thresholds = {
            "arsenic": {"mcl": 0.01, "type": "primary"},
            "nitrate": {"mcl": 10.0, "type": "primary"},
        }
        out = tmp_path / "mcl.geojson"
        result = dump_mcl_exceedance_collection(
            str(out), recs, {"id": "nm_mcl"}, thresholds
        )
        props = result["features"][0]["properties"]
        assert props["arsenic_exceeds"] is True
        assert props["arsenic_date"] == "2024-03-10"
        assert props["nitrate_exceeds"] is False
        assert props["nitrate_date"] == "2024-06-20"
        assert props["any_exceedance"] is True
        assert props["exceedance_count"] == 1
        assert props["exceeded_analytes"] == ["arsenic"]
        assert result["mcl_thresholds"] == thresholds

    def test_analyte_without_threshold_not_flagged(self, tmp_path):
        recs = [_mcl_record("WQP", "W1", "calcium", 999.0)]
        out = tmp_path / "mcl.geojson"
        result = dump_mcl_exceedance_collection(str(out), recs, {"id": "nm_mcl"}, {})
        props = result["features"][0]["properties"]
        assert props["calcium"] == 999.0
        assert "calcium_exceeds" not in props
        assert props["any_exceedance"] is False


class TestMonitoringRecencyCollection:
    def test_status_active_and_stale(self, tmp_path):
        active = _trend_site(source="PVACD", rid="A")
        stale = _trend_site(source="PVACD", rid="B")
        nodata = _trend_site(source="PVACD", rid="C")
        sites = [active, stale, nodata]
        series = [
            [_trend_obs("2024-01-01", 1.0)],
            [_trend_obs("2019-01-01", 1.0)],
            [],
        ]
        out = tmp_path / "rec.geojson"
        result = dump_monitoring_recency_collection(
            str(out),
            sites,
            series,
            {"id": "nm_rec"},
            run_date="2024-06-01",
            stale_days=365,
        )
        by_id = {f["id"]: f["properties"] for f in result["features"]}
        assert by_id["PVACD:A"]["status"] == "active"
        assert by_id["PVACD:B"]["status"] == "stale"
        assert by_id["PVACD:C"]["status"] == "no data"
        assert by_id["PVACD:C"]["record_count"] == 0
        assert result["stale_threshold_days"] == 365


class TestAnalyteTrend:
    def test_monthly_mean_and_units(self, tmp_path):
        site = _trend_site(source="WQP", rid="W1")
        # rising over years -> increasing
        obs = []
        for i in range(12):
            obs.append(_trend_obs(f"{2010 + i}-01-01", 0.005 + 0.001 * i))
        out = tmp_path / "at.geojson"
        result = dump_trend_collection(
            str(out),
            [site],
            [obs],
            {"id": "nm_arsenic_trend"},
            slope_units="mg/L/year",
            analyte=True,
            parameter_name="arsenic",
        )
        props = result["features"][0]["properties"]
        assert props["parameter_name"] == "arsenic"
        assert props["slope_units"] == "mg/L/year"
        assert props["trend_category"] == "increasing"

    def test_monthly_mean_and_method_text_match(self, tmp_path):
        # Readings 1, 2, 9 in one month -> mean 4 (median would be 2).
        obs = [_trend_obs(d, v) for d, v in [
            ("2020-01-01", 1.0), ("2020-01-10", 2.0), ("2020-01-20", 9.0),
        ]]
        result = dump_trend_collection(
            str(tmp_path / "at.geojson"),
            [_trend_site(source="WQP", rid="W1")],
            [obs],
            {"id": "nm_arsenic_trend"},
            slope_units="mg/L/year",
            analyte=True,
        )
        assert result["features"][0]["properties"]["record_count"] == 1
        assert "monthly MEAN concentration" in result["trend_method"]


from backend.persisters.ogc_features import (
    dump_hardness_collection,
    dump_water_type_collection,
    dump_data_density_collection,
    dump_waterlevel_change_collection,
)


class TestHardnessCollection:
    def test_computes_hardness_and_class(self, tmp_path):
        recs = [
            _make_chem_record("WQP", "W1", "calcium", 80.0, well_depth=120.0),
            _make_chem_record("WQP", "W1", "magnesium", 30.0),
        ]
        out = tmp_path / "h.geojson"
        result = dump_hardness_collection(str(out), recs, {"id": "nm_hardness"})
        props = result["features"][0]["properties"]
        # 2.497*80 + 4.118*30 = 199.76 + 123.54 = 323.3
        assert props["hardness_caco3"] == 323.3
        assert props["hardness_class"] == "very hard"
        assert props["calcium"] == 80.0
        assert props["magnesium"] == 30.0
        assert props["well_depth"] == 120.0
        assert "hardness_method" in result

    def test_class_boundaries(self, tmp_path):
        # soft: Ca=10, Mg=0 -> 24.97; moderate: Ca=30 -> 74.91;
        # hard: Ca=60 -> 149.82
        cases = [
            ("S", 10.0, "soft"),
            ("M", 30.0, "moderate"),
            ("H", 60.0, "hard"),
        ]
        recs = []
        for rid, ca, _ in cases:
            recs.append(_make_chem_record("WQP", rid, "calcium", ca))
            recs.append(_make_chem_record("WQP", rid, "magnesium", 0.0))
        out = tmp_path / "h.geojson"
        result = dump_hardness_collection(str(out), recs, {"id": "nm_hardness"})
        by_id = {f["id"]: f["properties"] for f in result["features"]}
        for rid, _, expected in cases:
            assert by_id[f"WQP:{rid}"]["hardness_class"] == expected

    def test_missing_ion_is_insufficient(self, tmp_path):
        recs = [_make_chem_record("WQP", "W1", "calcium", 80.0)]  # no magnesium
        out = tmp_path / "h.geojson"
        result = dump_hardness_collection(str(out), recs, {"id": "nm_hardness"})
        props = result["features"][0]["properties"]
        assert props["hardness_caco3"] is None
        assert props["hardness_class"] == "insufficient"


class TestWaterTypeCollection:
    def test_classifies_ca_hco3(self, tmp_path):
        # Ca-dominant cation, HCO3-dominant anion.
        recs = [
            _make_chem_record("WQP", "W1", "calcium", 100.0),  # 4.99 meq
            _make_chem_record("WQP", "W1", "magnesium", 1.0),  # 0.08 meq
            _make_chem_record("WQP", "W1", "sodium", 1.0),  # 0.04 meq
            _make_chem_record("WQP", "W1", "bicarbonate", 300.0),  # 4.92 meq
            _make_chem_record("WQP", "W1", "chloride", 1.0),  # 0.03 meq
            _make_chem_record("WQP", "W1", "sulfate", 1.0),  # 0.02 meq
        ]
        out = tmp_path / "wt.geojson"
        result = dump_water_type_collection(str(out), recs, {"id": "nm_water_type"})
        props = result["features"][0]["properties"]
        assert props["dominant_cation"] == "Ca"
        assert props["dominant_anion"] == "HCO3"
        assert props["water_type"] == "Ca-HCO3"
        assert props["ca_pct"] > 50
        assert "water_type_method" in result

    def test_mixed_when_no_majority(self, tmp_path):
        # Cations split roughly evenly across Ca / Mg / Na+K -> mixed cation.
        recs = [
            _make_chem_record("WQP", "W1", "calcium", 20.04),  # 1.0 meq
            _make_chem_record("WQP", "W1", "magnesium", 12.15),  # 1.0 meq
            _make_chem_record("WQP", "W1", "sodium", 22.99),  # 1.0 meq
            _make_chem_record("WQP", "W1", "bicarbonate", 305.1),  # ~5 meq -> HCO3
        ]
        out = tmp_path / "wt.geojson"
        result = dump_water_type_collection(str(out), recs, {"id": "nm_water_type"})
        props = result["features"][0]["properties"]
        assert props["dominant_cation"] == "mixed"
        assert props["dominant_anion"] == "HCO3"
        assert props["water_type"] == "mixed-HCO3"

    def test_insufficient_when_no_anions(self, tmp_path):
        recs = [_make_chem_record("WQP", "W1", "calcium", 100.0)]
        out = tmp_path / "wt.geojson"
        result = dump_water_type_collection(str(out), recs, {"id": "nm_water_type"})
        props = result["features"][0]["properties"]
        assert props["water_type"] == "insufficient"
        assert props["ca_pct"] is None

    def test_charge_balance_reported(self, tmp_path):
        recs = [
            _make_chem_record("WQP", "W1", "calcium", 20.04),  # 1.0 meq cation
            _make_chem_record("WQP", "W1", "chloride", 35.45),  # 1.0 meq anion
        ]
        out = tmp_path / "wt.geojson"
        result = dump_water_type_collection(str(out), recs, {"id": "nm_water_type"})
        props = result["features"][0]["properties"]
        assert props["charge_balance_pct"] == 0.0


class TestDataDensityCollection:
    def test_counts_and_span(self, tmp_path):
        site = _trend_site(rid="W1")
        # 3 distinct days, one day with two readings -> 4 raw obs, 3 days.
        obs = [
            _trend_obs("2010-01-01", 50.0),
            _trend_obs("2010-01-01", 51.0),
            _trend_obs("2012-01-01", 52.0),
            _trend_obs("2014-01-01", 53.0),
        ]
        out = tmp_path / "dd.geojson"
        result = dump_data_density_collection(
            str(out), [site], [obs], {"id": "nm_dd"}, parameter_name="waterlevels"
        )
        props = result["features"][0]["properties"]
        assert props["observation_count"] == 4
        assert props["record_count"] == 3
        assert props["parameter_name"] == "waterlevels"
        assert round(props["span_years"]) == 4
        assert props["mean_interval_days"] is not None
        assert "data_density_method" in result

    def test_empty_well(self, tmp_path):
        site = _trend_site(rid="W1")
        out = tmp_path / "dd.geojson"
        result = dump_data_density_collection(str(out), [site], [[]], {"id": "nm_dd"})
        props = result["features"][0]["properties"]
        assert props["observation_count"] == 0
        assert props["record_count"] == 0
        assert props["mean_interval_days"] is None
        assert props["observations_per_year"] is None


class TestWaterLevelChangeCollection:
    def test_change_over_window(self, tmp_path):
        site = _trend_site(rid="W1")
        # Yearly readings 2010-2020; window 5yr -> start near 2015, end 2020.
        obs = [_trend_obs(f"{2010 + i}-01-01", 50.0 + i) for i in range(11)]
        out = tmp_path / "ch.geojson"
        result = dump_waterlevel_change_collection(
            str(out), [site], [obs], {"id": "nm_change"}, window_years=5
        )
        props = result["features"][0]["properties"]
        assert props["status"] == "ok"
        assert props["dtw_end"] == 60.0  # 2020 value
        assert props["dtw_start"] == 55.0  # 2015 value
        assert props["change_ft"] == 5.0  # deeper -> declining
        assert props["direction"] == "declining"
        assert round(props["actual_window_years"]) == 5
        assert "change_method" in result

    def test_rising_water_table(self, tmp_path):
        site = _trend_site(rid="W1")
        obs = [_trend_obs(f"{2010 + i}-01-01", 60.0 - i) for i in range(11)]
        out = tmp_path / "ch.geojson"
        result = dump_waterlevel_change_collection(
            str(out), [site], [obs], {"id": "nm_change"}, window_years=5
        )
        props = result["features"][0]["properties"]
        assert props["change_ft"] == -5.0
        assert props["direction"] == "rising"

    def test_insufficient_when_no_start_in_window(self, tmp_path):
        site = _trend_site(rid="W1")
        # Only two readings 10 years apart; for a 5yr window the nearest start
        # candidate (2010) is >half-window from the 2015 target -> insufficient.
        obs = [_trend_obs("2010-01-01", 50.0), _trend_obs("2020-01-01", 60.0)]
        out = tmp_path / "ch.geojson"
        result = dump_waterlevel_change_collection(
            str(out), [site], [obs], {"id": "nm_change"}, window_years=5
        )
        props = result["features"][0]["properties"]
        assert props["status"] == "insufficient"
        assert props["change_ft"] is None

    def test_single_reading_insufficient(self, tmp_path):
        site = _trend_site(rid="W1")
        out = tmp_path / "ch.geojson"
        result = dump_waterlevel_change_collection(
            str(out),
            [site],
            [[_trend_obs("2020-01-01", 50.0)]],
            {"id": "nm_change"},
            window_years=5,
        )
        props = result["features"][0]["properties"]
        assert props["status"] == "insufficient"


from backend.persisters.ogc_features import (
    dump_sar_collection,
    dump_ion_balance_collection,
    dump_wqi_collection,
    dump_waterlevel_status_collection,
    dump_seasonal_amplitude_collection,
    dump_depletion_projection_collection,
)


class TestSARCollection:
    def test_computes_sar_and_class(self, tmp_path):
        # Na=229.9 mg/L -> 10 meq; Ca=20.04 -> 1 meq; Mg=12.15 -> 1 meq.
        # SAR = 10 / sqrt((1+1)/2) = 10 -> medium (S2 starts at 10).
        recs = [
            _make_chem_record("WQP", "W1", "sodium", 229.9, well_depth=90.0),
            _make_chem_record("WQP", "W1", "calcium", 20.04),
            _make_chem_record("WQP", "W1", "magnesium", 12.15),
        ]
        out = tmp_path / "sar.geojson"
        result = dump_sar_collection(str(out), recs, {"id": "nm_sar"})
        props = result["features"][0]["properties"]
        assert props["sar"] == 10.0
        assert props["sar_class"] == "medium"
        assert props["sodium"] == 229.9
        assert props["well_depth"] == 90.0
        assert "sar_method" in result

    def test_low_class(self, tmp_path):
        # Na=22.99 -> 1 meq; Ca=80.16 -> 4 meq; Mg=24.3 -> 2 meq.
        # SAR = 1 / sqrt(3) = 0.58 -> low.
        recs = [
            _make_chem_record("WQP", "W1", "sodium", 22.99),
            _make_chem_record("WQP", "W1", "calcium", 80.16),
            _make_chem_record("WQP", "W1", "magnesium", 24.3),
        ]
        out = tmp_path / "sar.geojson"
        result = dump_sar_collection(str(out), recs, {"id": "nm_sar"})
        props = result["features"][0]["properties"]
        assert props["sar"] == 0.58
        assert props["sar_class"] == "low"

    def test_missing_sodium_insufficient(self, tmp_path):
        recs = [
            _make_chem_record("WQP", "W1", "calcium", 20.04),
            _make_chem_record("WQP", "W1", "magnesium", 12.15),
        ]
        out = tmp_path / "sar.geojson"
        result = dump_sar_collection(str(out), recs, {"id": "nm_sar"})
        props = result["features"][0]["properties"]
        assert props["sar"] is None
        assert props["sar_class"] == "insufficient"

    def test_one_divalent_ion_suffices(self, tmp_path):
        # Missing Mg treated as 0 when Ca present.
        recs = [
            _make_chem_record("WQP", "W1", "sodium", 229.9),  # 10 meq
            _make_chem_record("WQP", "W1", "calcium", 40.08),  # 2 meq
        ]
        out = tmp_path / "sar.geojson"
        result = dump_sar_collection(str(out), recs, {"id": "nm_sar"})
        props = result["features"][0]["properties"]
        assert props["sar"] == 10.0  # 10/sqrt(2/2)
        assert props["magnesium"] is None

    def test_zero_denominator_insufficient(self, tmp_path):
        recs = [
            _make_chem_record("WQP", "W1", "sodium", 229.9),
            _make_chem_record("WQP", "W1", "calcium", 0.0),
        ]
        out = tmp_path / "sar.geojson"
        result = dump_sar_collection(str(out), recs, {"id": "nm_sar"})
        props = result["features"][0]["properties"]
        assert props["sar"] is None
        assert props["sar_class"] == "insufficient"


class TestIonBalanceCollection:
    def test_balanced(self, tmp_path):
        recs = [
            _make_chem_record("WQP", "W1", "calcium", 20.04),  # 1 meq cation
            _make_chem_record("WQP", "W1", "chloride", 35.45),  # 1 meq anion
        ]
        out = tmp_path / "ib.geojson"
        result = dump_ion_balance_collection(str(out), recs, {"id": "nm_ib"})
        props = result["features"][0]["properties"]
        assert props["charge_balance_pct"] == 0.0
        assert props["balance_class"] == "balanced"
        assert props["n_cations_reported"] == 1
        assert props["n_anions_reported"] == 1
        assert "ion_balance_method" in result

    def test_suspect_when_large_imbalance(self, tmp_path):
        recs = [
            _make_chem_record("WQP", "W1", "calcium", 40.08),  # 2 meq cations
            _make_chem_record("WQP", "W1", "chloride", 35.45),  # 1 meq anions
        ]
        out = tmp_path / "ib.geojson"
        result = dump_ion_balance_collection(str(out), recs, {"id": "nm_ib"})
        props = result["features"][0]["properties"]
        # (2-1)/(2+1)*100 = 33.3 -> suspect
        assert props["charge_balance_pct"] == 33.3
        assert props["balance_class"] == "suspect"

    def test_acceptable_boundary(self, tmp_path):
        # cations 1.1, anions 0.9 -> 10.0% -> acceptable (<=10)
        recs = [
            _make_chem_record("WQP", "W1", "calcium", 20.04 * 1.1),
            _make_chem_record("WQP", "W1", "chloride", 35.45 * 0.9),
        ]
        out = tmp_path / "ib.geojson"
        result = dump_ion_balance_collection(str(out), recs, {"id": "nm_ib"})
        props = result["features"][0]["properties"]
        assert props["balance_class"] == "acceptable"

    def test_insufficient_when_no_anions(self, tmp_path):
        recs = [_make_chem_record("WQP", "W1", "calcium", 100.0)]
        out = tmp_path / "ib.geojson"
        result = dump_ion_balance_collection(str(out), recs, {"id": "nm_ib"})
        props = result["features"][0]["properties"]
        assert props["charge_balance_pct"] is None
        assert props["balance_class"] == "insufficient"


class TestWQICollection:
    THRESHOLDS = {
        "arsenic": {"mcl": 0.01, "type": "primary"},
        "nitrate": {"mcl": 10.0, "type": "primary"},
        "fluoride": {"mcl": 4.0, "type": "primary"},
    }

    def test_no_exceedance_scores_100(self, tmp_path):
        recs = [
            _mcl_record("WQP", "W1", "arsenic", 0.005),
            _mcl_record("WQP", "W1", "nitrate", 2.0),
        ]
        out = tmp_path / "wqi.geojson"
        result = dump_wqi_collection(str(out), recs, {"id": "nm_wqi"}, self.THRESHOLDS)
        props = result["features"][0]["properties"]
        assert props["wqi"] == 100.0
        assert props["wqi_class"] == "excellent"
        assert props["n_analytes_tested"] == 2
        assert props["n_exceeding"] == 0
        assert "wqi_method" in result
        assert result["mcl_thresholds"] == self.THRESHOLDS

    def test_exceedance_lowers_score(self, tmp_path):
        # 1 of 3 exceeds, mildly: F1=F2=33.33; excursion=0.1 -> nse=0.0333
        # F3 = 0.0333/(0.01*0.0333+0.01) = 3.23
        # WQI = 100 - sqrt(33.33^2*2 + 3.23^2)/1.732 ~= 72.7 -> fair
        recs = [
            _mcl_record("WQP", "W1", "arsenic", 0.011),  # 1.1x MCL
            _mcl_record("WQP", "W1", "nitrate", 2.0),
            _mcl_record("WQP", "W1", "fluoride", 1.0),
        ]
        out = tmp_path / "wqi.geojson"
        result = dump_wqi_collection(str(out), recs, {"id": "nm_wqi"}, self.THRESHOLDS)
        props = result["features"][0]["properties"]
        assert props["n_exceeding"] == 1
        assert props["exceeded_analytes"] == ["arsenic"]
        assert 70 < props["wqi"] < 75
        assert props["wqi_class"] == "fair"

    def test_severe_exceedance_poor(self, tmp_path):
        recs = [_mcl_record("WQP", "W1", "arsenic", 1.0)]  # 100x MCL
        out = tmp_path / "wqi.geojson"
        result = dump_wqi_collection(str(out), recs, {"id": "nm_wqi"}, self.THRESHOLDS)
        props = result["features"][0]["properties"]
        assert props["wqi"] < 45
        assert props["wqi_class"] == "poor"

    def test_no_scored_analytes_insufficient(self, tmp_path):
        recs = [_mcl_record("WQP", "W1", "calcium", 50.0)]  # no MCL
        out = tmp_path / "wqi.geojson"
        result = dump_wqi_collection(str(out), recs, {"id": "nm_wqi"}, self.THRESHOLDS)
        props = result["features"][0]["properties"]
        assert props["wqi"] is None
        assert props["wqi_class"] == "insufficient"
        assert props["n_analytes_tested"] == 0

    def test_analyte_values_and_dates_carried(self, tmp_path):
        recs = [_mcl_record("WQP", "W1", "arsenic", 0.02, date="2024-03-10")]
        out = tmp_path / "wqi.geojson"
        result = dump_wqi_collection(str(out), recs, {"id": "nm_wqi"}, self.THRESHOLDS)
        props = result["features"][0]["properties"]
        assert props["arsenic"] == 0.02
        assert props["arsenic_date"] == "2024-03-10"


class TestWaterLevelStatusCollection:
    def test_much_below_normal_when_deepest(self, tmp_path):
        site = _trend_site(rid="W1")
        # 11 daily points 50..59, latest 100 (deepest ever).
        obs = [_trend_obs(f"{2010 + i}-01-01", 50.0 + i) for i in range(10)]
        obs.append(_trend_obs("2021-01-01", 100.0))
        out = tmp_path / "st.geojson"
        result = dump_waterlevel_status_collection(
            str(out), [site], [obs], {"id": "nm_st"}
        )
        props = result["features"][0]["properties"]
        assert props["latest_dtw"] == 100.0
        assert props["dtw_percentile"] > 90
        assert props["status"] == "much below normal"
        assert props["min_dtw"] == 50.0
        assert props["max_dtw"] == 100.0
        assert "status_method" in result

    def test_much_above_normal_when_shallowest(self, tmp_path):
        site = _trend_site(rid="W1")
        obs = [_trend_obs(f"{2010 + i}-01-01", 50.0 + i) for i in range(10)]
        obs.append(_trend_obs("2021-01-01", 10.0))  # shallowest ever
        out = tmp_path / "st.geojson"
        result = dump_waterlevel_status_collection(
            str(out), [site], [obs], {"id": "nm_st"}
        )
        props = result["features"][0]["properties"]
        assert props["dtw_percentile"] < 10
        assert props["status"] == "much above normal"

    def test_normal_mid_record(self, tmp_path):
        site = _trend_site(rid="W1")
        # Values 50..60 then latest 55 -> mid-record.
        obs = [_trend_obs(f"{2010 + i}-01-01", 50.0 + i) for i in range(11)]
        obs.append(_trend_obs("2021-06-01", 55.0))
        out = tmp_path / "st.geojson"
        result = dump_waterlevel_status_collection(
            str(out), [site], [obs], {"id": "nm_st"}
        )
        props = result["features"][0]["properties"]
        assert props["status"] == "normal"

    def test_insufficient_below_min_records(self, tmp_path):
        site = _trend_site(rid="W1")
        obs = [_trend_obs(f"{2010 + i}-01-01", 50.0) for i in range(5)]
        out = tmp_path / "st.geojson"
        result = dump_waterlevel_status_collection(
            str(out), [site], [obs], {"id": "nm_st"}
        )
        props = result["features"][0]["properties"]
        assert props["status"] == "insufficient"
        assert props["dtw_percentile"] is None
        assert props["latest_dtw"] == 50.0  # stats still reported

    def test_empty_well(self, tmp_path):
        site = _trend_site(rid="W1")
        out = tmp_path / "st.geojson"
        result = dump_waterlevel_status_collection(
            str(out), [site], [[]], {"id": "nm_st"}
        )
        props = result["features"][0]["properties"]
        assert props["status"] == "insufficient"
        assert props["latest_dtw"] is None
        assert props["record_count"] == 0


class TestSeasonalAmplitudeCollection:
    def test_amplitude_per_qualifying_year(self, tmp_path):
        site = _trend_site(rid="W1")
        obs = []
        # 2020: 4 readings spread 50..60 -> amplitude 10
        for month, v in [(1, 50.0), (4, 55.0), (7, 60.0), (10, 52.0)]:
            obs.append(_trend_obs(f"2020-{month:02d}-01", v))
        # 2021: 4 readings 50..54 -> amplitude 4
        for month, v in [(1, 50.0), (4, 51.0), (7, 54.0), (10, 50.0)]:
            obs.append(_trend_obs(f"2021-{month:02d}-01", v))
        # 2022: only 2 readings -> not qualifying
        obs.append(_trend_obs("2022-01-01", 10.0))
        obs.append(_trend_obs("2022-07-01", 90.0))
        out = tmp_path / "sa.geojson"
        result = dump_seasonal_amplitude_collection(
            str(out), [site], [obs], {"id": "nm_sa"}, min_days_per_year=4
        )
        props = result["features"][0]["properties"]
        assert props["n_years_with_data"] == 3
        assert props["n_years_used"] == 2
        assert props["max_amplitude_ft"] == 10.0
        assert props["max_amplitude_year"] == 2020
        assert props["min_amplitude_ft"] == 4.0
        assert props["mean_amplitude_ft"] == 7.0
        assert props["status"] == "ok"
        assert "seasonal_amplitude_method" in result

    def test_insufficient_when_no_year_qualifies(self, tmp_path):
        site = _trend_site(rid="W1")
        obs = [_trend_obs("2020-01-01", 50.0), _trend_obs("2021-01-01", 60.0)]
        out = tmp_path / "sa.geojson"
        result = dump_seasonal_amplitude_collection(
            str(out), [site], [obs], {"id": "nm_sa"}, min_days_per_year=4
        )
        props = result["features"][0]["properties"]
        assert props["status"] == "insufficient"
        assert props["mean_amplitude_ft"] is None
        assert props["n_years_with_data"] == 2
        assert props["n_years_used"] == 0


class TestDepletionProjectionCollection:
    def test_projects_declining_well(self, tmp_path):
        # DTW rising 1 ft/yr from 50; latest (2021) 61; depth 100 ->
        # remaining 39 ft, ~39 years to depletion.
        site = _trend_site(rid="W1", well_depth=100.0)
        obs = [_trend_obs(f"{2010 + i}-01-01", 50.0 + i) for i in range(12)]
        out = tmp_path / "dp.geojson"
        result = dump_depletion_projection_collection(
            str(out), [site], [obs], {"id": "nm_dp"}
        )
        props = result["features"][0]["properties"]
        assert props["status"] == "projected"
        assert props["trend_category"] == "increasing"
        assert props["slope_ft_per_year"] == 1.0
        assert props["latest_dtw"] == 61.0
        assert props["remaining_ft"] == 39.0
        assert props["years_to_depletion"] == 39.0
        assert props["projected_depletion_year"] == 2021 + 39
        assert "depletion_method" in result

    def test_not_declining(self, tmp_path):
        site = _trend_site(rid="W1", well_depth=100.0)
        obs = [_trend_obs(f"{2010 + i}-01-01", 60.0 - i) for i in range(12)]
        out = tmp_path / "dp.geojson"
        result = dump_depletion_projection_collection(
            str(out), [site], [obs], {"id": "nm_dp"}
        )
        props = result["features"][0]["properties"]
        assert props["status"] == "not declining"
        assert props["years_to_depletion"] is None

    def test_no_well_depth(self, tmp_path):
        site = _trend_site(rid="W1", well_depth=None)
        obs = [_trend_obs(f"{2010 + i}-01-01", 50.0 + i) for i in range(12)]
        out = tmp_path / "dp.geojson"
        result = dump_depletion_projection_collection(
            str(out), [site], [obs], {"id": "nm_dp"}
        )
        props = result["features"][0]["properties"]
        assert props["status"] == "no well depth"
        assert props["slope_ft_per_year"] == 1.0  # trend still reported

    def test_dtw_exceeds_well_depth(self, tmp_path):
        site = _trend_site(rid="W1", well_depth=55.0)
        obs = [
            _trend_obs(f"{2010 + i}-01-01", 50.0 + i) for i in range(12)
        ]  # latest 61
        out = tmp_path / "dp.geojson"
        result = dump_depletion_projection_collection(
            str(out), [site], [obs], {"id": "nm_dp"}
        )
        props = result["features"][0]["properties"]
        assert props["status"] == "dtw exceeds well depth"
        assert props["years_to_depletion"] is None

    def test_not_enough_data(self, tmp_path):
        site = _trend_site(rid="W1", well_depth=100.0)
        obs = [_trend_obs("2020-01-01", 50.0)]
        out = tmp_path / "dp.geojson"
        result = dump_depletion_projection_collection(
            str(out), [site], [obs], {"id": "nm_dp"}
        )
        props = result["features"][0]["properties"]
        assert props["status"] == "not enough data"
        assert props["trend_category"] is None


class TestWellCorrelationCollection:
    def _sites(self):
        return [
            {
                "source": "NMBGMR",
                "id": "W1",
                "name": "Well 1",
                "latitude": 34.0,
                "longitude": -106.0,
                "elevation": 1600.0,
                "well_depth": 100,
                "usgs_site_id": "08313000",
                "alternate_site_id": "P1",
            },
            {
                "source": "USGS-NWIS",
                "id": "USGS-08313000",
                "name": "NWIS",
                "latitude": 34.0001,
                "longitude": -106.0,
                "well_depth": 100,
            },
            {
                "source": "NMOSEPOD",
                "id": "P1",
                "name": None,
                "latitude": 34.0,
                "longitude": -106.0,
            },
        ]

    def test_ogc_required_fields_and_one_feature_per_well(self, tmp_path):
        from backend.persisters.ogc_features import dump_well_correlation_collection

        out = tmp_path / "wc.geojson"
        coll = dump_well_correlation_collection(
            str(out), self._sites(), {"id": "nm_well_correlation"}
        )
        assert coll["type"] == "FeatureCollection"
        assert coll["id"] == "nm_well_correlation"
        assert coll["numberReturned"] == 3
        assert "timeStamp" in coll
        assert "correlation_method" in coll
        assert len(coll["features"]) == 3
        for f in coll["features"]:
            assert "id" in f
            assert f["geometry"]["type"] == "Point"

    def test_cluster_and_pod_links(self, tmp_path):
        from backend.persisters.ogc_features import dump_well_correlation_collection

        out = tmp_path / "wc.geojson"
        coll = dump_well_correlation_collection(
            str(out), self._sites(), {"id": "nm_well_correlation"}
        )
        props = {f["properties"]["id"]: f["properties"] for f in coll["features"]}
        w1 = props["W1"]
        # all three collapse to one cluster
        assert w1["cluster_size"] == 3
        assert w1["n_agencies"] == 3
        assert "P1" in w1["ose_pod_ids"]
        assert "USGS-NWIS:USGS-08313000" in w1["linked_site_ids"]
        # nested map serialized to a JSON string
        assert isinstance(w1["linked_by_agency"], str)
        assert json.loads(w1["linked_by_agency"])["NMOSEPOD"] == ["P1"]

    def test_writes_valid_geojson_file(self, tmp_path):
        from backend.persisters.ogc_features import dump_well_correlation_collection

        out = tmp_path / "wc.geojson"
        dump_well_correlation_collection(
            str(out), self._sites(), {"id": "nm_well_correlation"}
        )
        with open(out) as f:
            data = json.load(f)
        assert data["type"] == "FeatureCollection"

    def test_empty_sites(self, tmp_path):
        from backend.persisters.ogc_features import dump_well_correlation_collection

        out = tmp_path / "wc.geojson"
        coll = dump_well_correlation_collection(
            str(out), [], {"id": "nm_well_correlation"}
        )
        assert coll["numberReturned"] == 0
        assert coll["features"] == []


from shapely.geometry import Polygon

from backend.persisters.ogc_features import dump_well_density_collection


def _square_county(name, fips, x0, y0, side=1.0):
    """A simple axis-aligned square 'county' polygon in WGS84 degrees, sized so
    area_sq_km is trivial to reason about (not real-world accurate — tests
    check assignment/counting logic, not geodesy)."""
    poly = Polygon([
        (x0, y0), (x0 + side, y0), (x0 + side, y0 + side), (x0, y0 + side),
    ])
    return {"name": name, "fips": fips, "geometry": poly, "area_sq_km": 100.0}


def _density_site(source, rid, lon, lat):
    return {"source": source, "id": rid, "latitude": lat, "longitude": lon}


class TestWellDensityCollection:
    def test_assigns_wells_to_covering_county(self, tmp_path):
        counties = [
            _square_county("A", "001", 0, 0),
            _square_county("B", "003", 10, 10),
        ]
        sites = [
            _density_site("NMBGMR", "W1", 0.5, 0.5),   # inside A
            _density_site("NMBGMR", "W2", 0.2, 0.8),   # inside A
            _density_site("USGS", "W3", 10.5, 10.5),   # inside B
        ]
        out = tmp_path / "wd.geojson"
        result = dump_well_density_collection(str(out), counties, sites, {"id": "nm_wd"})

        assert result["numberReturned"] == 2  # one feature per county
        by_name = {f["properties"]["county"]: f["properties"] for f in result["features"]}
        assert by_name["A"]["well_count"] == 2
        assert by_name["B"]["well_count"] == 1
        assert by_name["A"]["wells_per_sq_km"] == 0.02
        assert result["unassigned_well_count"] == 0
        assert "well_density_method" in result

    def test_unassigned_when_outside_every_polygon(self, tmp_path):
        counties = [_square_county("A", "001", 0, 0)]
        sites = [
            _density_site("NMBGMR", "W1", 0.5, 0.5),   # inside
            _density_site("NMBGMR", "W2", 99.0, 99.0),  # outside
        ]
        out = tmp_path / "wd.geojson"
        result = dump_well_density_collection(str(out), counties, sites, {"id": "nm_wd"})
        assert result["features"][0]["properties"]["well_count"] == 1
        assert result["unassigned_well_count"] == 1

    def test_dedupes_by_source_and_id(self, tmp_path):
        counties = [_square_county("A", "001", 0, 0)]
        sites = [
            _density_site("NMBGMR", "W1", 0.5, 0.5),
            _density_site("NMBGMR", "W1", 0.5, 0.5),  # duplicate, same source+id
        ]
        out = tmp_path / "wd.geojson"
        result = dump_well_density_collection(str(out), counties, sites, {"id": "nm_wd"})
        assert result["features"][0]["properties"]["well_count"] == 1

    def test_missing_coordinates_skipped(self, tmp_path):
        counties = [_square_county("A", "001", 0, 0)]
        sites = [
            _density_site("NMBGMR", "W1", None, None),
            _density_site("NMBGMR", "W2", 0.5, 0.5),
        ]
        out = tmp_path / "wd.geojson"
        result = dump_well_density_collection(str(out), counties, sites, {"id": "nm_wd"})
        assert result["features"][0]["properties"]["well_count"] == 1
        assert result["unassigned_well_count"] == 0

    def test_feature_geometry_is_polygon_not_point(self, tmp_path):
        counties = [_square_county("A", "001", 0, 0)]
        out = tmp_path / "wd.geojson"
        result = dump_well_density_collection(str(out), counties, [], {"id": "nm_wd"})
        assert result["features"][0]["geometry"]["type"] == "Polygon"

    def test_zero_area_county_density_none(self, tmp_path):
        county = _square_county("A", "001", 0, 0)
        county["area_sq_km"] = 0.0
        out = tmp_path / "wd.geojson"
        result = dump_well_density_collection(
            str(out), [county], [_density_site("NMBGMR", "W1", 0.5, 0.5)], {"id": "nm_wd"}
        )
        assert result["features"][0]["properties"]["wells_per_sq_km"] is None

    def test_ogc_required_fields(self, tmp_path):
        out = tmp_path / "wd.geojson"
        result = dump_well_density_collection(
            str(out), [_square_county("A", "001", 0, 0)], [], {"id": "nm_wd"}
        )
        assert result["type"] == "FeatureCollection"
        assert result["id"] == "nm_wd"
        assert "timeStamp" in result


from backend.persisters.ogc_features import dump_basin_well_density_collection


def _square_basin(name, x0, y0, side=1.0):
    poly = Polygon([
        (x0, y0), (x0 + side, y0), (x0 + side, y0 + side), (x0, y0 + side),
    ])
    return {"name": name, "geometry": poly, "area_sq_km": 100.0}


class TestBasinWellDensityCollection:
    def test_assigns_wells_to_covering_basin(self, tmp_path):
        basins = [
            _square_basin("Estancia", 0, 0),
            _square_basin("Mimbres", 10, 10),
        ]
        sites = [
            _density_site("NMBGMR", "W1", 0.5, 0.5),   # inside Estancia
            _density_site("NMBGMR", "W2", 0.2, 0.8),   # inside Estancia
            _density_site("USGS", "W3", 10.5, 10.5),   # inside Mimbres
        ]
        out = tmp_path / "bd.geojson"
        result = dump_basin_well_density_collection(str(out), basins, sites, {"id": "nm_bd"})

        assert result["numberReturned"] == 2  # one feature per basin
        by_name = {f["properties"]["basin"]: f["properties"] for f in result["features"]}
        assert by_name["Estancia"]["well_count"] == 2
        assert by_name["Mimbres"]["well_count"] == 1
        assert by_name["Estancia"]["wells_per_sq_km"] == 0.02
        assert result["unassigned_well_count"] == 0
        assert "basin_density_method" in result

    def test_unassigned_outside_every_declared_basin(self, tmp_path):
        basins = [_square_basin("Estancia", 0, 0)]
        sites = [
            _density_site("NMBGMR", "W1", 0.5, 0.5),   # inside
            _density_site("NMBGMR", "W2", 99.0, 99.0),  # undeclared area
        ]
        out = tmp_path / "bd.geojson"
        result = dump_basin_well_density_collection(str(out), basins, sites, {"id": "nm_bd"})
        assert result["features"][0]["properties"]["well_count"] == 1
        assert result["unassigned_well_count"] == 1

    def test_dedupes_by_source_and_id(self, tmp_path):
        basins = [_square_basin("Estancia", 0, 0)]
        sites = [
            _density_site("NMBGMR", "W1", 0.5, 0.5),
            _density_site("NMBGMR", "W1", 0.5, 0.5),
        ]
        out = tmp_path / "bd.geojson"
        result = dump_basin_well_density_collection(str(out), basins, sites, {"id": "nm_bd"})
        assert result["features"][0]["properties"]["well_count"] == 1

    def test_feature_geometry_is_polygon_not_point(self, tmp_path):
        basins = [_square_basin("Estancia", 0, 0)]
        out = tmp_path / "bd.geojson"
        result = dump_basin_well_density_collection(str(out), basins, [], {"id": "nm_bd"})
        assert result["features"][0]["geometry"]["type"] == "Polygon"

    def test_zero_area_basin_density_none(self, tmp_path):
        basin = _square_basin("Estancia", 0, 0)
        basin["area_sq_km"] = 0.0
        out = tmp_path / "bd.geojson"
        result = dump_basin_well_density_collection(
            str(out), [basin], [_density_site("NMBGMR", "W1", 0.5, 0.5)], {"id": "nm_bd"}
        )
        assert result["features"][0]["properties"]["wells_per_sq_km"] is None

    def test_no_fips_property(self, tmp_path):
        # Basins have no FIPS (county-only concept) — property shouldn't leak.
        basins = [_square_basin("Estancia", 0, 0)]
        out = tmp_path / "bd.geojson"
        result = dump_basin_well_density_collection(str(out), basins, [], {"id": "nm_bd"})
        assert "fips" not in result["features"][0]["properties"]

    def test_ogc_required_fields(self, tmp_path):
        out = tmp_path / "bd.geojson"
        result = dump_basin_well_density_collection(
            str(out), [_square_basin("Estancia", 0, 0)], [], {"id": "nm_bd"}
        )
        assert result["type"] == "FeatureCollection"
        assert result["id"] == "nm_bd"
        assert "timeStamp" in result


from datetime import datetime, timezone

from backend.persisters.ogc_features import (
    dump_pod_age_by_county_collection,
    dump_pod_age_points_collection,
)

# Completion years are relative to "now" so the trailing-10-year window (and
# these tests) stay valid over time rather than pinning a calendar year.
_CY = datetime.now(timezone.utc).year


def _pod_site(rid, lon, lat, year=None, source="NMOSEPOD", **extra):
    """A POD site payload as collect_sites would emit it. *year* becomes an ISO
    ``well_completion_date``; None means the well has no recorded date."""
    site = {
        "source": source,
        "id": rid,
        "latitude": lat,
        "longitude": lon,
        "well_completion_date": f"{year}-06-15" if year is not None else None,
    }
    site.update(extra)
    return site


class TestPodAgeByCountyCollection:
    def test_bins_recent_pods_by_year_per_county(self, tmp_path):
        counties = [
            _square_county("A", "001", 0, 0),
            _square_county("B", "003", 10, 10),
        ]
        sites = [
            _pod_site("P1", 0.5, 0.5, _CY),       # A, this year
            _pod_site("P2", 0.2, 0.8, _CY - 1),   # A, last year
            _pod_site("P3", 10.5, 10.5, _CY),     # B, this year
        ]
        out = tmp_path / "pod.geojson"
        result = dump_pod_age_by_county_collection(
            str(out), counties, sites, {"id": "nm_pod"}, years_back=10
        )
        assert result["numberReturned"] == 2  # one feature per county
        by_name = {f["properties"]["county"]: f["properties"] for f in result["features"]}
        assert by_name["A"]["total_recent_pods"] == 2
        assert by_name["A"][f"year_{_CY}"] == 1
        assert by_name["A"][f"year_{_CY - 1}"] == 1
        assert by_name["B"]["total_recent_pods"] == 1
        assert result["total_recent_pods"] == 3
        assert result["yearly_totals"][_CY] == 2  # both A- and B-this-year wells
        assert result["unassigned_pod_count"] == 0
        assert "pod_age_method" in result

    def test_excludes_pods_outside_window_and_non_pod_sources(self, tmp_path):
        counties = [_square_county("A", "001", 0, 0)]
        sites = [
            _pod_site("P1", 0.5, 0.5, _CY),            # in window
            _pod_site("P2", 0.5, 0.5, _CY - 20),       # too old
            _pod_site("P3", 0.5, 0.5, None),           # no date
            _pod_site("P4", 0.5, 0.5, _CY, source="NMBGMR"),  # not a POD source
        ]
        out = tmp_path / "pod.geojson"
        result = dump_pod_age_by_county_collection(
            str(out), counties, sites, {"id": "nm_pod"}, years_back=10
        )
        assert result["total_recent_pods"] == 1
        assert result["features"][0]["properties"]["total_recent_pods"] == 1

    def test_dedupes_by_source_and_id(self, tmp_path):
        counties = [_square_county("A", "001", 0, 0)]
        sites = [
            _pod_site("P1", 0.5, 0.5, _CY),
            _pod_site("P1", 0.5, 0.5, _CY),  # duplicate
        ]
        out = tmp_path / "pod.geojson"
        result = dump_pod_age_by_county_collection(
            str(out), counties, sites, {"id": "nm_pod"}, years_back=10
        )
        assert result["total_recent_pods"] == 1

    def test_unassigned_when_outside_every_polygon(self, tmp_path):
        counties = [_square_county("A", "001", 0, 0)]
        sites = [
            _pod_site("P1", 0.5, 0.5, _CY),     # inside
            _pod_site("P2", 99.0, 99.0, _CY),   # outside
        ]
        out = tmp_path / "pod.geojson"
        result = dump_pod_age_by_county_collection(
            str(out), counties, sites, {"id": "nm_pod"}, years_back=10
        )
        assert result["unassigned_pod_count"] == 1
        assert result["features"][0]["properties"]["total_recent_pods"] == 1
        # invariant: per-county totals + unassigned == collection total
        assigned = sum(
            f["properties"]["total_recent_pods"] for f in result["features"]
        )
        assert assigned + result["unassigned_pod_count"] == result["total_recent_pods"]

    def test_fastest_growing_county_is_steepest_positive_slope(self, tmp_path):
        counties = [
            _square_county("Flat", "001", 0, 0),
            _square_county("Rising", "003", 10, 10),
        ]
        # Flat: one well two years ago. Rising: increasing 1->2->3 over last 3 yrs.
        sites = [
            _pod_site("F1", 0.5, 0.5, _CY - 2),
            _pod_site("R1", 10.5, 10.5, _CY - 2),
            _pod_site("R2", 10.5, 10.5, _CY - 1),
            _pod_site("R3", 10.6, 10.5, _CY - 1),
            _pod_site("R4", 10.5, 10.5, _CY),
            _pod_site("R5", 10.6, 10.5, _CY),
            _pod_site("R6", 10.7, 10.5, _CY),
        ]
        out = tmp_path / "pod.geojson"
        result = dump_pod_age_by_county_collection(
            str(out), counties, sites, {"id": "nm_pod"}, years_back=10
        )
        assert result["fastest_growing_county"] == "Rising"
        assert result["fastest_growing_pods_per_year"] > 0

    def test_feature_geometry_is_polygon(self, tmp_path):
        counties = [_square_county("A", "001", 0, 0)]
        out = tmp_path / "pod.geojson"
        result = dump_pod_age_by_county_collection(
            str(out), counties, [], {"id": "nm_pod"}, years_back=10
        )
        assert result["features"][0]["geometry"]["type"] == "Polygon"
        assert result["total_recent_pods"] == 0


class TestPodAgePointsCollection:
    def test_one_point_feature_per_recent_pod(self, tmp_path):
        counties = [_square_county("A", "001", 0, 0)]
        sites = [
            _pod_site("P1", 0.5, 0.5, _CY, aquifer="Santa Fe", well_depth=100),
            _pod_site("P2", 0.6, 0.6, _CY - 1),
            _pod_site("P3", 0.5, 0.5, _CY - 20),  # too old, excluded
        ]
        out = tmp_path / "pts.geojson"
        result = dump_pod_age_points_collection(
            str(out), sites, counties, {"id": "nm_pod_pts"}, years_back=10
        )
        assert result["numberReturned"] == 2
        assert result["total_recent_pods"] == 2
        geom_types = {f["geometry"]["type"] for f in result["features"]}
        assert geom_types == {"Point"}
        props = {f["properties"]["id"]: f["properties"] for f in result["features"]}
        assert props["P1"]["completion_year"] == _CY
        assert props["P1"]["county"] == "A"
        assert props["P1"]["aquifer"] == "Santa Fe"

    def test_point_outside_counties_has_null_county(self, tmp_path):
        counties = [_square_county("A", "001", 0, 0)]
        sites = [_pod_site("P1", 99.0, 99.0, _CY)]
        out = tmp_path / "pts.geojson"
        result = dump_pod_age_points_collection(
            str(out), sites, counties, {"id": "nm_pod_pts"}, years_back=10
        )
        assert result["features"][0]["properties"]["county"] is None
        assert result["total_recent_pods"] == 1

    def test_dedupes_and_yearly_totals(self, tmp_path):
        counties = [_square_county("A", "001", 0, 0)]
        sites = [
            _pod_site("P1", 0.5, 0.5, _CY),
            _pod_site("P1", 0.5, 0.5, _CY),  # duplicate
            _pod_site("P2", 0.5, 0.5, _CY - 1),
        ]
        out = tmp_path / "pts.geojson"
        result = dump_pod_age_points_collection(
            str(out), sites, counties, {"id": "nm_pod_pts"}, years_back=10
        )
        assert result["total_recent_pods"] == 2
        assert sum(result["yearly_totals"].values()) == 2
