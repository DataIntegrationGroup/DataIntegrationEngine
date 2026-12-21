# ===============================================================================
# Copyright 2024 Jake Ross
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
# ===============================================================================
from datetime import datetime, time, timezone
from dotenv import load_dotenv
import os
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator
from jsonpath_ng.ext import parse

from backend import get_bool_env_variable
from backend.connectors._dlt import fetch_json_records
from backend.connectors import NM_STATE_BOUNDING_POLYGON
from backend.connectors.nmbgmr.transformer import (
    NMBGMRSiteTransformer,
    NMBGMRWaterLevelTransformer,
    NMBGMRAnalyteTransformer,
)
from backend.connectors.mappings import NMBGMR_ANALYTE_MAPPING
from backend.constants import (
    FEET,
    DTW,
    DT_MEASURED,
    PARAMETER_NAME,
    PARAMETER_UNITS,
    PARAMETER_VALUE,
    SOURCE_PARAMETER_NAME,
    SOURCE_PARAMETER_UNITS,
    APPROVAL_STATUS,
    QUALIFIER,
)
from backend.source import (
    BaseWaterLevelSource,
    BaseSiteSource,
    BaseAnalyteSource,
    get_terminal_record,
    get_analyte_search_param,
    make_site_list,
)
if TYPE_CHECKING:
    from backend.record import SiteRecord


# Set timeout to 15 minutes for analyte and water level requests since some sites have a large number of records and the NMBGMR API can be slow to respond.
# Don't use timeout=None since that can cause the request to hang indefinitely if there are issues with the API.
# Instead, catch timeout and other exceptions and retry the request up to 7 times with a delay between retries.

TIMEOUT=15*60


# Page size requested from /water_wells/items (the server may cap it lower).
SITES_ONLY_PAGE_LIMIT = 1000

MOUNTAIN_TZ = ZoneInfo("America/Denver")

load_dotenv()


def _utc_to_mountain(dt: str | None) -> str | None:
    """
    Convert a UTC datetime string returned by the OcotilloAPI to Mountain
    time (MST/MDT, depending on the date) formatted as "YYYY-MM-DD HH:MM:SS".

    Naive datetimes are assumed to be UTC. A time of 00:00:00 is a placeholder
    for an unknown time and is not converted. None is passed through so that
    _clean_records can drop those records.

    Parameters
    ----------
    dt : str | None
        The UTC datetime string, e.g. "2024-01-15T15:30:00Z".

    Returns
    -------
    str | None
        The Mountain time datetime string, e.g. "2024-01-15 08:30:00".
    """
    if dt is None:
        return None
    parsed = datetime.fromisoformat(dt)
    # a time of 00:00:00 is a placeholder for an unknown time, so leave it as-is
    if parsed.time() == time(0, 0, 0):
        return parsed.strftime("%Y-%m-%d %H:%M:%S")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(MOUNTAIN_TZ).strftime("%Y-%m-%d %H:%M:%S")


def _make_url(collection :str) -> str:
    """
    Make a URL for the specified collection in the OcotilloAPI OGC API collections.

    Parameters
    ----------
    collection : str
        The name of the collection for which to make the URL.

    Returns
    -------
    str
        The URL for the specified collection.
    """
    if os.getenv("IS_TESTING_ENV") == "1":
        url = f"http://localhost:8000/ogcapi/collections/{collection}"
    else:
        url = f"https://ocotillo-api.newmexicowaterdata.org/ogcapi/collections/{collection}"
    return url


def make_analyte_qualifier_pairs(analytes: list[str]) -> str:
    """
    Make a string of comma-separated analyte and qualifier pairs. Such as
    "Ca,Ca qualifier,Mg,Mg qualifier"

    Parameters
    ----------
    analytes : list[str]
        A list of analytes for which to make the pairs.

    Returns
    -------
    str
        A string of comma-separated analyte and qualifier pairs.
    """
    qualifiers = [f"{analyte} qualifier" for analyte in analytes]
    analyte_qualifier_pairs = zip(analytes, qualifiers)
    return ",".join([f"{analyte},{qualifier}" for analyte, qualifier in analyte_qualifier_pairs])

class NMBGMRSiteSource(BaseSiteSource):
    chunk_size = 10
    bounding_polygon = NM_STATE_BOUNDING_POLYGON

    def __init__(self):
        super().__init__(transformer=NMBGMRSiteTransformer())

    def health(self):
        # because the config is no longer instantiated with the 
        # collection it needs to be evaluated in each method
        if self.config.parameter.lower() == "waterlevels":
            self.collection = "manual_waterlevels"
        else:
            self.collection = "water_chemistry"
        try:
            resp = self._execute_json_request(
                _make_url(self.collection)
            )
            return bool(resp)
        except Exception:
            return False

    def get_records(self):
        params = {}

        """
        Developer's note:

        This fetches data from the /water_wells feature collection in the OcotilloAPI OGC API.
        As of 12/15/2026 that does not report "usgs_site_id" or "alternate_site_id".
        This would preclude explicit linking of water well records to external site identifiers
        when making the well correlation product. These fields should be added to 
        the /water_wells feature collection in the OcotilloAPI OGC API to enable this explicit linking.
        """
        if self.config.sites_only:
            # /water_wells/items is an OGC API Features collection and pages its
            # results; follow the rel="next" links so every well is returned.
            # Build a new paginator for each call because it keeps cursor state.
            url = _make_url("water_wells/items")
            self.log(f"HTTP GET (paginated) source={self.tag} url={url}")
            sites = fetch_json_records(
                url,
                params={"limit": SITES_ONLY_PAGE_LIMIT},
                data_selector="features",
                paginator=JSONLinkPaginator(next_url_path=parse("links[?rel='next'].href")),
            )
            return sites


        if self.config.parameter.lower() == "waterlevels":
            self.collection = "manual_waterlevels"
            params["parameter-name"] = "groundwater level below ground surface,groundwater level reason"
        else:
            self.collection = "water_chemistry"
            analytes = get_analyte_search_param(
                self.config.parameter, NMBGMR_ANALYTE_MAPPING
            )
            parameter_name = make_analyte_qualifier_pairs(analytes)
            params["parameter-name"] = parameter_name
            

        """
        Developer's notes

        - The OcotilloAPI OGC EDR returns a FeatureCollection of GeoJSONs with no pagination
        - If we run into a 413: request too large error in the future, we'll need to use tiles to cover New Mexico via the bbox query parameter.
        """
        sites = self._execute_json_request(
            _make_url(f"{self.collection}/locations"), params, tag="features", timeout=TIMEOUT
        )
        water_well_sites = self.restrict_sites_to_water_wells(sites)

        return water_well_sites


    def restrict_sites_to_water_wells(self, sites: list[dict]) -> list[dict]:
        """
        Manual water levels are restricted to water wells, but any thing_type
        can be present in the sites list for water chemistry.
        """
        return [site for site in sites if site.get("properties", {}).get("thing_type") == "water well"]   


class NMBGMRAnalyteSource(BaseAnalyteSource):
    def __init__(self):
        super().__init__(transformer=NMBGMRAnalyteTransformer())

    def _clean_records(self, records):
        """
        Skip records that were not analyzed on the specific date. Those are always
        returned as None.
        """
        return [r for r in records if r["og_qualifier"] != "Not analyzed on this date" and r["datetime_measured"] is not None]

    def get_records(self, site_records: "list[SiteRecord] | SiteRecord") -> list[dict]:
        analytes = get_analyte_search_param(
            self.config.parameter, NMBGMR_ANALYTE_MAPPING
        )
        params = {"parameter-name": make_analyte_qualifier_pairs(analytes)}

        all_records = []

        if not isinstance(site_records, list):
            site_records = [site_records]

        for site_record in site_records:
            # observations need to be extracted one site at a time
            # while slow it's not a big concern because this is run at night on a regaular
            # cadence via orchestration
            self.log(f"Fetching records for site: {site_record.id}")
            url = _make_url(f"water_chemistry/locations/{site_record.id}")

            """
            Developer's note:

            A failure for a single site stops the entire extraction process for
            NMBGMR data. This raises a PartialOrNoDataError exception in 
            backend/unifier.py::_site_wrapper. Not have a try/catch statement
            here maintains the old behavior. If this is to be changed with a 
            try/catch statement and a warning log then we'd need to ensure that
            the log will get captured appropriately by the orchestration system.
            """
            site_observation_records = self._execute_json_request(url, params=params, tag="", timeout=TIMEOUT, allow_empty=True)

            if site_observation_records is None:
                """
                Developer's note

                Querying /collections/water_chemistry/locations?parameter-name=<analyte>,<analyte> qualifier grabs wells
                if and only if they have those analytes. This means that
                every single well (site_record) must have coverages. That being
                said, if there is no data for a location (which can't, or at
                least shouldn't, be the case), the
                /collections/water_chemistry/locations/{locId}?parameter-name=<analyte>,<analyte> qualifier endpoint
                should return a 204 status code.

                _execute_json_request returns None if the status code is 204
                """
                self.warn(f"No data for site {site_record.id} (204 No Content)")
                continue

            for analyte in analytes:
                # this shouldn't happen, but if an analyte is missing from a range we should skip it, otherwise we'll encounter errors
                if analyte not in site_observation_records["coverages"][0]["ranges"]:
                    self.warn(f"Missing analyte {analyte} for site {site_record.id}, skipping")
                    continue

                # extract lists and then stitch them together to form a complete time series
                datetimes = site_observation_records["coverages"][0]["domain"]["axes"]["t"]["values"]
                observations = site_observation_records["coverages"][0]["ranges"][analyte]["values"]
                qualifiers = site_observation_records["coverages"][0]["ranges"][f"{analyte} qualifier"]["values"]
                unit = site_observation_records["parameters"][analyte]["unit"]["symbol"]

                # TODO: after Ocotillo SBAC work is complete determine if og_approval_status is "approved" or a different value
                for dt, observation, qualifier in zip(datetimes, observations, qualifiers):
                    all_records.append({
                        "id": site_record.id,
                        "og_value": observation,
                        "datetime_measured": dt,
                        "og_parameter_units": unit,
                        "og_parameter_name": analyte,
                        "og_approval_status": "approved",
                        "og_qualifier": qualifier
                    })

        return all_records


    def _extract_site_records(self, records, site_record):
        return [ri for ri in records if ri["id"] == site_record.id]

    def _extract_source_parameter_units(self, records):
        return [r["og_parameter_units"] for r in records]

    def _extract_terminal_record(self, records, position):
        record = get_terminal_record(records, "datetime_measured", position=position)
        return {
            "value": record["og_value"],
            "datetime": record["datetime_measured"],
            "source_parameter_units": record["og_parameter_units"],
            "source_parameter_name": record["og_parameter_name"],
        }

    def _extract_source_parameter_results(self, records):
        return [r["og_value"] for r in records]

    def _extract_parameter_dates(self, records: list) -> list:
        return [r["datetime_measured"] for r in records]

    def _extract_source_parameter_names(self, records: list) -> list:
        return [r["og_parameter_name"] for r in records]

    def _extract_parameter_record(self, record):
        record[PARAMETER_NAME] = self.config.parameter
        record[PARAMETER_VALUE] = record["og_value"]
        record[PARAMETER_UNITS] = self.config.analyte_output_units
        record[DT_MEASURED] = record["datetime_measured"]
        record[SOURCE_PARAMETER_NAME] = record["og_parameter_name"]
        record[SOURCE_PARAMETER_UNITS] = record["og_parameter_units"]
        # approval status not implemented and reported yet
        record[APPROVAL_STATUS] = record["og_approval_status"]
        record[QUALIFIER] = record["og_qualifier"]

        return record   


class NMBGMRWaterLevelSource(BaseWaterLevelSource):

    def __init__(self):
        super().__init__(transformer=NMBGMRWaterLevelTransformer())

    def _clean_records(self, records: list[dict]) -> list[dict]:
        # remove records with no depth to water value
        return [
            r
            for r in records
            if r["og_value"] is not None and r["datetime_measured"] is not None
        ]

    def _extract_parameter_record(self, record, *args, **kw):
        record[PARAMETER_NAME] = DTW
        record[PARAMETER_VALUE] = record["og_value"]
        record[PARAMETER_UNITS] = self.config.waterlevel_output_units
        record[DT_MEASURED] = record["datetime_measured"]
        record[SOURCE_PARAMETER_NAME] = record["og_parameter_name"]
        record[SOURCE_PARAMETER_UNITS] = record["og_parameter_units"]
        # approval status not implemented and reported yet
        record[APPROVAL_STATUS] = record["og_approval_status"]
        record[QUALIFIER] = record["og_qualifier"]
        return record

    def _extract_terminal_record(self, records, position):
        record = get_terminal_record(records, "datetime_measured", position=position)
        return {
            "value": record["og_value"],
            "datetime": record["datetime_measured"],
            "source_parameter_units": record["og_parameter_units"],
            "source_parameter_name": record["og_parameter_name"],
        }

    def _extract_parameter_dates(self, records: list) -> list:
        return [r["datetime_measured"] for r in records]

    def _extract_source_parameter_results(self, records):
        return [r["og_value"] for r in records]

    def _extract_site_records(self, records, site_record):
        return [ri for ri in records if ri["id"] == site_record.id]

    def _extract_source_parameter_names(self, records):
        return [r["og_parameter_name"] for r in records]

    def _extract_source_parameter_units(self, records):
        return [r["og_parameter_units"] for r in records]

    def get_records(self, site_records: list[SiteRecord]) -> list[dict]:
        """
        Extracts water level records one-site-at-a-time.
        Uses OcotilloAPI's OGC EDR /manual_waterlevels collection.
        Data is returned as a CoverageJSON. Each range needs to be stitched together to form a complete time series.
        If a 413: request too large error is encountered, the request should be split into smaller batches via datetime blocks.

        Parameters
        ----------
        site_records : list[SiteRecord]
            List of site records for which to extract water level data.

        Returns
        -------
        list[dict]
            List of water level records for the specified sites.
        """
        all_records = []
        if not isinstance(site_records, list):
             site_records = [site_records]
        for site_record in site_records:
            # groundwater levels need to be extracted one site at a time
            # while slow it's not a big concern because this is run at night on a regaular
            # cadence via orchestration
            self.log(f"Fetching records for site: {site_record.id}")
            url = _make_url(f"manual_waterlevels/locations/{site_record.id}")

            """
            Developer's note:

            A failure for a single site stops the entire extraction process for
            NMBGMR data. This raises a PartialOrNoDataError exception in 
            backend/unifier.py::_site_wrapper. Not have a try/catch statement
            here maintains the old behavior. If this is to be changed with a 
            try/catch statement and a warning log then we'd need to ensure that
            the log will get captured appropriately by the orchestration system.
            """
            site_observation_records = self._execute_json_request(url, tag="", timeout=TIMEOUT, allow_empty=True)

            if site_observation_records is None:
                """
                Developer's note

                Querying /collections/manual_waterlevels/locations grabs wells
                if and only if they have manual waterlevels. This means that
                every single well (site_record) must have coverages. That being
                said, if there is no data for a location (which can't, or at
                least shouldn't, be the case), the
                /collections/manual_waterlevels/locations/{locId} endpoint
                should return a 204 status code.

                _execute_json_request returns None if the status code is 204
                """
                self.warn(f"No data for site {site_record.id} (204 No Content)")
                continue


            # extract lists and then stitch them together to form a complete time series
            datetimes = site_observation_records["coverages"][0]["domain"]["axes"]["t"]["values"]
            water_levels = site_observation_records["coverages"][0]["ranges"]["groundwater level below ground surface"]["values"]
            water_level_reasons = site_observation_records["coverages"][0]["ranges"]["groundwater level reason"]["values"]

            # TODO: after Ocotillo SBAC work is complete determine if og_approval_status is "approved" or a different value
            for dt, water_level, reason in zip(datetimes, water_levels, water_level_reasons):
                all_records.append({
                    "id": site_record.id,
                    "og_value": water_level,
                    "datetime_measured": _utc_to_mountain(dt),
                    "og_parameter_units": "ft",
                    "og_parameter_name": "groundwater level below ground surface",
                    "og_approval_status": "approved",
                    "og_qualifier": reason
                })

        return all_records


# ============= EOF =============================================
