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
from backend.transformer import (
    WaterLevelTransformer,
    SiteTransformer,
    AnalyteTransformer,
)


class NMBGMRSiteTransformer(SiteTransformer):
    def _transform(self, record):
        props = record["properties"]
        rec = {
            "source": "NMBGMR",
            "id": record["id"],
            "name": props["name"],
            "latitude": record["geometry"]["coordinates"][1],
            "longitude": record["geometry"]["coordinates"][0],
            "elevation": props["ground_surface_elevation"],
            "elevation_units": "m",
            "horizontal_datum": "WGS84",
            "vertical_datum": props["vertical_datum"],
            "usgs_site_id": self.get_usgs_site_id(props.get("alternate_ids", [])),
            "alternate_site_id": self.get_alternate_site_id(props.get("alternate_ids", [])),
            "formation": self.get_formation(props.get("formation", {})),
            "well_depth": props.get("well_depth", ""),
            "well_depth_units": props.get("well_depth_units", ""),
        }
        return rec


    def get_usgs_site_id(self, alternate_ids: list[dict]) -> str | None:
        """
        Extracts the USGS site ID from the alternate IDs if available.
        Chooses the first USGS site ID alphabetically if multiple are available.
        If multiple USGS site IDs are available a warning is logged.

        Parameters
        ----------
        alternate_ids : list[dict]
            List of alternate ID records, each containing an "organization" and "id" key.

        Returns
        -------
        str | None
            The USGS site ID if available, otherwise None.
        """
        usgs_ids = [alt_id["id"] for alt_id in alternate_ids if alt_id["relation"] == "same_as" and alt_id["organization"].lower() == "usgs"]
        sorted_usgs_ids = sorted(usgs_ids)
        if len(sorted_usgs_ids) > 1:
            self.warn(f"Multiple USGS site IDs found: {sorted_usgs_ids}. Using {sorted_usgs_ids[0]}")
        return sorted_usgs_ids[0] if sorted_usgs_ids else None


    def get_alternate_site_id(self, alternate_ids: list[dict]) -> str | None:
        """
        Extracts an alternate site ID from the alternate IDs if available.
        Chooses the first alternate site ID alphabetically if multiple are available.
        If multiple alternate site IDs are available a warning is logged.

        Parameters
        ----------
        alternate_ids : list[dict]
            List of alternate ID records, each containing an "organization" and "id" key.

        Returns
        -------
        str | None
            The alternate site ID if available, otherwise None.
        """
        alt_ids = [alt_id["id"] for alt_id in alternate_ids if alt_id["relation"] == "same_as" and alt_id["organization"].lower() != "usgs"]
        sorted_alt_ids = sorted(alt_ids)
        if len(sorted_alt_ids) > 1:
            self.warn(f"Multiple alternate site IDs found: {sorted_alt_ids}. Using {sorted_alt_ids[0]}")
        return sorted_alt_ids[0] if sorted_alt_ids else None


    def get_formation(self, formation: dict) -> str | None:
        """
        Extracts the formation name from the formation record if available.

        Parameters
        ----------
        formation : dict
            The formation record containing a "name" key.

        Returns
        -------
        str | None
            The formation name if available, otherwise None.
        """
        if formation is None or len(formation.keys()) == 0:
            return None
        else:
            return formation.get("description")
        

class NMBGMRAnalyteTransformer(AnalyteTransformer):
    source_tag = "NMBGMR"


class NMBGMRWaterLevelTransformer(WaterLevelTransformer):
    source_tag = "NMBGMR"
    # def _transform_hook(self, record, config, site_record):
    #     rec = {
    #         "source": "NMBGMR",
    #         "id": site_record.id,
    #         "location": site_record.name,
    #         "usgs_site_id": site_record.usgs_site_id,
    #         "alternate_site_id": site_record.alternate_site_id,
    #         "latitude": site_record.latitude,
    #         "longitude": site_record.longitude,
    #         "well_depth": site_record.well_depth,
    #         "well_depth_units": site_record.well_depth_units,
    #         "elevation": site_record.elevation,
    #         "elevation_units": site_record.elevation_units,
    #     }
    #
    #     if config.output_summary_waterlevel_stats:
    #         rec.update(record)
    #     else:
    #         rec["date_measured"] = record["DateMeasured"]
    #         rec["time_measured"] = record["TimeMeasured"]
    #         rec["depth_to_water_ft_below_ground_surface"] = record["DepthToWaterBGS"]
    #
    #     return rec


# ============= EOF =============================================
