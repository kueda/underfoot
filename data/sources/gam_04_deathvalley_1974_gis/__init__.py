"""
Geologic map of California : Death Valley sheet
"""

import os

from util.rocks import process_usgs_source
from util.rocks.structures import faults_from_gems_file, write_structures
from util.proj import NAD83_CA_ALBERS


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://www.conservation.ca.gov/cgs/Documents/Publications/Geologic-Atlas-Maps/"
            "GAM_04-DeathValley-1974-GIS.zip",
        extracted_file_path="GAM_04-DeathValley-1974-GIS/GAM_04_DeathValley-open/"
                            "GM_MapUnitPolys.shp",
        srs=NAD83_CA_ALBERS,
        use_unzip=True,
        polygons_join_col="MapUnit",
        mappable_metadata_csv_path="GAM_04-DeathValley-1974-GIS/GAM_04_DeathValley-open/"
                                   "DescriptionOfMapUnits.csv",
        mappable_metadata_mapping={
            "code": "MapUnit",
            "title": "FullName",
            "span": "Age",
            "description": "Descr"
        },
        metadata_overrides_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)), "overrides.csv"
        )
    )
    write_structures(
        "faults",
        faults_from_gems_file(
            "GAM_04-DeathValley-1974-GIS/GAM_04_DeathValley-open/GM_ContactsAndFaults.shp",
            # Matches the triangles on 111 of the 120 thrust faults I could compare with
            # the published map
            upper_plate_side="right"
        ),
        NAD83_CA_ALBERS
    )
