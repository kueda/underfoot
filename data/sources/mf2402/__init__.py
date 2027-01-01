"""
    Geologic Map and Map Database of Western Sonoma, Northernmost Marin, and
    Southernmost Mendocino Counties, California
"""

import os

from util.proj import NAD27_UTM10_PROJ4
from util.rocks import process_usgs_source
from util.rocks.structures import process_alacarte_structures


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="http://pubs.usgs.gov/mf/2002/2402/mf2402c.tgz",
        extracted_file_path="wsogeo/wso-geol.e00",
        srs=NAD27_UTM10_PROJ4,
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        ),
        polygon_pattern="SO-GEOL7_U"
    )
    process_alacarte_structures(
        base_path=os.path.realpath(__file__),
        lines_path="wsogeo/wso-geol.e00",
        structures_path="wsogeo/wso-strc.e00",
        srs=NAD27_UTM10_PROJ4
        # No upper_plate_side because the published map doesn't have triangles on faults
    )
