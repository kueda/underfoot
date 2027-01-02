"""
Geologic Map of the Southern White Ledge Peak and Matilija Quadrangles, Santa
Barbara and Ventura Counties, California
"""

import os
import re

from util.rocks import process_usgs_source
from util.rocks.structures import (
    dips_from_file,
    faults_from_file,
    folds_from_file,
    write_structures,
)
from util.proj import NAD27_UTM11_PROJ4


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://pubs.usgs.gov/sim/3321/downloads/sim3321_GIS.zip",
        extracted_file_path="Shapefiles/Shapefiles/wlmageo.shp",
        srs=NAD27_UTM11_PROJ4,
        use_unzip=True,
        # layer_name="amb_geo_polygon",
        # This dataset specifies units using codes for surficial rocks AND
        # basement rocks. Here we're just using the stuff at the surface.
        # join_col_modifier=lambda ptype: re.split(r'[/+-]', ptype)[0],
        polygons_join_col="LABEL"
        # metadata_csv_path=os.path.join(
        #     os.path.dirname(os.path.realpath(__file__)),
        #     "units.csv"
        # )
    )
    write_structures(
        "faults",
        faults_from_file(
            "Shapefiles/Shapefiles/wlmageol.shp",
            label="NAME",
            # Matches 363 of the 368 symbols I could compare with the published map
            upper_plate_side="left"
        ),
        NAD27_UTM11_PROJ4
    )
    write_structures(
        "folds",
        folds_from_file("Shapefiles/Shapefiles/wlmafold.shp", label="NAME"),
        NAD27_UTM11_PROJ4
    )
    # Strike follows the right-hand rule. That makes layers next to folds slope the right way 80%
    # of the time, and it matches the symbols I looked at on the published map.
    write_structures(
        "dips",
        dips_from_file(
            "Shapefiles/Shapefiles/wlmapnt.shp",
            pttypes={"Questionable bedding - Showing strike and dip": "approx bedding"}
        ),
        NAD27_UTM11_PROJ4
    )
