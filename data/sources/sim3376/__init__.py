"""
Geologic map of the Providence Mountains in parts of the Fountain Peak and
adjacent 7.5' quadrangles, San Bernardino County, California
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
from util.proj import NAD83_UTM11_PROJ4

SHAPEFILES_PATH = "sim3376_database/sim3376_shapefiles"


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://pubs.usgs.gov/sim/3376/sim3376_database.zip",
        extracted_file_path=f"{SHAPEFILES_PATH}/provglg_poly.shp",
        srs=NAD83_UTM11_PROJ4,
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        ),
        use_unzip=True,
    )
    write_structures(
        "faults",
        # The published map has no triangles, so there's no telling which side they'd go on
        faults_from_file(f"{SHAPEFILES_PATH}/provglg_arc.shp")
        + faults_from_file(f"{SHAPEFILES_PATH}/provglg_conc_flt.shp"),
        NAD83_UTM11_PROJ4
    )
    write_structures(
        "folds", folds_from_file(f"{SHAPEFILES_PATH}/provfld.shp"), NAD83_UTM11_PROJ4)
    # Strike follows the right-hand rule. There are only 17 measurements close enough to folds
    # to check, but 16 of them slope the right way.
    write_structures(
        "dips", dips_from_file(f"{SHAPEFILES_PATH}/provatd.shp"), NAD83_UTM11_PROJ4)
