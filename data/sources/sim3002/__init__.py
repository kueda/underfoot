"""
Geologic Map of the Eastern Three-Quarters of the Cuyama 30’ x 60’ Quadrangle, California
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
        url="https://pubs.usgs.gov/sim/3002/downloads/cuya_shapefiles.zip",
        extracted_file_path="cuya_shapefiles/geo1.shp",
        srs=NAD27_UTM11_PROJ4,
        use_unzip=True,
        polygons_join_col="RU_LABL",
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        )
    )
    write_structures(
        "faults",
        faults_from_file(
            "cuya_shapefiles/geo1_arc.shp",
            label="DESCR",
            # Matches 305 of the 314 triangles on thrust faults on the published map, which
            # doesn't have any on reverse faults
            upper_plate_side="right",
            upper_plate_types=("thrust",)
        ),
        NAD27_UTM11_PROJ4
    )
    write_structures(
        "folds", folds_from_file("cuya_shapefiles/folds.shp", label="DESCR"), NAD27_UTM11_PROJ4)
    # Strike follows the right-hand rule. The DIPDIR field is 90 degrees clockwise from it for
    # more than 99% of these.
    write_structures("dips", dips_from_file("cuya_shapefiles/cuyastr.shp"), NAD27_UTM11_PROJ4)
