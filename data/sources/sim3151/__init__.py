"""
Geologic Map of the southern Funeral Mountains including nearby Groundwater
Discharge Sites in Death Valley National Park, California and Nevada
"""

import os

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
        url="https://pubs.usgs.gov/sim/3151/downloads/SIM3151.zip",
        extracted_file_path="shapefiles/sfuneralmtns_poly.shp",
        srs=NAD27_UTM11_PROJ4,
        use_unzip=True,
        polygons_join_col="UNIT",
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        ),
        # lithology_from_description=True
    )
    write_structures(
        "faults",
        faults_from_file(
            "shapefiles/sfuneralmtns_lines.shp",
            label="DESCRIPTIO",
            # Matches 99 of the 101 triangles on thrust faults on the published map
            upper_plate_side="left"
        ),
        NAD27_UTM11_PROJ4
    )
    write_structures(
        "folds",
        folds_from_file("shapefiles/sfuneralmtns_folds.shp", label="DESCRIPTIO"),
        NAD27_UTM11_PROJ4
    )
    # AZIMUTH is strike and follows the right-hand rule. That makes layers next to folds slope
    # the right way 87% of the time.
    write_structures(
        "dips",
        dips_from_file(
            "shapefiles/sfuneralmtns_pnts.shp", label="DESCRIPTIO", strike="AZIMUTH"),
        NAD27_UTM11_PROJ4
    )
