"""
    Regional Geologic Map of San Andreas and Related Faults in Carrizo Plain,
    Temblor, Caliente and La Panza Ranges and Vicinity, California; A Digital
    Database
"""

import os

from util import call_cmd, download_file
from util.rocks import process_usgs_source
from util.rocks.structures import process_alacarte_structures

# Supposed to be California State Plane Zone 5 (https://spatialreference.org/ref/epsg/2229/),
# but this works instead
SRS = (
    "+proj=lcc +lat_1=35.46666666666667 +lat_2=34.03333333333333 +lat_0=33.5 +lon_0=-118 "
    "+x_0=609601.2192024384 +y_0=0 +datum=NAD27 +units=m +no_defs"
)
STRUCTURES_URL = "https://pubs.usgs.gov/of/1999/of99-014/of99-14_3b.e00.gz"


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://pubs.usgs.gov/of/1999/of99-014/of99-14_3a.e00.gz",
        extracted_file_path="of99-14_3a.e00",
        polygon_pattern="CARR-GEOL#",
        srs=SRS,
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        )
    )
    # Folds and measurements are a separate download. process_usgs_source leaves us in the work
    # dir.
    if not os.path.isfile("of99-14_3b.e00"):
        call_cmd(["gunzip", "-f", download_file(STRUCTURES_URL)])
    process_alacarte_structures(
        base_path=os.path.realpath(__file__),
        lines_path="of99-14_3a.e00",
        structures_path="of99-14_3b.e00",
        srs=SRS,
        # Matches all 122 triangles on thrust faults on sheet 1 of the published map. Layers
        # next to folds slope the right way for strike to follow the right-hand rule 94% of the
        # time.
        upper_plate_side="right"
    )
