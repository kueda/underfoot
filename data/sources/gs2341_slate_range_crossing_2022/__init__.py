"""
Geologic map of Slate Range Crossing area, California
"""

import os

from util.rocks import process_usgs_source
from util.rocks.panamint import process_panamint_structures
from util.proj import NAD83_UTM11_PROJ4


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://ndownloader.figstatic.com/files/31912148",
        extracted_file_path="GS2341_JEA-SRC-Geopoly.shp",
        srs=NAD83_UTM11_PROJ4,
        use_unzip=True,
        polygons_join_col="UNITLABEL",
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)), "units.csv"
        ),
        lithology_from_description=True,
    )
    process_panamint_structures("GS2341_JEA-SRC", NAD83_UTM11_PROJ4)
