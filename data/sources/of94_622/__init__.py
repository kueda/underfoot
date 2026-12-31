"""
    Preliminary geologic map emphasizing bedrock formations in Contra Costa
    County, California: A digital database
"""
import os

from util.proj import NAD27_UTM10_PROJ4
from util.rocks import process_usgs_source
from util.rocks.structures import process_alacarte_structures


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="http://pubs.usgs.gov/of/1994/of94-622/cc_g1.tar.Z",
        extracted_file_path="ccgeo/cc_utm",
        skip_polygonize_arcs=True,
        polygon_pattern="CC_UTM#",
        srs=NAD27_UTM10_PROJ4,
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        )
    )
    process_alacarte_structures(
        base_path=os.path.realpath(__file__),
        lines_path="ccgeo/cc_utm",
        structures_path="ccgeo/cc_sr",
        srs=NAD27_UTM10_PROJ4,
        # Matches all 210 triangles on thrust faults on the published map
        upper_plate_side="right"
    )
