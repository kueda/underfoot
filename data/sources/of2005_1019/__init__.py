"""Source for geologic units in and around Los Angeles, California"""

import os

from util.proj import NAD27_UTM11_PROJ4
from util.rocks import process_usgs_source
from util.rocks.structures import process_alacarte_structures


def run():
    """Process of2005_1019 (Los Angeles)"""
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://pubs.usgs.gov/of/2005/1019/los_angeles.tar.gz",
        extracted_file_path="los_angeles/la1_geo.e00",
        polygons_join_col="LABL",
        skip_polygonize_arcs=True,
        srs=NAD27_UTM11_PROJ4,
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        )
    )
    process_alacarte_structures(
        base_path=os.path.realpath(__file__),
        lines_path="los_angeles/la1_geo.e00",
        structures_path="los_angeles/la1_str.e00",
        srs=NAD27_UTM11_PROJ4,
        # Matches 444 of the 469 triangles on thrust faults on the published map. It only has 4
        # on reverse faults, and they aren't all on the same side. Layers next to folds slope
        # the right way for strike to follow the right-hand rule 90% of the time.
        upper_plate_side="right",
        upper_plate_types=("thrust",),
        pttypes={"air photo attitude": "approx bedding"}
    )
