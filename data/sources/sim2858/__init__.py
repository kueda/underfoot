import util
import os

from util.rocks import process_usgs_source
from util.rocks.structures import process_alacarte_structures


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="http://pubs.usgs.gov/sim/2004/2858/SIM2858.tar.gz",
        extracted_file_path="mws/mws-geo.e00",
        srs=util.NAD27_UTM10_PROJ4,
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        )
    )
    process_alacarte_structures(
        base_path=os.path.realpath(__file__),
        lines_path="mws/mws-geo.e00",
        structures_path="mws/mws-str.e00",
        srs=util.NAD27_UTM10_PROJ4,
        # Matches 60 of the 62 triangles on thrust faults on the published map
        upper_plate_side="right",
        # These labels were just used for their symbols. This is what the published map says
        # the symbols mean.
        pttypes={
            "air photo attitude": "approx bedding",
            "inclined cleavage": "bedding",
            "vert foliation and bedding": "vert foliation",
        },
        # The published map has no number on measurements with this dip
        unknown_dip=9
    )
