import util
import os

from util.rocks import process_usgs_source
from util.rocks.structures import process_alacarte_structures


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="http://pubs.usgs.gov/of/1997/of97-456/pr-data.tar.gz",
        extracted_file_path="pr-data/pr-geol.e00",
        srs=util.NAD27_UTM10_PROJ4,
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        )
    )
    process_alacarte_structures(
        base_path=os.path.realpath(__file__),
        lines_path="pr-data/pr-geol.e00",
        structures_path="pr-data/pr-strc.e00",
        srs=util.NAD27_UTM10_PROJ4
    )
