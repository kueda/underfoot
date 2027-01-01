import util
import os

from util.rocks import process_usgs_source
from util.rocks.structures import process_alacarte_structures


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="http://pubs.usgs.gov/of/1997/of97-489/sc-geol.e00.gz",
        extracted_file_path="sc-geol.e00",
        srs=util.NAD27_UTM10_PROJ4,
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        )
    )
    # The structures are a separate download from the units
    structures_url = "https://pubs.usgs.gov/of/1997/of97-489/sc-strc.e00.gz"
    if not os.path.isfile("sc-strc.e00"):
        util.download_file(structures_url)
        util.call_cmd(["gunzip", os.path.basename(structures_url)])
    process_alacarte_structures(
        base_path=os.path.realpath(__file__),
        lines_path="sc-geol.e00",
        structures_path="sc-strc.e00",
        srs=util.NAD27_UTM10_PROJ4
    )
