import util
import os

from util.rocks import process_usgs_source
from util.rocks.structures import dips_from_file, faults_from_file, write_structures

SHAPEFILES_PATH = "SIM3318_Geodatabase_Shapefiles/SIM3318_shapefiles"


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://pubs.usgs.gov/sim/3318/downloads/SIM3318_Geodatabase_Shapefiles.zip",
        extracted_file_path=f"{SHAPEFILES_PATH}/Polygons.shp",
        use_unzip=True,
        srs=util.WGS84_UTM11_PROJ4,
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        )
    )
    write_structures(
        "faults", faults_from_file(f"{SHAPEFILES_PATH}/Arcs.shp", label="ltype"),
        util.WGS84_UTM11_PROJ4)
    # Strike follows the right-hand rule. That matches the side the tick is on for 368 of 369
    # symbols on the published map.
    write_structures(
        "dips",
        dips_from_file(
            f"{SHAPEFILES_PATH}/Structures.shp",
            label="Type",
            strike="Strike",
            dip="Dip",
            # Layers in lava from the way it flowed
            pttypes={"flow banding": "foliation", "vertical flow banding": "foliation"}
        ),
        util.WGS84_UTM11_PROJ4
    )
