"""
Surficial Geologic Map of the Amboy 30’ x 60’ Quadrangle, San Bernardino
County, California
"""

import os
import re

from util.rocks import convert_geodatabase_to_shapefiles, process_usgs_source
from util.rocks.structures import (
    fault_from_ltype,
    features_from_file,
    write_structures,
)
from util.proj import NAD83_UTM11_PROJ4


def fault_from_properties(props):
    """Attributes of a fault. Certainty is whether it exists, not where it is"""
    # Names of fields get cut off in shapefiles
    queried = "" if props["Certainty"] == "certain" else "queried"
    return fault_from_ltype(f"{props['LTYPE']}, {props['Loc_accura']}, {queried}")


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://pubs.usgs.gov/sim/3109/sim3109_data.zip",
        extracted_file_path="sim3109_data/SIM3109_gdb.mdb",
        srs=NAD83_UTM11_PROJ4,
        use_unzip=True,
        layer_name="amb_geo_polygon",
        # This dataset specifies units using codes for surficial rocks AND
        # basement rocks. Here we're just using the stuff at the surface.
        join_col_modifier=lambda ptype: re.split(r'[/+-]', ptype)[0],
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        )
    )
    # Fiona can't open this kind of geodatabase
    lines_path, = convert_geodatabase_to_shapefiles("sim3109_data/SIM3109_gdb.mdb", "amb_geo_arc")
    write_structures(
        "faults", features_from_file(lines_path, fault_from_properties), NAD83_UTM11_PROJ4)
