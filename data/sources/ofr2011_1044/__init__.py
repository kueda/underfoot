"""
Preliminary Surficial Geologic Map of the Newberry Springs 30’ x 60’
Quadrangle, California
"""

import os
import re

from util.rocks import process_usgs_source
from util.rocks.structures import (
    fault_from_ltype,
    features_from_file,
    write_structures,
)
from util.proj import NAD83_UTM11_PROJ4


def fault_from_properties(props):
    """Attributes of a fault, from fields for where it is, whether it exists, and whether
    something covers it"""
    location = (
        "concealed" if props["EXPOSURE"] == "concealed"
        else props["LOC_UNCERT"].replace("well located", "certain")
    )
    # Names of fields get cut off in shapefiles
    queried = "" if props["EXIST_UNCE"] == "certain" else "queried"
    return fault_from_ltype(f"{props['LTYPE']}, {location}, {queried}")


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://pubs.usgs.gov/of/2011/1044/OFR2011-1044_database.zip",
        extracted_file_path="OFR2011-1044_database/OFR2011-1044.e00",
        skip_polygonize_arcs=True,
        srs=NAD83_UTM11_PROJ4,
        use_unzip=True,
        # This dataset specifies units using codes for surficial rocks AND
        # basement rocks. Here we're just using the stuff at the surface.
        join_col_modifier=lambda ptype: re.split(r'[/+-]', ptype)[0],
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        )
    )
    write_structures(
        "faults",
        features_from_file(
            "OFR2011-1044_database/OFR2011-1044-shapefiles/ARC.shp", fault_from_properties),
        NAD83_UTM11_PROJ4
    )
