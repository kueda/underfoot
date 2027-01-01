"""
Bedrock Geologic Map of the Old Lyme Quadrangle, New London and Middlesex
Counties, Connecticut

units.csv comes from contx_li.csv in the source archive, which has
lithologies, formations, and ages but no names for the Permian units, and the
Description of Map Units on sheet 1: titles from the unit headings and
descriptions from their first sentences.
"""

import os

from util.proj import NAD27_OLD_LYME_POLYCONIC
from util.rocks import process_usgs_source
from util.rocks.structures import (
    dip_from_pttype,
    fault_from_ltype,
    features_from_file,
    write_structures,
)


def dip_from_properties(props):
    """Attributes of a measurement of foliation or joints. The rest are of things like
    cleavage, dikes, and folds"""
    subtype = (props["SUB_TYPE"] or "").replace("gneissosity", "foliation")
    return dip_from_pttype(subtype, props["STRIKE"], props["DIP"])


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://pubs.usgs.gov/sim/3052/Downloads/SIM3052A.ZIP",
        use_unzip=True,
        extracted_file_path="contx.shp",
        srs=NAD27_OLD_LYME_POLYCONIC,
        polygons_join_col="CODE",
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        )
    )
    write_structures(
        "faults",
        features_from_file(
            "faults.shp",
            # These are just "thrust" and "strikeslip"
            lambda props: fault_from_ltype(
                f"{props['TYPE']} fault".replace("strikeslip", "strike-slip"))
        ),
        NAD27_OLD_LYME_POLYCONIC
    )
    # Strike follows the right-hand rule. The DIPDIR field is always 90 degrees clockwise from
    # it.
    write_structures(
        "dips", features_from_file("strux.shp", dip_from_properties), NAD27_OLD_LYME_POLYCONIC)
