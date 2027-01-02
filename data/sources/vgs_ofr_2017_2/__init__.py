"""
Bedrock Geologic Map of the Mount Mansfield 7.5 Minute Quadrangle, Vermont

units.csv is transcribed from the Description of Map Units on the plate in
the archive. Its Lithology column has the unit codes with the Cambrian
symbol as C, where LITH has it as _
"""

import os

from util.proj import NAD83_VT_STATE_PLANE
from util.rocks import process_usgs_source
from util.rocks.structures import (
    dips_from_file,
    fault_from_ltype,
    features_from_file,
    fold_from_ltype,
    write_structures,
)


def fault_from_properties(props):
    """The published map draws all of these with triangles, on the right, but doesn't say which
    kind of fault they are. USGS SIM 3184 has the older ones as thrusts. The cross section on
    this map shows the younger one, the Honey Hollow fault, as steep, and the side with the
    triangles moving up"""
    is_younger = props["Descriptio"] == "Post Sn fault"
    return fault_from_ltype(
        "reverse fault" if is_younger else "thrust fault", upper_plate_side="right")


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://anrmaps.vermont.gov/websites/geology/MountMansfield_Quad_Bedrock.zip",
        use_unzip=True,
        extracted_file_path="MountMansfield_Quad_Bedrock/BedrockGeologyContacts.shp",
        srs=NAD83_VT_STATE_PLANE,
        polygons_join_col="Lithology",
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        ),
        lithology_from_description=True
    )
    write_structures(
        "faults",
        features_from_file("MountMansfield_Quad_Bedrock/Faults.shp", fault_from_properties),
        NAD83_VT_STATE_PLANE
    )
    # These are the fold axes of the Green Mountain anticlinorium, which don't have labels
    write_structures(
        "folds",
        features_from_file(
            "MountMansfield_Quad_Bedrock/GreenMountainAnticlinoriumFoldAxes.shp",
            lambda _: fold_from_ltype("anticline")
        ),
        NAD83_VT_STATE_PLANE
    )
    # Strike follows the right-hand rule, according to the symbols on the published map
    write_structures(
        "dips",
        dips_from_file(
            "MountMansfield_Quad_Bedrock/Planar_Features.shp",
            label="Type",
            strike="Strike",
            dip="Dip",
            pttypes={
                "Sn+1 (spaced cleavage)": "foliation",
                "fault-zone schistosity": "foliation"
            }
        ),
        NAD83_VT_STATE_PLANE
    )
