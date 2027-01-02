"""
Bedrock Geologic Map of the Hinesburg Quadrangle, Vermont

units.csv is transcribed from the lithologic units on the scanned plate in
the archive, which labels the data's Oba as Ob. The plate gives no ages, so
spans come from the age symbols that begin the unit codes
"""

import os

from util.proj import NAD83_VT_STATE_PLANE
from util.rocks import process_usgs_source
from util.rocks.structures import dips_from_file, faults_from_file, write_structures


def strike_from_angle(props):
    """Strike that follows the right-hand rule. ANGLE is how far to rotate a symbol for layers
    that strike west and dip north, counterclockwise, according to the symbols on the published
    map"""
    return (-90 - props["ANGLE"]) % 360


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://anrmaps.vermont.gov/websites/geology/Hinesburg_Quad_Rock.zip",
        use_unzip=True,
        extracted_file_path="Hinesburg_Quad_Rock/contacts.shp",
        srs=NAD83_VT_STATE_PLANE,
        polygons_join_col="LITHOLOGY",
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        ),
        lithology_from_description=True
    )
    write_structures(
        "faults",
        [
            *faults_from_file(
                "Hinesburg_Quad_Rock/fault_thrust.shp",
                ltype="thrust fault",
                # Matches the triangles on the published map
                upper_plate_side="left"
            ),
            *faults_from_file("Hinesburg_Quad_Rock/fault_brittle.shp", ltype="fault")
        ],
        NAD83_VT_STATE_PLANE
    )
    write_structures(
        "dips",
        [
            feature
            for name, pttype in (
                ("bedding", "bedding"),
                ("foliation_n1", "foliation"),
                ("foliation_n2", "foliation")
            )
            for feature in dips_from_file(
                f"Hinesburg_Quad_Rock/{name}.shp", pttype=pttype, strike=strike_from_angle)
        ],
        NAD83_VT_STATE_PLANE
    )
