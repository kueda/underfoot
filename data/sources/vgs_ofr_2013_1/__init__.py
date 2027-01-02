"""
Bedrock Geologic Map of the Bristol, VT Quadrangle

units.csv is transcribed from the Description of Map Units on the plate in
the archive
"""

import os

from util.proj import NAD83_VT_STATE_PLANE
from util.rocks import process_usgs_source
from util.rocks.structures import dips_from_file, faults_from_file, write_structures


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://anrmaps.vermont.gov/websites/geology/Bristol_Quad_Bedrock.zip",
        use_unzip=True,
        extracted_file_path="Bristol_Quad_Bedrock/contacts.shp",
        srs=NAD83_VT_STATE_PLANE,
        polygons_join_col="Lithcode",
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
                "Bristol_Quad_Bedrock/Faults_Thrust.shp",
                ltype="thrust fault",
                # Matches the triangles on the published map
                upper_plate_side="left"
            ),
            *faults_from_file("Bristol_Quad_Bedrock/Faults_Normal.shp", ltype="normal fault")
        ],
        NAD83_VT_STATE_PLANE
    )
    # Strike follows the right-hand rule, according to the symbols on the published map
    write_structures(
        "dips",
        [
            feature
            for name, pttype in (
                ("bedding_this_study", "bedding"),
                ("bedding_Smith_unpub", "bedding"),
                ("S1_this_study", "foliation"),
                ("S1_Tauvers_Dipietro", "foliation"),
                ("S2_this_study", "foliation"),
                ("S2_Smith_unpub", "foliation"),
                ("S2_Tauvers_Dipietro", "foliation")
            )
            for feature in dips_from_file(
                f"Bristol_Quad_Bedrock/{name}.shp", pttype=pttype, strike="strike", dip="dip")
        ],
        NAD83_VT_STATE_PLANE
    )
