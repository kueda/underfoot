"""
Bedrock geologic map of the town of Williston, Vermont

units.csv is transcribed from the Description of Map Units on the scanned
plate in the archive
"""

import os

from util.proj import NAD83_VT_STATE_PLANE
from util.rocks import process_usgs_source
from util.rocks.structures import dips_from_file, faults_from_file, write_structures


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://anrmaps.vermont.gov/websites/geology/Williston_Town_Rock.zip",
        use_unzip=True,
        extracted_file_path="Williston_Town_Rock/contacts.shp",
        srs=NAD83_VT_STATE_PLANE,
        polygons_join_col="LithCode",
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        ),
        lithology_from_description=True
    )
    write_structures(
        "faults",
        faults_from_file(
            "Williston_Town_Rock/fault.shp",
            ltype="thrust fault",
            # Matches the triangles on the published map
            upper_plate_side="left"
        ),
        NAD83_VT_STATE_PLANE
    )

    write_structures(
        "dips",
        [
            feature
            for name, pttype in (
                ("bedding", "bedding"),
                ("foliation_n1", "foliation"),
                ("foliation_n2", "foliation"),
                ("foliation_n3", "foliation"),
                ("foliation_n4", "foliation")
            )
            for feature in dips_from_file(
                f"Williston_Town_Rock/{name}.shp",
                pttype=pttype,
                # Some of these are negative, but they all follow the right-hand rule, according
                # to the symbols on the published map
                strike=lambda props: props["strike"] % 360,
                dip="dip"
            )
        ],
        NAD83_VT_STATE_PLANE
    )
