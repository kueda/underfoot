"""
Bedrock Geologic Map of the Southern Worcester Mountains Watershed, Middlesex
and Stowe 7.5 Minute Quadrangles, Vermont

units.csv is transcribed from the Description of Map Units on the scanned
plate in the archive, with titles and spans from its formation headings
"""

import os

from util.proj import NAD83_VT_STATE_PLANE
from util.rocks import process_usgs_source
from util.rocks.structures import dips_from_file, faults_from_file, write_structures


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://anrmaps.vermont.gov/websites/geology/WorcesterSouth_Rock.zip",
        use_unzip=True,
        # Despite the name, these are the unit polygons
        extracted_file_path="WorcesterSouth_Rock/Contacts.shp",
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
            "WorcesterSouth_Rock/Fault_ductile.shp",
            ltype="thrust fault",
            # Matches the triangles on the published map
            upper_plate_side="left"
        ),
        NAD83_VT_STATE_PLANE
    )

    # Strike follows the right-hand rule, according to the symbols on the published map. That
    # includes the ones in the files for west dips that dip south
    write_structures(
        "dips",
        [
            feature
            for name in (
                "n1EastDip",
                "n1WestDip",
                "n2EastDip",
                "n2Vertical",
                "n2WestDip",
                "n3EastDip",
                "n3WestDip",
                "n4NorthDip",
                "n4SouthDip"
            )
            for feature in dips_from_file(
                f"WorcesterSouth_Rock/foliation_{name}.shp",
                pttype="foliation",
                strike="strike",
                dip="dip"
            )
        ],
        NAD83_VT_STATE_PLANE
    )
