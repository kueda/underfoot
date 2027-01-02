"""
Bedrock geologic map of parts of the Eden, Albany, Lowell, and Irasburg quadrangles,
Vermont

units.csv is transcribed from the Description of Map Units on the scanned
plate in the archive. Many of the data's codes differ from the plate's,
and the units were matched by description and by where they're mapped,
e.g. the data's Omu is the plate's COmbh1, the Umbrella Hill Conglomerate
"""

import os

from util.proj import NAD83_VT_STATE_PLANE
from util.rocks import process_usgs_source
from util.rocks.structures import (
    dips_from_file,
    fault_from_ltype,
    features_from_file,
    write_structures,
)


def upper_plate_side(coordinates):
    """Which side of a thrust the triangles are on on the published map. They're on the left of
    the lines that head south and the right of the ones that head north, so always toward the
    east, except for one that heads northeast"""
    (start_x, start_y), (end_x, end_y) = coordinates[0][:2], coordinates[-1][:2]
    heads_north = end_y - start_y > abs(end_x - start_x)
    return "right" if heads_north else "left"


def thrusts():
    """GeoJSON features for the faults, which are all thrusts"""
    features = features_from_file(
        "Lowell_Mtns_Rock/fault_ductile.shp", lambda _: fault_from_ltype("thrust fault"))
    for feature in features:
        feature["properties"] = {
            **feature["properties"],
            "dip_side": upper_plate_side(feature["geometry"]["coordinates"]),
        }
    return features


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://anrmaps.vermont.gov/websites/geology/Lowell_Mtns_Rock.zip",
        use_unzip=True,
        extracted_file_path="Lowell_Mtns_Rock/contacts.shp",
        srs=NAD83_VT_STATE_PLANE,
        polygons_join_col="lithcode",
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        ),
        lithology_from_description=True
    )
    write_structures("faults", thrusts(), NAD83_VT_STATE_PLANE)
    # Strike follows the right-hand rule, according to the symbols on the published map
    write_structures(
        "dips",
        [
            feature
            for name in ("foliation_n1", "foliation_n2")
            for feature in dips_from_file(
                f"Lowell_Mtns_Rock/{name}.shp", pttype="foliation", strike="strike", dip="dip")
        ],
        NAD83_VT_STATE_PLANE
    )
