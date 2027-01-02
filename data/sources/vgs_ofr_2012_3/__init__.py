"""
Bedrock Geologic Map of the Essex Junction Quadrangle, Vermont

units.csv is transcribed from the Description of Map Units on the plate in
the archive. A few of the data's codes differ from the plate's: the data's
CZfpqs, CZpbc, CZpc, and CZpq are the plate's CZfpq, CZpcg, CZpq, and CZpqm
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


def measurement(feature):
    """Where a measurement is and what it is, regardless of what was measured"""
    return (
        tuple(round(coordinate) for coordinate in feature["geometry"]["coordinates"][:2]),
        feature["properties"]["strike"],
        feature["properties"]["dip"]
    )


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://anrmaps.vermont.gov/websites/geology/EssexJunction_Quad_Rock.zip",
        use_unzip=True,
        extracted_file_path="EssexJunction_Quad_Rock/Contacts.shp",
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
        features_from_file(
            "EssexJunction_Quad_Rock/Fault_thrust.shp",
            lambda props: fault_from_ltype(
                f"thrust fault, {props['Certainty'] or ''}",
                # Matches the triangles on the published map
                upper_plate_side="left"
            )
        ),
        NAD83_VT_STATE_PLANE
    )
    dips = []
    for name, pttype in (
        ("bedding", "bedding"),
        ("Planar1", "foliation"),
        ("Planar2", "foliation"),
        ("Planar3", "foliation"),
        ("Planar4", "foliation")
    ):
        # Planar1 has many of the same measurements as bedding
        measured = {measurement(feature) for feature in dips}
        dips += [
            feature
            for feature in dips_from_file(
                f"EssexJunction_Quad_Rock/{name}.shp",
                pttype=pttype,
                # Some of these are negative, but they all follow the right-hand rule, according
                # to the symbols on the published map
                strike=lambda props: props["strike"] % 360,
                dip="dip"
            )
            if measurement(feature) not in measured
        ]
    write_structures("dips", dips, NAD83_VT_STATE_PLANE)
