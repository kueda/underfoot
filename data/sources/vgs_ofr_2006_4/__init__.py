"""
Bedrock Geologic Map of Woodstock, Vermont

The report in the archive has no description of map units, so units.csv
draws on its discussion of stratigraphy, quoting it where possible
"""

import os

from util.proj import NAD83_VT_STATE_PLANE
from util.rocks import process_usgs_source
from util.rocks.structures import dips_from_file, write_structures


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://anrmaps.vermont.gov/websites/geology/Woodstock_Town_Rock.zip",
        use_unzip=True,
        extracted_file_path="Woodstock_Town_Rock/contacts.shp",
        srs=NAD83_VT_STATE_PLANE,
        polygons_join_col="Lithology",
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        ),
        lithology_from_description=True
    )
    # Strike follows the right-hand rule, according to the report. There's no map to compare
    # with, but these layers match the nearest measurements in all_ductile.shp, which are the
    # ones from the field, if they all follow it. That's even true of the last two, which have
    # names that don't match the way they dip
    dips = [
        feature
        for name, pttype, strike, dip in (
            ("bedding_east", "bedding", "strike", "dip"),
            ("bedding_west", "bedding", "strike", "dip"),
            ("bedding_graded", "bedding", "STRIKE", "DIP"),
            ("bedding_overturn", "overturned bedding", "STRIKE", "DIP"),
            ("foliation_n2_east", "foliation", "strike", "dip"),
            ("foliation_n2_west", "foliation", "Strike", "Dip"),
            ("foliation_n3_east", "foliation", "strike", "dip"),
            ("foliation_n3_west", "foliation", "strike", "dip")
        )
        for feature in dips_from_file(
            f"Woodstock_Town_Rock/{name}.shp", pttype=pttype, strike=strike, dip=dip)
    ]
    # The dominant foliation is only in the field measurements
    dips += dips_from_file(
        "Woodstock_Town_Rock/all_ductile.shp",
        pttype="foliation",
        strike="STRIKE___1",
        dip="DIP_1"
    )
    write_structures("dips", dips, NAD83_VT_STATE_PLANE)
