"""
Bedrock Geologic Map of Vermont

units.csv comes from shape/VTcontax_attrib.txt in the source archive: titles
from FORMATION and MEMBER, descriptions from ROCKTYPES (often simplified from
the pamphlet), spans from AGE, and lithologies from ROCKTYPE1. Owbl is listed
twice there, once for the Vermont Valley sequence and once for the Taconic
Allochthon, but the polygons can't tell them apart, so its descriptions are
combined.
"""

import os

from util.proj import NAD83_VT_STATE_PLANE
from util.rocks import process_usgs_source
from util.rocks.structures import (
    fault_from_ltype,
    features_from_file,
    write_structures,
)


def run():
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url="https://pubs.usgs.gov/sim/3184/Downloads/SIM3184_nobase.zip",
        use_unzip=True,
        extracted_file_path="shape/VTcontax_poly.shp",
        srs=NAD83_VT_STATE_PLANE,
        polygons_join_col="LITH",
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        ),
        lithology_from_description=True
    )
    write_structures(
        "faults",
        features_from_file(
            "shape/VTcontax_arc.shp",
            lambda props: fault_from_ltype(
                props["TYPE1"].replace("?", "queried"),
                # Matches 3,001 of the 3,067 triangles I could compare with the published map
                upper_plate_side="left"
            )
        ),
        NAD83_VT_STATE_PLANE
    )
