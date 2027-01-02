"""
Geologic Map of Alaska
"""

import csv
import os

from util import call_cmd, download_file, log, make_work_dir, unzip
from util.proj import SRS
from util.rocks import process_usgs_source
from util.rocks.structures import features_from_file, write_structures
from util.usgs_states import FAULT_ARC_CODES, fault_from_arc_code

BASE_URL = "https://pubs.usgs.gov/sim/3340"
SHP_DIR = "sim3340_shp/AKgeol_web_shp"
GENSTATE_PATH = "sim3340_databases/Database_files/CSV/genstate.csv"
POLYGONS_PATH = "western_hemisphere_polygons.shp"
METADATA_PATH = "genstate_utf8.csv"
FAULTS_PATH = "western_hemisphere_faults.shp"
# Concealed faults that don't say how they moved. The rest of the codes for faults are the same
# as in the reports for the lower 48.
CONCEALED_FAULT_ARC_CODE = 60
# Concealed thrust and reverse faults. Unlike the reports for the lower 48, this says they were
# drawn with the side that was pushed up on the right like the others.
CONCEALED_UPPER_PLATE_ARC_CODES = (53, 54)


def download(filename):
    """Download a file from the publication unless we already have it"""
    if not os.path.isfile(filename):
        log(f"DOWNLOADING {filename}")
        download_file(f"{BASE_URL}/{filename}")
    return filename


def prepare_polygons():
    """
    Clip the polygons to the western hemisphere. The Aleutians west of the
    antimeridian would otherwise make the source span the globe. Also label
    the glaciers, which the source leaves unlabeled even though the unit
    descriptions include them, and drop the parts of Canada the source
    includes. Label water too, which is also unlabeled, so the sea and lakes
    show as water on the rocks map like they do in other packs.
    """
    if os.path.isfile(POLYGONS_PATH):
        return
    call_cmd(["unzip", "-u", download("sim3340_shp.zip"), f"{SHP_DIR}/AKStategeol_poly.*"])
    call_cmd([
        "ogr2ogr",
        "-t_srs", SRS,
        "-wrapdateline",
        "-clipdst", "-180", "-90", "0", "90",
        "-makevalid",
        "-dialect", "sqlite",
        "-sql",
        "SELECT CASE STATE_UNIT WHEN 'Glaciers' THEN 'g' WHEN 'Water' THEN 'w' "
        "ELSE STATE_LA_1 END AS STATE_LA_1, geometry FROM AKStategeol_poly "
        "WHERE STATE_LA_1 IS NOT 'Canada'",
        "-overwrite",
        POLYGONS_PATH,
        f"{SHP_DIR}/AKStategeol_poly.shp"
    ], check=True)


def prepare_faults():
    """Clip the faults to the western hemisphere like the polygons"""
    if os.path.isfile(FAULTS_PATH):
        return
    call_cmd(["unzip", "-u", download("sim3340_shp.zip"), f"{SHP_DIR}/AKStategeol_arc.*"])
    arc_codes = ", ".join(str(code) for code in (*FAULT_ARC_CODES, CONCEALED_FAULT_ARC_CODE))
    call_cmd([
        "ogr2ogr",
        "-t_srs", SRS,
        "-wrapdateline",
        "-clipdst", "-180", "-90", "0", "90",
        "-where", f"ARC_CODE IN ({arc_codes})",
        "-select", "ARC_CODE",
        "-overwrite",
        FAULTS_PATH,
        f"{SHP_DIR}/AKStategeol_arc.shp"
    ], check=True)


def fault_from_properties(props):
    """Attributes of a fault from its ARC_CODE"""
    arc_code = props["ARC_CODE"]
    if arc_code == CONCEALED_FAULT_ARC_CODE:
        return {
            "type": None,
            "slip": None,
            "certainty": "concealed",
            "queried": False,
            "dip_side": None,
        }
    fault = fault_from_arc_code(arc_code)
    if arc_code in CONCEALED_UPPER_PLATE_ARC_CODES:
        fault["dip_side"] = "right"
    return fault


def prepare_metadata():
    """Unit descriptions are in a separate archive, encoded as Windows-1252"""
    if os.path.isfile(METADATA_PATH):
        return
    unzip(download("sim3340_databases.zip"))
    with open(GENSTATE_PATH, encoding="cp1252") as infile:
        rows = [row for row in csv.DictReader(infile) if row["State_label"]]
    with open(METADATA_PATH, "w", encoding="utf-8") as outfile:
        writer = csv.DictWriter(outfile, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def years_from_ma(col):
    """Make a mapping that converts ages in Ma to years"""
    return lambda row: float(row[col]) * 1_000_000 if row[col] else ""


def run():
    os.chdir(make_work_dir(os.path.realpath(__file__)))
    prepare_polygons()
    prepare_metadata()
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url=f"{BASE_URL}/sim3340_shp.zip",
        extracted_file_path=POLYGONS_PATH,
        srs=SRS,
        polygons_join_col="STATE_LA_1",
        mappable_metadata_csv_path=METADATA_PATH,
        mappable_metadata_mapping={
            "code": "State_label",
            "title": "Unit_name",
            "span": "Age_range",
            "description": "Description",
            "min_age": years_from_ma("Min_age"),
            "max_age": years_from_ma("Max_age")
        }
    )
    prepare_faults()
    write_structures("faults", features_from_file(FAULTS_PATH, fault_from_properties), SRS)
