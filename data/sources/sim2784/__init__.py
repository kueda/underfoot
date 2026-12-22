"""
Quaternary Geologic Map of Connecticut and Long Island Sound Basin

USGS published this map only as PDFs; the polygons come from the
Connecticut Department of Energy and Environmental Protection's digital
version of it. The polygons carry unit names, but not descriptions, so
units.csv takes them from the Description of Map Units in the pamphlet:
individual descriptions for postglacial deposits, till, and moraines, and
descriptions of the depositional system or sedimentary facies for the ~250
named glacial meltwater deposits, which the pamphlet describes one by one.
"""

import os

from util import call_cmd, download_file, log, make_work_dir, unzip
from util.proj import SRS
from util.rocks import process_usgs_source

URL = (
    "https://geodata.ct.gov/api/download/v1/items/"
    "c3f43cad3a754547acde672ac44dc8c8/shapefile?layers=2"
)
# process_usgs_source downloads the URL to its basename unless that file
# exists, so download it to the same awkward name
DOWNLOAD_PATH = os.path.basename(URL)
POLYGONS_PATH = "quaternary_geology.shp"


def prepare_polygons():
    """
    The source uses mm for both the Mount Misery Brook deposits and the Mystic
    moraine deposits, so give Mount Misery Brook a code of its own. The
    pamphlet uses mm for the Mystic moraine.
    """
    if os.path.isfile(POLYGONS_PATH):
        return
    if not os.path.isfile(DOWNLOAD_PATH):
        log(f"DOWNLOADING {URL}")
        download_file(URL, DOWNLOAD_PATH)
    unzip(DOWNLOAD_PATH)
    call_cmd([
        "ogr2ogr",
        "-t_srs", SRS,
        "-makevalid",
        "-dialect", "sqlite",
        "-sql",
        "SELECT CASE WHEN QUPOLY_COD = 'mm' AND QUATGEOL LIKE 'Mount Misery%' "
        "THEN 'mm-mount-misery' ELSE QUPOLY_COD END AS QUPOLY_COD, geometry "
        "FROM Quaternary_Geology",
        "-overwrite",
        POLYGONS_PATH,
        "Quaternary_Geology.shp"
    ], check=True)


def run():
    os.chdir(make_work_dir(os.path.realpath(__file__)))
    prepare_polygons()
    process_usgs_source(
        base_path=os.path.realpath(__file__),
        url=URL,
        extracted_file_path=POLYGONS_PATH,
        srs=SRS,
        polygons_join_col="QUPOLY_COD",
        metadata_csv_path=os.path.join(
            os.path.dirname(os.path.realpath(__file__)),
            "units.csv"
        )
    )
