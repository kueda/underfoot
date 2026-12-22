import os
from of2006_1272 import process_usgs_states
from util import call_cmd, make_work_dir

process_usgs_states(
    states=["CT"],
    source_path=os.path.realpath(__file__))

# Leave out the water. Its one polygon covers Long Island Sound without its
# islands, and spills onto the shore in places like Stratford, Bridgeport, and
# the tip of Hammonasset. It would hide those from sim2784, which comes after
# this source in us-ct and maps water more closely, islands and all.
work_path = make_work_dir(os.path.realpath(__file__))
units_path = os.path.join(work_path, "units.geojson")
without_water_path = os.path.join(work_path, "units_without_water.geojson")
call_cmd([
    "ogr2ogr", "-f", "GeoJSON", "-overwrite",
    "-where", "code IS NULL OR code <> 'water'",
    without_water_path, units_path
])
os.replace(without_water_path, units_path)
