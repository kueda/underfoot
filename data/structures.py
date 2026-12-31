"""Methods for loading geologic structures and exporting them for the map

Structures are faults, folds, and measurements of the strike and dip of rock layers. Only
some rock sources have them. They're part of the rocks layer of a pack, so rocks.py calls
these.
"""

import json
import os
import tempfile

from database import DBNAME, SRID
from sources import util
from sources.util.rocks.structures import STRUCTURE_ATTRIBUTES

# Places the map overzooms these to are still within about 2 m, finer than any source maps
# them, and stopping here about halves the size of the file
MAXZOOM = 12
# Structures that crowd the map when zoomed out start at these zooms
MINZOOMS = {
    "folds": 9,
    "dips": 11,
}


def table_name_for(name):
    """Name of the table for a kind of structure"""
    return f"rock_{name}"


def create_tables():
    """Create empty tables for structures"""
    for name, attributes in STRUCTURE_ATTRIBUTES.items():
        geometry_type = "POINT" if name == "dips" else "LINESTRING"
        columns = ", ".join(f"{column} {kind}" for column, kind in attributes.items())
        util.run_sql(f"DROP TABLE IF EXISTS {table_name_for(name)}", dbname=DBNAME)
        util.run_sql(f"""
            CREATE TABLE {table_name_for(name)} (
                {columns},
                source text,
                geom geometry({geometry_type}, {SRID})
            )
        """, dbname=DBNAME)


def insert_structures(name, from_table_name, source, mask_table_name=None):
    """Copy structures from a table into the table for their kind, leaving out what the
    mask covers, which sources that come first already mapped.

    Which side of a line a fault dips toward depends on the direction of the line, so lines
    need to keep theirs."""
    columns = ", ".join(STRUCTURE_ATTRIBUTES[name])
    geom = "s.geom"
    join = ""
    where = ""
    if mask_table_name:
        join = f"LEFT JOIN {mask_table_name} m ON ST_Intersects(s.geom, m.geom)"
        if name == "dips":
            where = "WHERE m.geom IS NULL"
        else:
            # ST_Difference returns the whole line instead of nothing for one that's all
            # inside the mask in GEOS 3.9, which the PostGIS image CI uses has
            where = "WHERE m.geom IS NULL OR NOT ST_CoveredBy(s.geom, m.geom)"
            geom = (
                "CASE WHEN m.geom IS NULL THEN s.geom ELSE ST_Difference(s.geom, m.geom) END"
            )
    util.run_sql(f"""
        INSERT INTO {table_name_for(name)} ({columns}, source, geom)
        SELECT {columns}, '{source}', (ST_Dump(geom)).geom
        FROM (
            SELECT {', '.join(f's.{column}' for column in STRUCTURE_ATTRIBUTES[name])},
                {geom} AS geom
            FROM {from_table_name} s {join}
            {where}
        ) clipped
        WHERE NOT ST_IsEmpty(geom)
    """, dbname=DBNAME)


def load_source_structures(source, work_path, mask_table_name=None):
    """Load the structures a source wrote to its work dir, if it wrote any"""
    for name, attributes in STRUCTURE_ATTRIBUTES.items():
        path = os.path.join(work_path, f"{name}.geojson")
        if not os.path.isfile(path):
            continue
        util.log(f"Loading {path}...")
        from_table_name = f"work_{table_name_for(name)}"
        util.run_sql(f"DROP TABLE IF EXISTS {from_table_name}", dbname=DBNAME)
        # Make the table instead of letting ogr2ogr guess column types from the values, which
        # it can't do for one that's null in the whole file
        columns = ", ".join(f"{column} {kind}" for column, kind in attributes.items())
        util.run_sql(
            f"CREATE TABLE {from_table_name} ({columns}, geom geometry(GEOMETRY, {SRID}))",
            dbname=DBNAME
        )
        util.call_cmd([
            "ogr2ogr",
            "-f", "PostgreSQL",
            "-append",
            f"PG:dbname={DBNAME}",
            path,
            "-nln", from_table_name,
            "-a_srs", f"EPSG:{SRID}"
        ])
        insert_structures(name, from_table_name, source, mask_table_name)
        util.run_sql(f"DROP TABLE {from_table_name}", dbname=DBNAME)


def make_structures_pmtiles(path, bbox=None, geojson_path=None):
    """Export structures to a PMTiles file with a layer for each kind there are any of.
    Returns None without making a file if there aren't any"""
    # Don't leave one from an earlier build if there's nothing to replace it with
    if os.path.isfile(path):
        os.remove(path)
    clip_args = []
    if geojson_path:
        clip_args = ["-clipdst", geojson_path]
    elif bbox:
        clip_args = ["-clipdst"] + [
            str(bbox[side]) for side in ("left", "bottom", "right", "top")]
    with tempfile.TemporaryDirectory() as tmpdir:
        named_layers = []
        for name, attributes in STRUCTURE_ATTRIBUTES.items():
            export_path = os.path.join(tmpdir, f"{name}.geojsons")
            util.call_cmd([
                "ogr2ogr",
                "-f", "GeoJSONSeq", export_path,
                f"PG:dbname={DBNAME}",
                "-sql",
                f"SELECT {', '.join(attributes)}, source, geom FROM {table_name_for(name)}",
                *clip_args
            ], check=True)
            if os.path.isfile(export_path) and os.path.getsize(export_path) > 0:
                named_layers.append(f"--named-layer={name}:{export_path}")
        if not named_layers:
            util.log("No structures to export")
            return None
        feature_filter = {
            name: [">=", "$zoom", minzoom] for name, minzoom in MINZOOMS.items()}
        util.call_cmd([
            "tippecanoe",
            f"--output={path}",
            "--force",
            "--description=Faults, folds, and strike and dip measurements",
            "--minimum-zoom=7",
            f"--maximum-zoom={MAXZOOM}",
            # tippecanoe has no zoom range per layer, so filter by zoom
            f"--feature-filter={json.dumps(feature_filter)}",
            # Keep every point at every zoom instead of thinning them out
            "--drop-rate=1",
            "--read-parallel",
            "--no-progress-indicator",
            *named_layers
        ], check=True)
    return os.path.abspath(path)
