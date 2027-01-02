"""Methods for loading geologic structures and exporting them for the map

Structures are faults, folds, and measurements of the strike and dip of rock layers. Only
some rock sources have them. They're part of the rocks layer of a pack, so rocks.py calls
these.

Packs with faults also get contacts, which are the edges of units that aren't faults.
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
    # The web app doesn't outline units before this
    "contacts": 12,
}
# Grid to round units to before finding their edges, in degrees, so about half a meter. This
# closes slits of almost no width in some sources' polygons, which would otherwise show as
# lines in the middle of a unit.
CONTACT_GRID_SIZE = 0.000005
# How close the edge of a unit needs to be to a fault to be part of it, in degrees, so about
# 2 m. Sources use the same lines for both, so this only allows for the rounding.
CONTACT_FAULT_DISTANCE = 0.00002
# Size of the squares to combine the edges of units in, in degrees. Combining all the edges in
# Alaska at once takes more than 13 GB of memory.
CONTACT_TILE_SIZE = 1


def table_name_for(name):
    """Name of the table for a kind of structure"""
    return f"rock_{name}"


def create_tables():
    """Create empty tables for structures and contacts"""
    util.run_sql(f"DROP TABLE IF EXISTS {table_name_for('contacts')}", dbname=DBNAME)
    util.run_sql(
        f"CREATE TABLE {table_name_for('contacts')} (geom geometry(LINESTRING, {SRID}))",
        dbname=DBNAME
    )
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


def load_contacts(units_table_name):
    """Find the edges of units that aren't along faults, if there are any faults. Outlining
    units with these instead of their polygons keeps the outlines from showing between the
    dashes of faults."""
    faults_table_name = table_name_for("faults")
    # Combine the edges of one source and one square at a time, because all of them at once can
    # take a lot of memory. Units from different sources don't share edges, since the mask is
    # buffered. Segments go in the square with their lowest coordinates, which are the same
    # whichever way a unit's edge goes, so both copies of a shared edge end up together. Faults
    # get a table so they can have an index, which takes this from minutes to seconds for a state.
    util.run_sql(f"""
        CREATE TEMP TABLE buffered_faults ON COMMIT DROP AS
        SELECT ST_Buffer(geom, {CONTACT_FAULT_DISTANCE}, 'quad_segs=2') AS geom
        FROM {faults_table_name};
        CREATE INDEX ON buffered_faults USING GIST (geom);
        ANALYZE buffered_faults;

        INSERT INTO {table_name_for("contacts")} (geom)
        WITH segments AS (
            SELECT source, (ST_DumpSegments(ST_Boundary(
                ST_ReducePrecision(geom, {CONTACT_GRID_SIZE})
            ))).geom AS geom
            FROM {units_table_name}
            WHERE EXISTS (SELECT 1 FROM {faults_table_name})
        ),
        merged AS MATERIALIZED (
            SELECT (ST_Dump(ST_LineMerge(ST_UnaryUnion(ST_Collect(geom))))).geom AS geom
            FROM segments
            GROUP BY
                source,
                floor(ST_XMin(geom) / {CONTACT_TILE_SIZE}),
                floor(ST_YMin(geom) / {CONTACT_TILE_SIZE})
        ),
        edges AS (SELECT row_number() OVER () AS id, geom FROM merged),
        edges_with_faults AS (
            SELECT edges.geom, ST_Union(faults.geom) AS faults_geom
            FROM edges LEFT JOIN buffered_faults faults ON ST_Intersects(edges.geom, faults.geom)
            GROUP BY edges.id, edges.geom
        )
        SELECT (ST_Dump(
            CASE WHEN faults_geom IS NULL THEN geom ELSE ST_Difference(geom, faults_geom) END
        )).geom
        FROM edges_with_faults
        -- See insert_structures
        WHERE faults_geom IS NULL OR NOT ST_CoveredBy(geom, faults_geom)
    """, dbname=DBNAME)


def make_structures_pmtiles(path, bbox=None, geojson_path=None):
    """Export structures and contacts to a PMTiles file with a layer for each kind there are
    any of.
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
        columns = {
            **{name: [*attributes, "source"] for name, attributes in STRUCTURE_ATTRIBUTES.items()},
            "contacts": [],
        }
        for name, column_names in columns.items():
            export_path = os.path.join(tmpdir, f"{name}.geojsons")
            util.call_cmd([
                "ogr2ogr",
                "-f", "GeoJSONSeq", export_path,
                f"PG:dbname={DBNAME}",
                "-sql",
                f"SELECT {', '.join([*column_names, 'geom'])} FROM {table_name_for(name)}",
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
            "--description=Faults, folds, strike and dip measurements, and contacts",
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
