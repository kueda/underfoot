"""Methods for generating geologic data for Underfoot

Main export is make_rocks, which should load everything into the database,
export an PMTiles file, and return a list with the files you need.
"""

import argparse
import os
import shutil
import re
import time
from multiprocessing import Pool
import subprocess
import tempfile
import traceback

import psycopg2

from sources import util
from sources.util import rocks
from sources.util.citations import (
    CITATIONS_TABLE_NAME, create_table as create_citations_table, load_citation_for_source)
from database import DBNAME, SRID, make_database
from structures import (
    create_tables,
    load_contacts,
    load_source_structures,
    make_structures_pmtiles,
)

NUM_PROCESSES = 4

FINAL_TABLE_NAME = "rock_units"
MASK_TABLE_NAME = "rock_units_masks"
# Packs from small-scale sources can tile to a lower zoom and let the map
# overzoom, which makes their tiles far smaller
MAXZOOM = 14
# When removing overlaps, a polygon split into more pieces than this cuts each
# larger piece by just the pieces of it that piece touches instead of by the
# whole polygon
MAX_PIECES_TO_CUT_WHOLE = 64
# How far in degrees the mask of earlier sources is buffered out and back in,
# which closes slivers between adjacent sources so later ones don't fill them.
# It also fills holes and inlets in their coverage less than about twice this
# wide, which later sources then can't fill, so it's only about 10 m
MASK_BUFFER = 0.0001


def remove_polygon_overlaps(source_table_name):
    """Painful process of removing polygon overlaps"""
    temp_source_table_name = f"temp_{source_table_name}"
    util.run_sql(
        f"DROP TABLE IF EXISTS \"{temp_source_table_name}\"",
        dbname=DBNAME
    )
    util.run_sql(
        f"ALTER TABLE {source_table_name} RENAME TO {temp_source_table_name}"
    )
    # First we need to split the table into its constituent polygons so we can
    # sort them by size and use them to cut holes out of the larger polygons
    util.log("\tDumping into constituent polygons...")
    dumped_source_table_name = f"dumped_{source_table_name}"
    util.run_sql(
        f"DROP TABLE IF EXISTS \"{dumped_source_table_name}\"",
        dbname=DBNAME
    )
    util.run_sql(f"""
      CREATE TABLE {dumped_source_table_name} AS
      SELECT {', '.join(rocks.METADATA_COLUMN_NAMES)}, (ST_Dump(geom)).geom AS geom
      FROM {temp_source_table_name}
    """)
    util.run_sql(f"""
        ALTER TABLE {dumped_source_table_name}
        ADD COLUMN id SERIAL PRIMARY KEY,
        ADD COLUMN area float
    """)
    util.run_sql(f"UPDATE {dumped_source_table_name} SET area = ST_Area(geom)")
    # Split polygons into pieces of few vertices so the spatial index can find
    # neighbors and each cut stays cheap. Otherwise one huge polygon, like all
    # the water in Alaska, makes every cut take seconds. Pieces keep the id and
    # area of the polygon they came from.
    util.log("\tSubdividing polygons...")
    pieces_table_name = f"pieces_{source_table_name}"
    util.run_sql(f"DROP TABLE IF EXISTS \"{pieces_table_name}\"", dbname=DBNAME)
    util.run_sql(f"""
      CREATE TABLE {pieces_table_name} AS
      SELECT {', '.join(rocks.METADATA_COLUMN_NAMES)}, id, area, ST_Subdivide(geom, 256) AS geom
      FROM {dumped_source_table_name}
    """)
    util.run_sql(f"ALTER TABLE {pieces_table_name} ADD COLUMN piece_id SERIAL PRIMARY KEY")
    util.run_sql(f"CREATE INDEX ON {pieces_table_name} USING GIST (geom)")
    util.run_sql(f"CREATE INDEX ON {pieces_table_name} (id)")
    util.run_sql(f"ANALYZE {pieces_table_name}")
    # Only polygons whose interiors overlap a polygon at least as large need to
    # cut anything. Polygons that merely share a boundary don't, and in most
    # sources that's nearly all of them. Cutting only removes area, so no new
    # overlaps can arise later.
    polygons = util.run_sql_with_retries(f"""
        SELECT DISTINCT a.id, a.area
        FROM {pieces_table_name} a
          JOIN {pieces_table_name} b
            ON ST_Intersects(a.geom, b.geom)
            AND a.id != b.id
            AND b.area >= a.area
            AND ST_Relate(a.geom, b.geom, 'T********')
        ORDER BY a.area ASC
    """)
    piece_counts = dict(util.run_sql(
        f"SELECT id, count(*) FROM {pieces_table_name} GROUP BY id"
    ))
    # Now we iterate over each overlapping polygon order by size, and use it to
    # cut a hole out of all the larger polygons whose interiors it overlaps
    for idx, row in enumerate(polygons):
        progress = round(idx / len(polygons) * 100, 2)
        if progress % 10 < 0.01:
            util.log(
                f"Cutting larger polygons by smaller polygons in {source_table_name}... "
                f"({idx} / {len(polygons)}, {progress}%)"
            )
        poly_id = row[0]
        area = row[1]
        if piece_counts[poly_id] <= MAX_PIECES_TO_CUT_WHOLE:
            sql = f"""
              UPDATE {pieces_table_name} pieces
              SET geom = ST_Multi(ST_Difference(pieces.geom, poly.geom))
              FROM (
                SELECT ST_Union(geom) AS geom FROM {pieces_table_name} WHERE id = {poly_id}
              ) poly
              WHERE
                ST_Intersects(pieces.geom, poly.geom)
                AND ST_Relate(pieces.geom, poly.geom, 'T********')
                AND pieces.id != {poly_id}
                AND pieces.area >= {area}
            """
            util.run_sql_with_retries(sql, dbname=DBNAME, quiet=True)
            continue
        # Cut each larger piece by just the pieces of this polygon it touches.
        # Unioning all of them first would rebuild the whole polygon and
        # compare every piece against it, which takes hours for one with
        # millions of vertices, like a big surficial unit along a coast. For
        # small polygons the union is cheaper than grouping by piece.
        sql = f"""
          UPDATE {pieces_table_name} pieces
          SET geom = ST_Multi(ST_Difference(pieces.geom, cuts.geom))
          FROM (
            SELECT larger.piece_id, ST_Union(poly.geom) AS geom
            FROM {pieces_table_name} larger
              JOIN {pieces_table_name} poly
                ON poly.id = {poly_id}
                AND ST_Intersects(larger.geom, poly.geom)
            WHERE
              larger.id != {poly_id}
              AND larger.area >= {area}
            GROUP BY larger.piece_id
          ) cuts
          WHERE
            pieces.piece_id = cuts.piece_id
            AND ST_Relate(pieces.geom, cuts.geom, 'T********')
        """
        util.run_sql_with_retries(sql, dbname=DBNAME, quiet=True)
    util.log()
    util.log("\tRecreating multipolygons...")
    util.run_sql(f"""
        CREATE TABLE {source_table_name} AS
        SELECT
            {', '.join(rocks.METADATA_COLUMN_NAMES)},
            ST_Multi(ST_Union(geom)) AS geom
        FROM {pieces_table_name}
        GROUP BY {', '.join(rocks.METADATA_COLUMN_NAMES)}
    """)
    util.run_sql(
        f"DELETE FROM {source_table_name} WHERE ST_GeometryType(geom) = 'ST_GeometryCollection'"
    )


def process_source(source_identifier, clean=False):
    """Run the source scripts and load their data into the database"""
    util.log(f"Starting to process source: {source_identifier}")
    source_table_name = re.sub(r"\W", "_", source_identifier)
    try:
        num_rows = util.run_sql(
            f"SELECT COUNT(*) FROM {source_table_name}")[0][0]
        if num_rows > 0 and not clean:
            util.log(
                f"{source_table_name} exists and has data, skipping the source build..."
            )
            load_citation_for_source(source_identifier)
            return
    except psycopg2.errors.UndefinedTable:
        # If the table doesn't exist we need to proceed
        pass
    try:
        util.call_cmd([
            "python",
            os.path.join("sources", f"{source_identifier}.py")
        ])
        path = os.path.join("sources", f"{source_identifier}.py")
        work_path = util.make_work_dir(path)
        units_path = os.path.join(work_path, "units.geojson")
        util.run_sql(
            f"DROP TABLE IF EXISTS \"{source_table_name}\"",
            dbname=DBNAME
        )
        # stupid hack to make sure the table is dropped before we start loading into
        # it
        time.sleep(5)
        util.log(f"Loading {units_path} into {source_table_name} table...")
        util.call_cmd([
            "ogr2ogr",
            "-f", "PostgreSQL",
            f"PG:dbname={DBNAME}",
            units_path,
            "-nln", source_table_name,
            "-nlt", "MULTIPOLYGON",
            "-lco", "GEOMETRY_NAME=geom",
            "-skipfailures",
            "-a_srs", f"EPSG:{SRID}"
        ])
        work_source_table_name = f"work_{source_table_name}"
        util.run_sql(
            f"DROP TABLE IF EXISTS \"{work_source_table_name}\"",
            dbname=DBNAME
        )
        util.run_sql(
            f"CREATE TABLE {work_source_table_name} AS SELECT * FROM {source_table_name}",
            dbname=DBNAME
        )
        util.log("Deleting empty units...")
        util.run_sql(
            f"DELETE FROM {work_source_table_name} WHERE code IS NULL OR code = ''",
            dbname=DBNAME
        )
        util.log("Repairing invalid geometries...")
        util.run_sql(f"""
            UPDATE {work_source_table_name}
            SET geom = ST_CollectionExtract(ST_MakeValid(geom), 3)
            WHERE NOT ST_IsValid(geom)
        """)
        util.log("Removing polygon overlaps...")
        remove_polygon_overlaps(work_source_table_name)
        util.run_sql(
            f"DELETE FROM {work_source_table_name} "
            "WHERE ST_GeometryType(geom) = 'ST_GeometryCollection'"
        )
        util.log("Repairing invalid geometries after removing overlaps...")
        util.run_sql(f"""
            UPDATE {work_source_table_name}
            SET geom = ST_CollectionExtract(ST_MakeValid(geom), 3)
            WHERE NOT ST_IsValid(geom)
        """)
        load_citation_for_source(source_identifier)
        util.log(f"Finished processing source: {source_identifier}")
    except subprocess.CalledProcessError as process_error:
        # If you don't do this, exceptions in subprocesses may not print stack
        # traces
        print(f"Failed to process {source_identifier}. Error: {process_error}")
        traceback.print_exc()
        print()
        raise process_error


def clip_source_polygons_by_mask(source_table_name):
    """Clip polygons in a source table by the mask table"""
    util.log("Clipping source polygons by the mask...")
    util.log("\tDumping into constituent polygons...")
    dumped_source_table_name = f"dumped_{source_table_name}"
    util.run_sql(
        f"DROP TABLE IF EXISTS \"{dumped_source_table_name}\"",
        dbname=DBNAME
    )
    util.run_sql(f"""
      CREATE TABLE {dumped_source_table_name} AS
      SELECT {', '.join(rocks.METADATA_COLUMN_NAMES)}, (ST_Dump(geom)).geom AS geom
      FROM {source_table_name}
    """)
    # Pretty sure this clips any polygons that would overlap the existing
    # units, since we don't want any overlaps
    util.run_sql(f"""
      UPDATE {dumped_source_table_name}
      SET geom = ST_Difference({dumped_source_table_name}.geom, {MASK_TABLE_NAME}.geom)
      FROM {MASK_TABLE_NAME}
      WHERE ST_Intersects({dumped_source_table_name}.geom, {MASK_TABLE_NAME}.geom)
    """)
    util.log("\tRecreating multipolygons...")
    util.run_sql(
        f"DROP TABLE IF EXISTS \"{source_table_name}\"",
        dbname=DBNAME
    )
    util.run_sql(f"""
      CREATE TABLE {source_table_name} AS
      SELECT
        {", ".join(rocks.METADATA_COLUMN_NAMES)},
        ST_Multi(ST_Union(geom)) AS geom
      FROM {dumped_source_table_name}
      GROUP BY {", ".join(rocks.METADATA_COLUMN_NAMES)}
    """)
    util.run_sql(f"""
      DELETE FROM {source_table_name}
      WHERE
        ST_GeometryType(geom) = 'ST_GeometryCollection'
        OR ST_NPoints(geom) = 0
    """)


def load_units(sources, clean=False, procs=NUM_PROCESSES):
    """Load geological units into the database from the specified sources

    Parameters
    ----------
    sources : list
      Names of sources to load
    """
    # Drop existing units and masks tables
    tables = [FINAL_TABLE_NAME, MASK_TABLE_NAME]
    for table_name in tables:
        util.run_sql(
            f"DROP TABLE IF EXISTS {table_name} CASCADE",
            dbname=DBNAME
        )

    # Create the units table
    column_names = ['id'] + rocks.METADATA_COLUMN_NAMES + ['source', 'geom']
    column_defs = [
      "id BIGSERIAL PRIMARY KEY"
    ] + [
      f"{c} text" for c in rocks.METADATA_COLUMN_NAMES
    ] + [
      "source text",
      f"geom geometry(MULTIPOLYGON, {SRID})"
    ]
    util.run_sql(f"""
      CREATE TABLE {FINAL_TABLE_NAME} (
        {', '.join(column_defs)}
      )
    """)

    # Create the masks table
    util.run_sql(f"""
      CREATE TABLE {MASK_TABLE_NAME} (
        source varchar(255),
        geom geometry(MULTIPOLYGON, {SRID})
      )
    """)

    create_tables()

    # Every worker makes this table if it doesn't exist, which can fail when they do it at
    # the same time
    create_citations_table()

    # Since I'm almost certainly going to forget how this works, pool.map
    # (process_source, sources) would run process_source() on each item in
    # sources, so if sources is ['foo', 'bar'], it would run process_source
    # ('foo') and process_source('bar'). pool.starmap does the same thing
    # except the second arg is an iterable of iterables, if it's ['foo', true],
    # it will run process_source('foo', true)
    with Pool(processes=procs) as pool:
        # TODO how can I make this terminate the parent process if a child
        # process raises an exception
        pool.starmap(process_source, [[src, clean] for src in sources])
    col_names = ", ".join(rocks.METADATA_COLUMN_NAMES)

    for idx, source_identifier in enumerate(sources):
        source_table_name = re.sub(r"\W", "_", source_identifier)
        work_source_table_name = f"work_{source_table_name}"
        if idx == 0:
            util.log(f"Creating {FINAL_TABLE_NAME} and inserting...")
            insert_q = f"""
                INSERT INTO {FINAL_TABLE_NAME} ({col_names}, source, geom)
                SELECT {col_names}, '{source_identifier}', geom FROM {work_source_table_name}
            """
            util.run_sql(insert_q)
        else:
            clip_source_polygons_by_mask(work_source_table_name)
            util.log(f"Inserting into {FINAL_TABLE_NAME}...")
            util.run_sql(f"""
              INSERT INTO {FINAL_TABLE_NAME} ({', '.join(column_names[1:])})
              SELECT {col_names}, '{source_identifier}', s.geom
              FROM {work_source_table_name} s
            """)
        # Clip these by the same mask as the units, so they come from the same
        # source as the units they're in
        load_source_structures(
            source_identifier,
            util.make_work_dir(os.path.join("sources", f"{source_identifier}.py")),
            mask_table_name=None if idx == 0 else MASK_TABLE_NAME)
        # The mask only clips the sources after this one, and unioning a large
        # source can run the database out of memory
        if idx == len(sources) - 1:
            break
        util.log(f"Updating {MASK_TABLE_NAME}...")
        # Remove slivers and make it valid. Mask with the units we inserted,
        # not everything in the source table, which still has the units
        # without a code, so later sources can fill the gaps they leave.
        if idx == 0:
            util.initialize_masks_table(
                MASK_TABLE_NAME, work_source_table_name, buff=MASK_BUFFER)
        else:
            util.update_masks_table(
                MASK_TABLE_NAME, work_source_table_name, buff=MASK_BUFFER)
    load_contacts(FINAL_TABLE_NAME)
    util.log(f"Database {DBNAME} created with table {FINAL_TABLE_NAME}")


def clean_sources(sources):
    """Clean any cached data for specified sources"""
    for source_identifier in sources:
        path = os.path.join("sources", f"{source_identifier}.py")
        work_path = util.make_work_dir(path)
        shutil.rmtree(work_path)


def make_pmtiles(
    sources,
    path="./rocks.pmtiles",
    bbox=None,
    geojson_path=None,
    maxzoom=MAXZOOM
):
    """Export rock units into am PMTiles file

    Tiles with tippecanoe, which clips each zoom's tiles out of the zoom
    below, instead of GDAL's MVT driver, which clips every feature to every
    tile it touches and takes days for sources with huge units like sim3340.
    """
    with tempfile.TemporaryDirectory() as tmpdir:
        units_path = os.path.join(tmpdir, "rock_units.geojsons")
        export_cmd = [
            "ogr2ogr",
            "-f", "GeoJSONSeq", units_path,
            f"PG:dbname={DBNAME}",
            "-sql",
            "SELECT id::text AS id, lithology, min_age, controlled_span, geom FROM rock_units"
        ]
        if geojson_path:
            export_cmd += ["-clipdst", geojson_path]
        elif bbox:
            export_cmd += [
                "-clipdst",
                str(bbox["left"]),
                str(bbox["bottom"]),
                str(bbox["right"]),
                str(bbox["top"])
            ]
        util.call_cmd(export_cmd, check=True)
        util.call_cmd([
            "tippecanoe",
            f"--output={path}",
            "--force",
            f"--layer={FINAL_TABLE_NAME}",
            "--description=Geological units",
            "--minimum-zoom=7",
            f"--maximum-zoom={maxzoom}",
            # Simplify the borders units share the same way on both sides, so
            # simplification at low zooms doesn't open gaps between them
            "--detect-shared-borders",
            "--read-parallel",
            "--no-progress-indicator",
            units_path
        ], check=True)
    columns = ["id"] + rocks.METADATA_COLUMN_NAMES + ["source"]
    util.add_table_from_query_to_pmtiles(
        table_name=f"{FINAL_TABLE_NAME}_attrs",
        dbname=DBNAME,
        query=f"SELECT {', '.join(columns)} FROM {FINAL_TABLE_NAME}",
        pmtiles_path=path)
    sources_sql = ",".join([f"'{s}'" for s in sources])
    util.add_table_from_query_to_pmtiles(
        table_name=CITATIONS_TABLE_NAME,
        dbname=DBNAME,
        query=f"""
            SELECT * FROM {CITATIONS_TABLE_NAME}
            WHERE source IN ({sources_sql})
        """,
        pmtiles_path=path)
    return os.path.abspath(path)


def make_rocks(
    sources,
    clean=False,
    path="./rocks.pmtiles",
    procs=NUM_PROCESSES,
    bbox=None,
    geojson_path=None,
    maxzoom=MAXZOOM
):
    """Make rocks PMTiles from a collection of sources"""
    make_database()
    if clean:
        clean_sources(sources)
    load_units(sources, clean=clean, procs=procs)
    pmtiles_path = make_pmtiles(
        sources,
        path=path,
        bbox=bbox,
        geojson_path=geojson_path,
        maxzoom=maxzoom)
    # Named like the CSVs that go with the rocks PMTiles because build-pack.yml
    # treats all files that start with "rocks-" as part of the rocks layer
    make_structures_pmtiles(
        f"{os.path.splitext(pmtiles_path)[0]}-structures.pmtiles",
        bbox=bbox,
        geojson_path=geojson_path)
    return pmtiles_path


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Make an PMTiles of geologic units from given source(s)")
    parser.add_argument(
        "source",
        type=str,
        nargs="+",
        help="Source(s). If the first source is a pack ID, the sources from the pack will be used "
             "and the other source arguments will be ignored"
    )
    parser.add_argument(
        "--clean",
        action="store_true",
        help="Clean cached data before running"
    )
    parser.add_argument(
        "--path",
        type=str,
        help="Path to write the PMTiles file"
    )
    parser.add_argument(
        "--procs",
        type=int,
        help="Number of processes to use in parallel"
    )
    args = parser.parse_args()
    args_dict = vars(args)
    kwargs = {
        k: args_dict[k] for k in args_dict
        if args_dict[k] and k in ("clean", "path", "procs")
    }
    make_rocks(args.source, **kwargs)
