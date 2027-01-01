"""Functions for working with OpenStreetMap data"""

import hashlib
import json
import os
import re
import sys
from urllib.parse import quote
import osmium
import psycopg2

from sources import util
from trailheads import ways_out

DBNAME = "underfoot_osm"
DB_USER = "underfoot"
DB_PASSWORD = "underfoot"
WAYS_TABLE_NAME = "underfoot_ways"
NATURAL_WAYS_TABLE_NAME = "underfoot_natural_ways"
NATURAL_NODES_TABLE_NAME = "underfoot_natural_nodes"
PLACE_NODES_TABLE_NAME = "underfoot_place_nodes"

# Kinds of ways that are trails or might be part of one
TRAILS = ("bridleway", "footway", "path", "steps", "track")
# Other kinds of ways that can't get someone to a trail on foot
NOT_WALKABLE = ("construction", "elevator", "motorway", "motorway_link", "platform")
# Surfaces of footways that are likely to be trails instead of paths in town
TRAIL_SURFACES = (
    "compacted", "dirt", "earth", "fine_gravel", "grass", "gravel", "ground", "mud",
    "pebblestone", "rock", "sand", "unpaved", "wood", "woodchips"
)
# Whether people can walk on a way. What it says about walking matters more
# than what it says about access in general.
PUBLIC_SQL = "COALESCE(tags -> 'foot', tags -> 'access', 'yes') NOT IN ('no', 'private')"


def create_database():
    """Create the OSM database"""
    # --force disconnects any other sessions (e.g. a QGIS connection) so a
    # --clean rebuild of the OSM layers doesn't wedge
    util.call_cmd(["dropdb", "--if-exists", "--force", DBNAME], check=True)
    util.call_cmd(["createdb", DBNAME])
    util.call_cmd([
      "psql", "-d", DBNAME,
      "-c", "CREATE EXTENSION postgis; CREATE EXTENSION hstore;"])
    return psycopg2.connect(f"dbname={DBNAME}")


def database_connection(recreate=False):
    """Return a psycopg database connection or make the database"""
    if recreate:
        return create_database()
    # Check to see if db exists
    try:
        return psycopg2.connect(f"dbname={DBNAME}")
    except psycopg2.OperationalError:
        return create_database()


def merge_pbfs(paths, merged_path):
    """Merge sorted PBFs into one, keeping only the newest copy of the objects
    in more than one of them, like those along the borders of extracts"""
    processors = [osmium.FileProcessor(path) for path in paths]
    # Written alongside so an interrupted merge doesn't look like a finished one
    partial_path = f"{merged_path}.part.osm.pbf"
    with osmium.SimpleWriter(partial_path, overwrite=True) as writer:
        for objects in osmium.zip_processors(*processors):
            copies = [obj for obj in objects if obj is not None]
            writer.add(max(copies, key=lambda obj: obj.version))
    os.replace(partial_path, merged_path)


def fetch_merged_data(urls, clean=False):
    """Fetch extracts from URLs and merge them into one PBF"""
    filename = f"merged-{hashlib.sha256(' '.join(urls).encode()).hexdigest()[:12]}.osm.pbf"
    paths = [fetch_data(url, clean=clean) for url in urls]
    if clean or not os.path.isfile(filename):
        merge_pbfs(paths, filename)
    return filename


# Give up on a download and try again if it's slower than this many bytes per second for this
# long. There's no limit on the whole download, because retries start over, and extracts of over
# a gigabyte can take most of an hour when Geofabrik is busy.
STALLED_DOWNLOAD_SPEED = 10_000
STALLED_DOWNLOAD_SECONDS = 60


def fetch_data(url, clean=False):
    """Fetch data from URL, or from a list of URLs of extracts to merge"""
    if isinstance(url, list):
        return fetch_merged_data(url, clean=clean)
    filename = os.path.basename(url)
    if os.path.isfile(filename) and not clean:
        pass
    else:
        util.download_file(url, filename, curl_args=[
            "--speed-limit", str(STALLED_DOWNLOAD_SPEED),
            "--speed-time", str(STALLED_DOWNLOAD_SECONDS),
        ])
    return filename


def imposm_connection_string(dbname=DBNAME):
    """Build imposm's postgis:// connection string from libpq environment
    variables, falling back to the module constants and localhost so bare-metal
    and Vagrant (unix-socket peer auth) keep working with no env set."""
    user = os.environ.get("PGUSER") or DB_USER
    password = os.environ.get("PGPASSWORD") or DB_PASSWORD
    host = os.environ.get("PGHOST") or "localhost"
    port = os.environ.get("PGPORT")
    netloc = f"{quote(user, safe='')}:{quote(password, safe='')}@{host}"
    if port:
        netloc += f":{port}"
    return f"postgis://{netloc}/{dbname}"


def imposm_cache_dir():
    """Directory for imposm's leveldb build cache. imposm defaults it to
    /tmp/imposm3, which is ephemeral and grows to multiple GB for large
    extracts; keep it in the working tree (bind-mounted and roomy under Docker)
    instead. Override with UNDERFOOT_IMPOSM_CACHEDIR."""
    return os.environ.get("UNDERFOOT_IMPOSM_CACHEDIR", "imposm-cache")


def load_osm_from_pbf(data_path, pack=None):
    """Load OSM data from PBF export into a PostgreSQL database using"""
    read_args = [
        "import",
        "-connection", imposm_connection_string(),
        "-mapping", "imposm-mapping.yml",
        "-cachedir", imposm_cache_dir(),
        "-read", data_path
    ]
    # Get bounding box coordinates from the database... or maybe the source
    if pack:
        read_args += [
            "-limitto", pack["geojson_path"]
        ]
    write_args = [
        "-write",
        "-deployproduction",
        "-overwritecache"
    ]
    imposm_bin = os.environ.get("UNDERFOOT_IMPOSM", os.path.join("bin", "imposm"))
    cmd = [imposm_bin] + read_args + write_args
    # Load data from PBF into the database
    util.call_cmd(cmd)


def is_osm_loaded():
    """Check if OSM data has been loaded into the database"""
    con = database_connection()
    # Check to see if table exists and has rows
    cur1 = con.cursor()
    osm_loaded = False
    try:
        cur1.execute("SELECT count(*) FROM ways")
        # Bail if it has rows unless we're forcing it
        row = cur1.fetchone()
        if row[0] > 0:
            print("ways table has rows. Use --clean to force a new import")
            osm_loaded = True
    except psycopg2.errors.UndefinedTable:
        osm_loaded = False
    con.close()
    return osm_loaded

def trailhead_service_road_ids():
    """IDs of the service roads that lead from roads to the trails in the ways table"""
    rows = util.run_sql(
        f"""
            WITH service_roads AS (
              -- A way that leaves the pack and comes back is more than one line
              SELECT id, ROW_NUMBER() OVER () AS line_id, linestring
              FROM osm_ways
              WHERE tags -> 'highway' = 'service' AND {PUBLIC_SQL}
            ),
            service_points AS (
              SELECT id, line_id, (dump).path[1] AS position, (dump).geom AS geom
              FROM (
                SELECT id, line_id, ST_DumpPoints(linestring) AS dump FROM service_roads
              ) AS dumps
            ),
            measured_points AS (
              SELECT *, SUM(step) OVER (PARTITION BY line_id ORDER BY position) AS distance
              FROM (
                SELECT
                  *,
                  COALESCE(
                    ST_Distance(
                      geom, LAG(geom) OVER (PARTITION BY line_id ORDER BY position)
                    ),
                    0
                  ) AS step
                FROM service_points
              ) AS steps
            ),
            -- Points of every way, with nulls for what doesn't apply. Comparing them
            -- in windows takes a few sorts, where a join can take hours if Postgres
            -- guesses wrong about how many there are.
            all_points AS (
              SELECT id, line_id, position, distance, geom, FALSE AS on_trail, FALSE AS on_road
              FROM measured_points
              UNION ALL
              SELECT
                NULL, NULL, NULL, NULL,
                (ST_DumpPoints(linestring)).geom,
                highway IN {TRAILS},
                highway NOT IN {TRAILS + NOT_WALKABLE}
              FROM {WAYS_TABLE_NAME}
            ),
            compared_points AS (
              SELECT
                id,
                line_id,
                position,
                distance,
                DENSE_RANK() OVER (ORDER BY geom) AS point_id,
                COUNT(line_id) OVER same_point AS num_service_points,
                BOOL_OR(on_trail) OVER same_point AS on_trail,
                BOOL_OR(on_road) OVER same_point AS on_road
              FROM all_points
              WINDOW same_point AS (PARTITION BY geom)
            )
            -- Only the points where ways meet matter, which are far fewer
            SELECT id, line_id, point_id, distance, on_trail, on_road
            FROM compared_points
            WHERE line_id IS NOT NULL AND (num_service_points > 1 OR on_trail OR on_road)
            ORDER BY line_id, position
        """,
        dbname=DBNAME
    )
    ids_by_line = {line_id: way_id for way_id, line_id, *_ in rows}
    return sorted({ids_by_line[line_id] for line_id in ways_out(row[1:] for row in rows)})


def load_ways_data(data_path, pack=None):
    """Load ways from OSM data"""
    if not is_osm_loaded():
        load_osm_from_pbf(data_path, pack)
    select_sql = """
        SELECT
          id,
          COALESCE(
              tags -> 'ref', tags -> 'tiger:name_base', tags -> 'name'
          ) AS name,
          tags -> 'highway' AS highway,
          linestring
        FROM osm_ways
    """
    util.run_sql(f"DROP TABLE IF EXISTS {WAYS_TABLE_NAME}", dbname=DBNAME)
    util.run_sql(
        f"""
            CREATE TABLE {WAYS_TABLE_NAME} AS
            {select_sql}
            WHERE
              tags -> 'highway' NOT IN ('footway', 'service', 'steps')
              OR (
                {PUBLIC_SQL}
                AND (
                  tags -> 'highway' = 'steps'
                  OR (
                    tags -> 'highway' = 'footway'
                    AND COALESCE(tags -> 'footway', '') NOT IN (
                      'access_aisle', 'crossing', 'traffic_island'
                    )
                    AND (tags ? 'name' OR tags -> 'surface' IN {TRAIL_SURFACES})
                  )
                )
              )
        """,
        dbname=DBNAME
    )
    # Most steps in town are between paths that aren't included, so without a trail
    # to connect to they'd look like specks
    util.run_sql(
        f"""
            DELETE FROM {WAYS_TABLE_NAME}
            WHERE highway = 'steps' AND name IS NULL AND id NOT IN (
              SELECT UNNEST(ARRAY_AGG(id) FILTER (WHERE highway = 'steps'))
              FROM (
                SELECT id, highway, (ST_DumpPoints(linestring)).geom AS geom
                FROM {WAYS_TABLE_NAME}
              ) AS points
              GROUP BY geom
              HAVING BOOL_OR(highway IN {TRAILS} AND highway != 'steps')
            )
        """,
        dbname=DBNAME
    )
    way_ids = trailhead_service_road_ids()
    util.run_sql(
        f"""
            INSERT INTO {WAYS_TABLE_NAME}
            {select_sql}
            WHERE tags -> 'highway' = 'service' AND id = ANY(%s)
        """,
        dbname=DBNAME,
        quiet=True,
        interpolations=(way_ids,)
    )


def load_natural_ways_data(data_path, pack=None):
    """Load natural ways from OSM data"""
    if not is_osm_loaded():
        load_osm_from_pbf(data_path, pack)
    util.run_sql(f"DROP TABLE IF EXISTS {NATURAL_WAYS_TABLE_NAME}", dbname=DBNAME)
    # TODO think about how to add a column to control zoom level, maybe using
    # the length of the diagonal of the bounding box
    # ROUND(ST_Length(ST_Simplify(ST_ChaikinSmoothing(linestring), 0.001)::geography)) AS length_m,
    util.run_sql(
        f"""
            CREATE TABLE {NATURAL_WAYS_TABLE_NAME} AS
            SELECT
                id,
                COALESCE(
                    tags -> 'ref', tags -> 'tiger:name_base', tags -> 'name'
                ) AS name,
                tags -> 'natural' AS "natural",
                ROUND(st_length(st_boundingdiagonal(linestring))::numeric, 2) AS diag_deg,
                ST_ChaikinSmoothing(ST_Simplify(linestring, 200), 3) AS linestring
            FROM osm_natural_ways
            WHERE
                tags -> 'natural' IS NOT NULL
                AND tags -> 'highway' IS NULL
                AND COALESCE(
                    tags -> 'ref', tags -> 'tiger:name_base', tags -> 'name'
                ) IS NOT NULL
        """,
        dbname=DBNAME
    )
    # Delete the natural lines that were intended to be polygons (or are empty)
    util.run_sql(
        f"""
            DELETE FROM {NATURAL_WAYS_TABLE_NAME}
            WHERE
                "natural" IS NOT NULL
                AND ST_StartPoint(linestring) = ST_EndPoint(linestring)
        """,
        dbname=DBNAME
    )


def load_natural_nodes_data(data_path, pack=None):
    """Load natural nodes from OSM data"""
    if not is_osm_loaded():
        load_osm_from_pbf(data_path, pack)
    util.run_sql(f"DROP TABLE IF EXISTS {NATURAL_NODES_TABLE_NAME}", dbname=DBNAME)
    util.run_sql(
        f"""
            CREATE TABLE {NATURAL_NODES_TABLE_NAME} AS
            SELECT
              id,
              COALESCE(
                  tags -> 'ref', tags -> 'tiger:name_base', tags -> 'name'
              ) AS name,
              CASE
                  WHEN tags -> 'natural' = 'volcano' THEN 'peak'
                  ELSE tags -> 'natural'
              END AS natural,
              tags -> 'ele' AS elevation_m,
              tags -> 'intermittent' AS intermittent,
              geom
            FROM osm_natural_nodes
            WHERE
              tags -> 'natural' IN ('peak', 'saddle', 'spring', 'volcano')
        """,
        dbname=DBNAME
    )

def load_place_nodes_data(data_path, pack=None):
    """Load natural nodes from OSM data"""
    if not is_osm_loaded():
        load_osm_from_pbf(data_path, pack)
    util.run_sql(f"DROP TABLE IF EXISTS {PLACE_NODES_TABLE_NAME}", dbname=DBNAME)
    util.run_sql(
        f"""
            CREATE TABLE {PLACE_NODES_TABLE_NAME} AS
            SELECT
              id,
              COALESCE(
                  name, tags -> 'name'
              ) AS name,
              tags -> 'place' AS place,
              tags -> 'population' AS population,
              geom
            FROM osm_place_nodes
        """,
        dbname=DBNAME
    )


def make_ways_pmtiles(path):
    """Export ways into the PMTiles using different zoom levels for different types"""
    if os.path.exists(path):
        os.remove(path)
    gpkg_path = f"{util.basename_for_path(path)}.gpkg"
    zooms = (
      (3, 6, ('motorway',)),
      (7, 10, ('motorway', 'primary', 'trunk')),
      (11, 12, (
          'motorway',
          'primary',
          'trunk',
          'secondary',
          'tertiary',
          'motorway_link'
      )),
      (13, 13, ())
    )
    for idx, row in enumerate(zooms):
        minzoom, maxzoom, types = row
        cmd = ["ogr2ogr"]
        if idx != 0:
            cmd += ["-update"]
        cmd += [
          gpkg_path,
          f"PG:dbname={DBNAME}",
          WAYS_TABLE_NAME,
          "-nln", f"{WAYS_TABLE_NAME}_{minzoom}_{maxzoom}"
        ]
        if len(types):
            types_list = ", ".join([f"'{t}'" for t in types])
            cmd += ["-where", f"highway IN ({types_list})"]
        util.call_cmd(cmd)
    conf = {
        f"{WAYS_TABLE_NAME}_{minzoom}_{maxzoom}": {
          "target_name": WAYS_TABLE_NAME,
          "minzoom": minzoom,
          "maxzoom": maxzoom
        } for minzoom, maxzoom, types in zooms}
    cmd = f"""
      ogr2ogr {path} {gpkg_path}
        -dsco MAX_SIZE=5000000
        -dsco MINZOOM={min([row[0] for row in zooms])}
        -dsco MAXZOOM={max([row[0] for row in zooms])}
        -dsco CONF='{json.dumps(conf)}'
    """
    # Some weirdness: if you calll subprocess.run with a list like I usually
    # do, it fails because it will pass the CONF arg like -dsco "CONF=blah"
    # and ogr2ogr does not like that. It just silently ignores that dsco.
    # Instead, I'm constructing a string version of the command and passing
    # that with shell=True so it doesn't try to do any fancy string escaping
    util.call_cmd(re.sub(r'\s+', " ", cmd).strip(), shell=True)
    os.remove(gpkg_path)


def make_context_pmtiles(path):
    """Make context pmtiles"""
    if os.path.exists(path):
        os.remove(path)
    gpkg_path = f"{util.basename_for_path(path)}.gpkg"
    tables = [
        NATURAL_NODES_TABLE_NAME,
        NATURAL_WAYS_TABLE_NAME,
        PLACE_NODES_TABLE_NAME
    ]
    cmds = [
        ["ogr2ogr", gpkg_path, f"PG:dbname={DBNAME}", table, "-nln", table]
        for table in tables
    ]
    for idx, cmd in enumerate(cmds):
        if idx > 0:
            cmd += ["-update"]
        util.call_cmd(cmd)
    conf = {
        table: {"target_name": table}
        for table in tables
    }
    cmd = f"""
      ogr2ogr {path} {gpkg_path}
        -dsco MAX_SIZE=5000000
        -dsco MINZOOM=7
        -dsco MAXZOOM=14
        -dsco CONF='{json.dumps(conf)}'
    """
    util.call_cmd(re.sub(r'\s+', " ", cmd).strip(), shell=True)
    os.remove(gpkg_path)

def make_ways(pbf_url, clean=False, pack=None, path="./ways.pmtiles"):
    r"""Make an PMTiles files for OSM ways data given an OSM PBF export URL

    Parameters
    ----------
    pbf_url : str or list of str
      The URL of a PBF export of OSM data, or a list of them to merge
    pack : dict
      Pack object
    clean : bool
      Force
    """
    # Bail if no PBF URL
    if not pbf_url or len(pbf_url) == 0:
        raise ValueError("You must specify a PBF URL")
    filename = fetch_data(pbf_url, clean=clean)
    if clean:
        con = database_connection(recreate=True)
        con.close()
    load_ways_data(filename, pack=pack)
    make_ways_pmtiles(path)
    return path


def make_context(pbf_url, clean=False, pack=None, path="./context.pmtiles"):
    """Makes an pmtiles with contextual geographic info from OSM"""
    if not pbf_url or len(pbf_url) == 0:
        raise ValueError("You must specify a PBF URL")
    filename = fetch_data(pbf_url, clean=clean)
    if clean:
        con = database_connection(recreate=True)
        con.close()
    load_natural_ways_data(filename, pack=pack)
    load_natural_nodes_data(filename, pack=pack)
    load_place_nodes_data(filename, pack=pack)
    make_context_pmtiles(path)

if __name__ == "__main__":
    PATH = make_ways(sys.argv[0])
    print(f"Created pmtiles at {PATH}")
