"""Methods for generating hydrologic data for Underfoot"""

import argparse
import io
import json
import os
import shutil
import tempfile
from collections import defaultdict
from glob import glob
from multiprocessing import Pool

import psycopg2

from database import DBNAME, SRID, make_database
from geometry import widen_bbox
from osm import fetch_data
from osm_hydrography import (
    apply_osm_network, apply_osm_sea, apply_osm_waterbodies, overture_base_path)
from osm_waterways import (
    ENHANCING_WATERWAY_KINDS, HYDROGRAPHY_WATERWAY_KINDS, OSM_BBOX_MARGIN_DEG, OSM_SOURCE,
    cite_osm, read_osm_waterways)
from sources import util
from sources.util.citations import (
    CITATIONS_TABLE_NAME, create_table as create_citations_table, load_citation_for_source)
from sources.util.water import process_nhdplus_hr_source, WATERWAYS_FLOW_FNAME
from sources.util.tiger_water import process_tiger_water_for_fips
from waterway_gaps import apply_osm_gap_fills
from waterway_names import apply_osm_names


NUM_PROCESSES = 4
WATERWAYS_TABLE_NAME = "waterways"
WATERWAYS_MASK_TABLE_NAME = "waterways_mask"
WATERBODIES_TABLE_NAME = "waterbodies"
WATERBODIES_MASK_TABLE_NAME = "waterbodies_mask"
WATERSHEDS_TABLE_NAME = "watersheds"
WATERSHEDS_MASK_TABLE_NAME = "watersheds_mask"
WATERWAYS_FLOW_TABLE_NAME = "waterways_flow"
# Attributes to include in tiles. source_id and source_id_attr stay in the
# database but not the tiles, since the app doesn't use them and, for
# waterways, a unique ID on every feature makes the tiles much bigger.
WATERWAYS_TILE_FIELDS = [
    "name",
    "source",
    "type",
    "is_natural",
    "permanence",
    "surface",
    "flow_pre",
    "flow_upstream",
]
WATERBODIES_TILE_FIELDS = [
    "name",
    "source",
    "type",
    "is_natural",
    "permanence",
]
WATERSHEDS_TILE_FIELDS = [
    "name",
    "source",
]
TILE_FIELDS = {
    WATERWAYS_TABLE_NAME: WATERWAYS_TILE_FIELDS,
    WATERBODIES_TABLE_NAME: WATERBODIES_TILE_FIELDS,
    WATERSHEDS_TABLE_NAME: WATERSHEDS_TILE_FIELDS,
}


def clean_sources(sources, debug=False):
    """Clean any cached data for specified sources"""
    for source_identifier in sources:
        path = os.path.join("sources", f"{source_identifier}.py")
        work_path = util.make_work_dir(path)
        if debug:
            util.log(f"water: removing work dir: {work_path}")
        shutil.rmtree(work_path)


def process_source(source, clean=False, cleandb=False, cleanfiles=False, debug=False):
    """Process water source"""
    if debug:
        util.log(f"water: processing source: {source}")
    # Absolute because process_nhdplus_hr_source chdirs, and pool workers
    # keep that cwd for the next source they process
    path = os.path.join(os.path.dirname(os.path.realpath(__file__)), "sources", f"{source}.py")
    work_path = util.make_work_dir(path)
    if cleanfiles:
        gpkgs_path = os.path.join(work_path, "*.gpkg")
        for file_to_delete in glob(gpkgs_path):
            util.log(f"Deleting {file_to_delete}...")
            os.remove(file_to_delete)
    if os.path.isfile(path):
        util.call_cmd(["python", path], check=True)
    elif source.startswith("nhdplus_"):
        process_nhdplus_hr_source(
          path,
          url="https://prd-tnm.s3.amazonaws.com/StagedProducts/Hydrography/NHDPlusHR/Beta/GDB/"
              f"{source.upper()}_GDB.zip",
          gdb_name=f"{source.upper()}_GDB.gdb"
        )
    elif source.startswith("tiger_water_"):
        fips_code = source.replace("tiger_water_", "")
        process_tiger_water_for_fips(
            [fips_code],
            source=path
        )
    else:
        raise ValueError(f"{source} has no file and no way to process it")
    load_citation_for_source(source)
    for layer in ["waterways", "waterbodies", "watersheds"]:
        gpkg_path = os.path.join(work_path, f"{layer}.gpkg")
        source_table_name = f"{source}_{layer}"
        if not os.path.isfile(gpkg_path):
            util.log(f"{gpkg_path} doesn't exist, skipping...")
            continue
        if cleandb:
            util.run_sql(f"DROP TABLE IF EXISTS {source_table_name}")
        try:
            num_rows = util.run_sql(
                f"SELECT COUNT(*) FROM {source_table_name}"
            )[0][0]
            if num_rows > 0 and not clean:
                util.log(
                    f"{source_table_name} exists and has data, skipping data "
                    "loading..."
                )
                # load_citation_for_source(source_identifier)
                continue
        except psycopg2.errors.UndefinedTable:
            # If the table doesn't exist we need to proceed
            pass
        # util.call_cmd(f"ogr2ogr {} {waterways_path}", shell=True, check=True)
        cmd = f"""ogr2ogr \
            -f PostgreSQL \
            PG:dbname={DBNAME} \
            {gpkg_path} \
            -nln {source_table_name} \
            -skipfailures \
            -a_srs EPSG:{SRID}
        """
        util.call_cmd(cmd, shell=True, check=True)
        if layer in ("watersheds", "waterbodies"):
            util.run_sql(f"""
                UPDATE {source_table_name}
                SET geom = ST_MakeValid(geom)
                WHERE NOT ST_IsValid(geom)
                """)
    flow_path = os.path.join(work_path, WATERWAYS_FLOW_FNAME)
    if os.path.isfile(flow_path):
        flow_table_name = f"{source}_{WATERWAYS_FLOW_TABLE_NAME}"
        util.run_sql(f"DROP TABLE IF EXISTS {flow_table_name}")
        util.run_sql(
            f"""
                CREATE TABLE {flow_table_name} (
                    source_id VARCHAR(32),
                    hydroseq BIGINT,
                    dnhydroseq BIGINT
                )
            """,
            dbname=DBNAME
        )
        util.run_sql(f"DELETE FROM {flow_table_name}")
        util.call_cmd(f"""
            psql {DBNAME} -c "\\copy {flow_table_name} FROM '{flow_path}' WITH CSV HEADER"
        """, shell=True)


def process_sources(sources, clean=False, cleandb=False, cleanfiles=False, procs=NUM_PROCESSES,
                    debug=False):
    """Process multiple sources in parallel processes"""
    # Every worker makes this table if it doesn't exist, which can fail when they do it at
    # the same time
    create_citations_table()
    with Pool(processes=procs) as pool:
        pool.starmap(
            process_source,
            [[src, clean, cleandb, cleanfiles] for src in sources])


def create_waterways_table():
    """Replace the waterways table with an empty one"""
    util.run_sql(f"DROP TABLE IF EXISTS {WATERWAYS_TABLE_NAME}", dbname=DBNAME)
    util.run_sql(
        f"""
            CREATE TABLE {WATERWAYS_TABLE_NAME} (
                id SERIAL PRIMARY KEY,
                name TEXT,
                source VARCHAR(32),
                source_id VARCHAR(32),
                source_id_attr VARCHAR(32),
                type VARCHAR(128),
                is_natural INTEGER DEFAULT 1,
                permanence VARCHAR(64),
                surface VARCHAR(64) DEFAULT 'surface',
                flow_pre INTEGER,
                flow_upstream INTEGER,
                geom geometry(MultiLineString, {SRID})
            )
        """,
        dbname=DBNAME
    )
    util.run_sql(f"""
        CREATE INDEX {WATERWAYS_TABLE_NAME}_geom_idx ON {WATERWAYS_TABLE_NAME} USING GIST(geom)
    """)


def load_waterways(sources, debug=False):
    """Load the sources' waterways into the waterways table"""
    if debug:
        util.log(f"water: loading waterways for sources: {sources}")
    for source in sources:
        source_table_name = f"{source}_waterways"
        sql = f"""
            INSERT INTO {WATERWAYS_TABLE_NAME} (
                name,
                source,
                source_id_attr,
                source_id,
                type,
                is_natural,
                permanence,
                surface,
                geom
            )
            SELECT
                max(name),
                '{source}',
                max(source_id_attr),
                source_id,
                max(type),
                max(is_natural),
                max(permanence),
                max(surface),
                ST_Collect(ST_SimplifyPreserveTopology(geom, 0.00001)) AS geom
            FROM {source_table_name}
            GROUP BY source_id
        """
        try:
            util.run_sql(sql)
        except psycopg2.errors.UndefinedTable:
            util.log(f"{source_table_name} doesn't exist, skipping...")


def create_waterbodies_table():
    """Replace the waterbodies table with an empty one"""
    util.run_sql(
        f"DROP TABLE IF EXISTS {WATERBODIES_TABLE_NAME}", dbname=DBNAME)
    util.run_sql(
        f"""
            CREATE TABLE {WATERBODIES_TABLE_NAME} (
                id SERIAL PRIMARY KEY,
                name TEXT,
                source VARCHAR(32),
                source_id VARCHAR(32),
                source_id_attr VARCHAR(32),
                type VARCHAR(128),
                is_natural INTEGER DEFAULT 1,
                permanence VARCHAR(64),
                geom geometry(MultiPolygon, {SRID})
            )
        """,
        dbname=DBNAME
    )
    util.run_sql(f"""
        CREATE INDEX {WATERBODIES_TABLE_NAME}_geom_idx ON {WATERBODIES_TABLE_NAME} USING GIST(geom)
    """)


def load_waterbodies(sources, debug=False):
    """Load the sources' waterbodies into the waterbodies table"""
    if debug:
        util.log(f"water: loading waterbodies for sources: {sources}")
    for source in sources:
        source_table_name = f"{source}_waterbodies"
        try:
            util.run_sql(f"""
                INSERT INTO {WATERBODIES_TABLE_NAME} (
                    name,
                    source,
                    source_id_attr,
                    source_id,
                    type,
                    is_natural,
                    permanence,
                    geom
                )
                SELECT
                    name,
                    '{source}',
                    source_id_attr,
                    source_id,
                    type,
                    is_natural::int,
                    permanence,
                    geom
                FROM {source_table_name}
            """)
        except psycopg2.errors.UndefinedTable:
            util.log(f"{source_table_name} doesn't exist, skipping...")


def inherit_waterbody_permanence(debug=False):
    """Give NHD's artificial paths, which it draws to carry flow through
    lakes and wide rivers without saying how often water flows along them,
    the permanence of the waterbody they run through. A path in more than one
    waterbody gets the one that has water most often."""
    if debug:
        util.log("water: giving artificial paths the permanence of their waterbodies")
    util.run_sql(f"""
        UPDATE {WATERWAYS_TABLE_NAME} w
        SET permanence = (
            SELECT b.permanence
            FROM {WATERBODIES_TABLE_NAME} b
            WHERE
                b.source = w.source
                AND b.permanence IS NOT NULL
                AND ST_Intersects(b.geom, ST_PointOnSurface(w.geom))
            ORDER BY
                CASE b.permanence
                WHEN 'perennial' THEN 0
                WHEN 'intermittent' THEN 1
                ELSE 2
                END
            LIMIT 1
        )
        WHERE w.type = 'artificial' AND w.permanence IS NULL
    """)


def create_watersheds_tables():
    """Replace the watersheds table and its mask with empty ones"""
    util.run_sql(
        f"DROP TABLE IF EXISTS \"{WATERSHEDS_TABLE_NAME}\"",
        dbname=DBNAME
    )
    util.run_sql(
        f"""
            CREATE TABLE {WATERSHEDS_TABLE_NAME} (
                id SERIAL PRIMARY KEY,
                name TEXT,
                source VARCHAR(32),
                source_id VARCHAR(32),
                source_id_attr VARCHAR(32),
                geom geometry(MULTIPOLYGON, {SRID})
            )
        """,
        dbname=DBNAME
    )
    util.run_sql(
        f"DROP TABLE IF EXISTS \"{WATERSHEDS_MASK_TABLE_NAME}\"",
        dbname=DBNAME
    )
    util.run_sql(
        f"""
            CREATE TABLE {WATERSHEDS_MASK_TABLE_NAME} (
                geom geometry(MULTIPOLYGON, {SRID})
            )
        """,
        dbname=DBNAME
    )


def load_watersheds(sources, debug=False):
    """Load the sources' watersheds into the watersheds table, each covering only what the
    ones before it don't"""
    if debug:
        util.log(f"water: loading watersheds for sources: {sources}")
    for source in sources:
        source_table_name = f"{source}_watersheds"
        num_mask_rows = util.run_sql(
            f"SELECT COUNT(*) FROM {WATERSHEDS_MASK_TABLE_NAME}"
        )[0][0]
        if num_mask_rows == 0:
            try:
                # Insert the first watersheds
                util.run_sql(f"""
                    INSERT INTO {WATERSHEDS_TABLE_NAME} (
                        name,
                        source,
                        source_id_attr,
                        source_id,
                        geom
                    )
                    SELECT
                        name,
                        '{source}',
                        source_id_attr,
                        source_id,
                        geom
                    FROM {source_table_name}
                """)
                # Build the mask
                util.initialize_masks_table(
                    WATERSHEDS_MASK_TABLE_NAME, source_table_name, buff=0.0001)
            except psycopg2.errors.UndefinedTable:
                util.log(f"{source_table_name} doesn't exist, skipping...")
                continue
        else:
            try:
                source_dump_table_name = f"{source_table_name}_dump"
                util.run_sql(f"DROP TABLE IF EXISTS {source_dump_table_name}")
                util.run_sql(f"""
                    CREATE TABLE {source_dump_table_name} AS
                    SELECT
                        name,
                        source_id_attr,
                        source_id,
                        (ST_Dump(
                            ST_Difference(
                                geom,
                                (SELECT geom FROM {WATERSHEDS_MASK_TABLE_NAME})
                            )
                        )).geom AS geom
                    FROM
                        {source_table_name}
                """)
                # Remove the polygons that are entirely within a small buffer of
                # the existing mask, i.e. the slivers that might have resulted
                # from diffing a complex coastline
                util.run_sql(f"""
                    DELETE FROM {source_dump_table_name}
                    WHERE ST_Contains(
                        (
                            SELECT st_buffer(geom, 0.01)
                            FROM {WATERSHEDS_MASK_TABLE_NAME}
                        ),
                        geom
                    )
                """)
                # Insert the massaged polygons as multipolygons
                util.run_sql(f"""
                    INSERT INTO {WATERSHEDS_TABLE_NAME} (
                        name,
                        source,
                        source_id_attr,
                        source_id,
                        geom
                    )
                    SELECT
                        name,
                        '{source}',
                        source_id_attr,
                        source_id,
                        ST_Collect(geom)
                    FROM {source_dump_table_name}
                    GROUP BY name, source_id_attr, source_id
                """)
                util.run_sql(f"DROP TABLE {source_table_name}_dump")
                # Update the mask
                util.update_masks_table(
                    WATERSHEDS_MASK_TABLE_NAME, source_table_name, buff=0.0001)
            except psycopg2.errors.UndefinedTable:
                util.log(f"{source_table_name} doesn't exist, skipping...")
                continue


def create_flow_table():
    """Replace the waterways flow table with an empty one"""
    util.run_sql(f"DROP TABLE IF EXISTS {WATERWAYS_FLOW_TABLE_NAME}", dbname=DBNAME)
    util.run_sql(
        f"""
            CREATE TABLE {WATERWAYS_FLOW_TABLE_NAME} (
                source VARCHAR(32),
                source_id VARCHAR(32),
                hydroseq BIGINT,
                dnhydroseq BIGINT
            )
        """,
        dbname=DBNAME
    )


def create_tables(debug=False):
    """Replace the tables make_water loads with empty ones"""
    if debug:
        util.log("water: creating tables")
    create_waterways_table()
    create_waterbodies_table()
    create_watersheds_tables()
    create_flow_table()


def load_flow(sources, debug=False):
    """Combine the sources' waterway flow into the waterways flow table"""
    if debug:
        util.log(f"water: loading waterway flow for sources: {sources}")
    for source in sources:
        source_table_name = f"{source}_{WATERWAYS_FLOW_TABLE_NAME}"
        # just merge in the source table and use the original source_ids
        try:
            util.run_sql(f"""
                INSERT INTO {WATERWAYS_FLOW_TABLE_NAME}
                SELECT
                    '{source}' AS source,
                    source_id,
                    hydroseq,
                    dnhydroseq
                FROM {source_table_name}
                """)
        except psycopg2.errors.UndefinedTable:
            util.log(f"{source_table_name} doesn't exist, skipping...")


def label_flow_tree(segments):
    """Label waterway segments so flow traces become simple range checks

    Takes (source_id, hydroseq, dnhydroseq) tuples, where each segment flows
    into the segment whose hydroseq matches its dnhydroseq. That's NHDPlus's
    main flow path, so it doesn't follow minor divergences like a canal
    leaving a river, and it makes every river a tree rooted at its outlet.
    Numbering each tree depth-first from its outlet gives each segment a
    pre-order number (pre), and the segments upstream of it get the next
    (upstream) numbers, so

    * segments downstream of X have pre <= X.pre <= pre + upstream
    * segments upstream of X have X.pre <= pre <= X.pre + X.upstream

    Storing the count of segments upstream instead of the last number
    upstream makes tiles smaller, since the count is small for most segments
    and vector tiles store each distinct value once per tile.

    Returns a dict of source_id => (pre, upstream)
    """
    segments = list(segments)
    source_ids_by_hydroseq = {hydroseq: source_id for source_id, hydroseq, _ in segments}
    upstream_ids = defaultdict(list)
    outlet_ids = []
    for source_id, _, dnhydroseq in segments:
        downstream_id = source_ids_by_hydroseq.get(dnhydroseq)
        if downstream_id is None:
            outlet_ids.append(source_id)
        else:
            upstream_ids[downstream_id].append(source_id)
    labels = {}
    pre = 0
    for outlet_id in outlet_ids:
        # Walk with a stack instead of recursion because big rivers can be
        # thousands of segments long
        stack = [(outlet_id, False)]
        while stack:
            source_id, visited_upstream = stack.pop()
            if visited_upstream:
                source_pre = labels[source_id][0]
                labels[source_id] = (source_pre, pre - 1 - source_pre)
                continue
            labels[source_id] = (pre, None)
            pre += 1
            stack.append((source_id, True))
            stack.extend((upstream_id, False) for upstream_id in upstream_ids[source_id])
    return labels


def label_waterways(debug=False):
    """Set flow_pre and flow_upstream on waterways (see label_flow_tree)"""
    if debug:
        util.log("water: labeling waterways flow")
    segments = util.run_sql(
        f"SELECT source_id, hydroseq, dnhydroseq FROM {WATERWAYS_FLOW_TABLE_NAME}",
        dbname=DBNAME
    )
    labels = label_flow_tree(segments)
    rows = io.StringIO("".join(
        f"{source_id}\t{pre}\t{upstream}\n" for source_id, (pre, upstream) in labels.items()
    ))
    con = psycopg2.connect(f"dbname={DBNAME}")
    with con, con.cursor() as cur:
        cur.execute("""
            CREATE TEMP TABLE flow_labels (
                source_id VARCHAR(32),
                flow_pre INTEGER,
                flow_upstream INTEGER
            )
        """)
        cur.copy_expert("COPY flow_labels FROM STDIN", rows)
        # Match on source too so an ID from a source without flow data can't
        # collide with an NHDPlusID
        cur.execute(f"""
            UPDATE {WATERWAYS_TABLE_NAME} w
            SET flow_pre = l.flow_pre, flow_upstream = l.flow_upstream
            FROM flow_labels l
                JOIN {WATERWAYS_FLOW_TABLE_NAME} f ON f.source_id = l.source_id
            WHERE w.source = f.source AND w.source_id = l.source_id
        """)
    con.close()


def make_pmtiles(sources, path="./water.pmtiles", bbox=None, geojson_path=None, debug=False):
    """Export water into am PMTiles file"""
    if debug:
        util.log(f"water: making pmtiles for sources: {sources}")
    if os.path.exists(path):
        os.remove(path)
    waterways_fields = ", ".join(WATERWAYS_TILE_FIELDS)
    waterbodies_fields = ", ".join(WATERBODIES_TILE_FIELDS)
    # Each layer's features, the zooms it shows at, and whether to clip it to
    # the pack. Don't clip the waterways, useful to see connectivity across
    # the entire watershed. The overview layers have just the perennial ways
    # and large bodies for the zooms below the detailed layers.
    layers = {
        WATERWAYS_TABLE_NAME: {
            "sql": f"SELECT {waterways_fields}, geom FROM {WATERWAYS_TABLE_NAME}",
            "minzoom": 9,
            "clip": False
        },
        WATERBODIES_TABLE_NAME: {
            "sql": f"""
                SELECT {waterbodies_fields}, geom
                FROM {WATERBODIES_TABLE_NAME}
                WHERE type IS DISTINCT FROM 'ocean/sea'
            """,
            "minzoom": 9,
            # The sea joins this layer, and shows at every zoom, since the rocks map draws
            # it under the units, which show at every zoom
            "minzoom_except": ["==", "type", "ocean/sea"]
        },
        # Pack boundaries often follow the shore, so the sea fills the pack's bbox
        # instead of stopping at its boundary, which would leave the sea between islands
        # blank. It only covers water, so land outside the boundary stays blank.
        "sea": {
            "sql": f"""
                SELECT {waterbodies_fields}, geom
                FROM {WATERBODIES_TABLE_NAME}
                WHERE type = 'ocean/sea'
            """,
            "tile_layer": WATERBODIES_TABLE_NAME,
            "clip_to_bbox": True
        },
        WATERSHEDS_TABLE_NAME: {
            "sql": f"SELECT {', '.join(WATERSHEDS_TILE_FIELDS)}, geom FROM {WATERSHEDS_TABLE_NAME}"
        },
        f"{WATERWAYS_TABLE_NAME}_overview": {
            "sql": f"""
                SELECT {waterways_fields}, geom
                FROM {WATERWAYS_TABLE_NAME}
                WHERE
                    name IS NOT NULL
                    AND is_natural = 1
                    -- Leave out waterways known to be dry some of the year
                    AND COALESCE(permanence, 'perennial') = 'perennial'
            """,
            "maxzoom": 8
        },
        f"{WATERBODIES_TABLE_NAME}_overview": {
            "sql": f"""
                SELECT {waterbodies_fields}, geom
                FROM {WATERBODIES_TABLE_NAME}
                WHERE name IS NOT NULL AND ST_Area(geom) > 0.00001
            """,
            "maxzoom": 8
        }
    }
    # Export each layer to a file in a temporary dir, since they're just an
    # intermediate step towards the PMTiles file and don't need to stick
    # around after this returns
    with tempfile.TemporaryDirectory() as tmpdir:
        feature_filter = {}
        named_layers = []
        for layer_name, layer in layers.items():
            export_path = os.path.join(tmpdir, f"{layer_name}.geojsons")
            cmd = [
                "ogr2ogr",
                "-f", "GeoJSONSeq", export_path,
                f"PG:dbname={DBNAME}",
                "-sql", layer["sql"]
            ]
            if layer.get("clip", True):
                if geojson_path and not (bbox and layer.get("clip_to_bbox")):
                    cmd += ["-clipdst", geojson_path]
                elif bbox:
                    cmd += [
                        "-clipdst",
                        str(bbox["left"]),
                        str(bbox["bottom"]),
                        str(bbox["right"]),
                        str(bbox["top"])
                    ]
            util.call_cmd(cmd, check=True)
            # tippecanoe merges files given the same layer name into one layer
            tile_layer = layer.get("tile_layer", layer_name)
            named_layers.append(f"--named-layer={tile_layer}:{export_path}")
            if "minzoom" in layer:
                zoom_filter = [">=", "$zoom", layer["minzoom"]]
                if "minzoom_except" in layer:
                    zoom_filter = ["any", layer["minzoom_except"], zoom_filter]
                feature_filter[tile_layer] = zoom_filter
            if "maxzoom" in layer:
                feature_filter[tile_layer] = ["<=", "$zoom", layer["maxzoom"]]
        # Tile with tippecanoe, which clips each zoom's tiles out of the zoom
        # below instead of clipping every feature to every tile it touches,
        # like GDAL's MVT driver
        util.call_cmd([
            "tippecanoe",
            f"--output={path}",
            "--force",
            "--minimum-zoom=7",
            "--maximum-zoom=14",
            # tippecanoe has no zoom range per layer, so filter by zoom
            f"--feature-filter={json.dumps(feature_filter)}",
            # Watersheds cover the pack like rock units, so simplify their
            # shared borders the same way on both sides
            "--detect-shared-borders",
            "--read-parallel",
            "--no-progress-indicator",
            *named_layers
        ], check=True)
    sources_sql = ",".join([f"'{s}'" for s in sources])
    util.add_table_from_query_to_pmtiles(
        table_name=CITATIONS_TABLE_NAME,
        dbname=DBNAME,
        query=f"""
            SELECT * FROM {CITATIONS_TABLE_NAME}
            WHERE source IN ({sources_sql})
        """,
        pmtiles_path=path)
    return path

def make_water(
        sources, clean=False, cleandb=False, cleanfiles=False, bbox=None,
        path="./water.pmtiles", procs=NUM_PROCESSES, debug=False, geojson_path=None,
        osm_pbf_url=None, osm_hydrography=False):
    """Process and load all water sources and write them to a PMTiles file

    If osm_pbf_url is given, waterways within bbox take their names from the OSM
    waterways that run along them (see waterway_names.py), replacing the sources' names,
    and waterways that end short of where they go continue along OSM waterways (see
    waterway_gaps.py).

    The sources don't map the open sea, so if bbox is given, the sea within it comes from
    the water polygons made from OSM's coastline (see osm_hydrography.py).

    If osm_hydrography is also true, the hydrography (the waterways, their flow, and the
    waterbodies) comes from OSM, with the sea from the water polygons made from its
    coastline (see osm_hydrography.py), and the sources only provide watersheds.
    """
    if osm_hydrography and not osm_pbf_url:
        raise ValueError("Taking hydrography from OSM needs osm_pbf_url")
    if debug:
        util.log("water: making database")
    make_database()
    if clean:
        clean_sources(sources, debug=debug)
    # Cleaning the work dirs without dropping the per-source tables would leave
    # process_source skipping the reload because the old rows are still there
    process_sources(
        sources, cleandb=(clean or cleandb), cleanfiles=cleanfiles, procs=procs, debug=debug)
    create_tables(debug=debug)
    load_watersheds(sources, debug=debug)
    sea_count = 0
    if osm_hydrography:
        pbf_path = fetch_data(osm_pbf_url)
        osm_ways = read_osm_waterways(
            pbf_path, widen_bbox(bbox, OSM_BBOX_MARGIN_DEG), kinds=HYDROGRAPHY_WATERWAY_KINDS)
        # OSM's lakes line up with its waterways, since they're mapped together
        apply_osm_waterbodies(pbf_path, overture_base_path(), bbox, debug=debug)
        apply_osm_network(osm_ways, bbox, debug=debug)
    else:
        load_waterways(sources, debug=debug)
        load_waterbodies(sources, debug=debug)
        inherit_waterbody_permanence(debug=debug)
        # Before the gap fills, so creeks that NHD stops short of the shore can reach it
        if bbox:
            sea_count = apply_osm_sea(overture_base_path(), bbox, debug=debug)
        load_flow(sources, debug=debug)
        if osm_pbf_url:
            osm_ways = read_osm_waterways(
                fetch_data(osm_pbf_url), widen_bbox(bbox, OSM_BBOX_MARGIN_DEG),
                kinds=ENHANCING_WATERWAY_KINDS)
            apply_osm_names(osm_ways, bbox, debug=debug)
            apply_osm_gap_fills(osm_ways, bbox, debug=debug)
    if osm_pbf_url or sea_count:
        # Cite OSM for the water and names it provided
        cite_osm()
        sources = sources + [OSM_SOURCE]
    label_waterways(debug=debug)
    return make_pmtiles(sources, path=path, bbox=bbox, geojson_path=geojson_path, debug=debug)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Make an PMTiles of hydrological data from given source(s)"
    )
    parser.add_argument("source", type=str, nargs="+", help="Source(s)")
    parser.add_argument(
        "--clean",
        action="store_true",
        help="""
            Clean all cached data before running, include downloads, files, and
            database tables
        """
    )
    parser.add_argument(
        "--cleandb",
        action="store_true",
        help="Just clean the database before running"
    )
    parser.add_argument(
        "--cleanfiles",
        action="store_true",
        help="Just clean the files extracted from the download"
    )
    parser.add_argument(
        "--debug",
        action="store_true",
        help="Print debug statements")
    args = parser.parse_args()
    util.log(f"cleandb: {args.cleandb}")
    make_water(
        args.source,
        clean=args.clean,
        cleandb=args.cleandb,
        cleanfiles=args.cleanfiles,
        debug=args.debug)
