"""Tests for taking hydrography (waterways, their flow, and waterbodies) from
OpenStreetMap alone."""

import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import duckdb
import osmium
import pytest
import requests
from shapely.geometry import Point, Polygon, box as shapely_box

import osm_hydrography
import water
from osm_hydrography import build_network, link_lakes, read_osm_waterbodies
from tests.test_waterway_names import lonlat

OVERTURE_PATH = "s3://overturemaps-us-west-2/release/2026-10-21.0/theme=base"


def osm_way(way_id, refs, points_m, name=None, waterway="stream", **tags):
    return {"id": way_id, "name": name, "waterway": waterway,
            "intermittent": tags.get("intermittent"), "tunnel": tags.get("tunnel"),
            "refs": refs, "coords": lonlat(*points_m)}


def by_id(network):
    return {w["source_id"]: w for w in network}


def flows_into(network, source_id):
    """source_id of the waterway source_id flows into, or None"""
    waterways = by_id(network)
    by_hydroseq = {w["hydroseq"]: w["source_id"] for w in network}
    return by_hydroseq.get(waterways[source_id]["dnhydroseq"])


def box(left, bottom, right, top):
    return Polygon(lonlat((left, bottom), (right, bottom), (right, top), (left, top)))


def test_ways_are_split_where_other_ways_join_them():
    network = build_network([
        osm_way(1, [1, 2, 3], [(0, 0), (0, 100), (0, 200)]),
        osm_way(2, [4, 2], [(100, 100), (0, 100)]),
    ])

    assert sorted(by_id(network)) == ["1-1", "1-2", "2-1"]
    assert by_id(network)["1-1"]["coords"] == lonlat((0, 0), (0, 100))
    assert flows_into(network, "1-1") == "1-2"
    assert flows_into(network, "2-1") == "1-2"
    assert flows_into(network, "1-2") is None
    assert by_id(network)["1-2"]["dnhydroseq"] == 0


def test_flow_continues_along_the_same_way_where_it_forks():
    network = build_network([
        osm_way(1, [1, 2, 3], [(0, 0), (0, 100), (100, 150)]),
        osm_way(2, [2, 4], [(0, 100), (0, 200)]),
    ])

    assert flows_into(network, "1-1") == "1-2"


def test_flow_continues_along_the_same_name_where_it_forks():
    network = build_network([
        osm_way(1, [1, 2], [(0, 0), (0, 100)], name="Baden Creek"),
        osm_way(2, [2, 3], [(0, 100), (100, 200)], name="Baden Creek"),
        osm_way(3, [2, 4], [(0, 100), (0, 200)]),
    ])

    assert flows_into(network, "1-1") == "2-1"


def test_flow_prefers_streams_to_canals_where_it_forks():
    network = build_network([
        osm_way(1, [1, 2], [(0, 0), (0, 100)]),
        osm_way(2, [2, 3], [(0, 100), (0, 200)], waterway="canal"),
        osm_way(3, [2, 4], [(0, 100), (100, 200)]),
    ])

    assert flows_into(network, "1-1") == "3-1"


def test_flow_prefers_the_straightest_way_where_it_forks():
    network = build_network([
        osm_way(1, [1, 2], [(0, 0), (0, 100)]),
        osm_way(2, [2, 3], [(0, 100), (100, 100)]),
        osm_way(3, [2, 4], [(0, 100), (10, 200)]),
    ])

    assert flows_into(network, "1-1") == "3-1"


def test_flow_around_a_loop_still_reaches_an_outlet():
    """Like a ring of ditches with another running into it, which would otherwise go
    around forever, leaving the ring and everything upstream of it without flow labels"""
    network = build_network([
        osm_way(1, [1, 2, 3, 4, 1], [(0, 0), (100, 0), (100, 100), (0, 100), (0, 0)],
                waterway="ditch"),
        osm_way(2, [5, 3], [(200, 200), (100, 100)], waterway="ditch"),
    ])

    labels = water.label_flow_tree(
        (w["source_id"], w["hydroseq"], w["dnhydroseq"]) for w in network)

    assert sorted(labels) == ["1-1", "1-2", "2-1"]


def test_osm_tags_map_to_waterway_attributes():
    network = by_id(build_network([
        osm_way(1, [1, 2], [(0, 0), (0, 100)], name="Big River", waterway="river"),
        osm_way(2, [3, 4], [(0, 0), (0, 100)], waterway="ditch", intermittent="yes"),
        osm_way(3, [5, 6], [(0, 0), (0, 100)], tunnel="culvert", intermittent="no"),
        osm_way(4, [7, 8], [(0, 0), (0, 100)], waterway="drain"),
    ]))

    assert {k: network["1-1"][k] for k in ("name", "type", "is_natural", "permanence",
                                           "surface")} == {
        "name": "Big River", "type": "stream", "is_natural": 1, "permanence": None,
        "surface": "surface"}
    assert (network["2-1"]["type"], network["2-1"]["is_natural"],
            network["2-1"]["permanence"]) == ("canal/ditch", 0, "intermittent")
    assert (network["3-1"]["type"], network["3-1"]["is_natural"],
            network["3-1"]["surface"], network["3-1"]["permanence"]) == (
        "stream", 0, "underground", "perennial")
    assert network["4-1"]["type"] == "canal/ditch"


LAKE = ("reservoir", box(-200, 300, 200, 700))


def test_streams_into_a_lake_flow_into_its_outflow():
    network = build_network([
        osm_way(1, [1, 2], [(0, 0), (0, 290)]),
        osm_way(2, [3, 4], [(0, 710), (0, 1000)]),
    ])

    link_lakes(network, [LAKE])

    assert flows_into(network, "1-1") == "2-1"


def test_streams_into_a_lake_flow_into_its_outflow_in_a_large_network():
    """Splitting ways where many tributaries join, far from the lake, mustn't change how
    the lake lines up with the waterways"""
    main = [(5000, 100000 + i * 100) for i in range(50)]
    tributaries = [
        osm_way(100 + i, [200 + i, 300 + i], [(5100, point[1]), point])
        for i, point in enumerate(main[1:-1], 1)
    ]
    network = build_network([
        osm_way(1, [1, 2], [(0, 0), (0, 290)]),
        osm_way(2, [3, 4], [(0, 710), (0, 1000)]),
        osm_way(3, [300 + i for i in range(len(main))], main),
        *tributaries,
    ])

    link_lakes(network, [LAKE])

    assert flows_into(network, "1-1") == "2-1"


def test_lake_without_an_outflow_is_where_streams_end():
    network = build_network([osm_way(1, [1, 2], [(0, 0), (0, 290)])])

    link_lakes(network, [LAKE])

    assert by_id(network)["1-1"]["dnhydroseq"] == 0


def test_lake_outflow_prefers_streams_to_canals():
    network = build_network([
        osm_way(1, [1, 2], [(0, 0), (0, 290)]),
        osm_way(2, [3, 4], [(-100, 710), (-100, 1000)], waterway="canal"),
        osm_way(3, [5, 6], [(100, 710), (100, 1000)]),
    ])

    link_lakes(network, [LAKE])

    assert flows_into(network, "1-1") == "3-1"


def test_lake_outflow_prefers_one_that_reaches_water_to_a_dead_end():
    """Like a dam's outlet works rather than a longer tunnel that ends at its portal"""
    marsh = ("swamp/marsh", box(50, 820, 150, 900))
    network = build_network([
        osm_way(1, [1, 2], [(0, 0), (0, 290)]),
        osm_way(2, [3, 4], [(-100, 710), (-100, 2000)]),
        osm_way(3, [5, 6], [(100, 710), (100, 800)]),
    ])

    link_lakes(network, [LAKE, marsh])

    assert flows_into(network, "1-1") == "3-1"


def test_lake_outflow_can_start_closer_to_a_pond_beside_the_lake():
    """Like a creek leaving a dam from a pond at its intake"""
    pond = ("lake/pond", box(80, 705, 120, 740))
    network = build_network([
        osm_way(1, [1, 2], [(0, 0), (0, 290)]),
        osm_way(2, [3, 4], [(-100, 710), (-100, 1000)], waterway="canal"),
        osm_way(3, [5, 6], [(100, 710), (100, 1000)]),
    ])

    link_lakes(network, [LAKE, pond])

    assert flows_into(network, "1-1") == "3-1"


def test_streams_into_a_lake_drawn_twice_flow_into_the_outflow_of_either_drawing():
    """Like a lake in both NHD and OSM, where the stream ends nearer one drawing and the
    outflow starts at the other"""
    nhd_lake = ("lake/pond", box(-200, 300, 200, 700))
    osm_lake = ("lake/pond", box(-200, 320, 200, 760))
    network = build_network([
        osm_way(1, [1, 2], [(0, 0), (0, 295)]),
        osm_way(2, [3, 4], [(0, 760), (0, 1000)]),
    ])

    link_lakes(network, [nhd_lake, osm_lake])

    assert flows_into(network, "1-1") == "2-1"


def test_lake_outflow_that_leaves_the_bbox_is_not_a_dead_end():
    """Its ways continue beyond the OSM waterways we read"""
    [(left, bottom), (right, top)] = lonlat((-5000, -5000), (200, 5000))
    network = build_network([
        osm_way(1, [1, 2], [(0, 0), (0, 290)]),
        osm_way(2, [3, 4], [(-100, 710), (-100, 1000)]),
        osm_way(3, [5, 6], [(100, 710), (250, 760)]),
    ])

    link_lakes(network, [LAKE],
               bbox={"left": left, "bottom": bottom, "right": right, "top": top})

    assert flows_into(network, "1-1") == "3-1"


def test_lake_outflow_prefers_the_name_of_the_stream_flowing_in():
    network = build_network([
        osm_way(1, [1, 2], [(0, 0), (0, 290)], name="Coyote Creek"),
        osm_way(2, [3, 4], [(-100, 710), (-100, 2000)]),
        osm_way(3, [5, 6], [(100, 710), (100, 1000)], name="coyote creek"),
    ])

    link_lakes(network, [LAKE])

    assert flows_into(network, "1-1") == "3-1"


def test_lake_outflow_prefers_the_longest_way_downstream():
    network = build_network([
        osm_way(1, [1, 2], [(0, 0), (0, 290)]),
        osm_way(2, [3, 4], [(-100, 710), (-100, 1000)]),
        osm_way(3, [5, 6], [(100, 710), (100, 800)]),
        osm_way(4, [6, 7], [(100, 800), (100, 2000)]),
    ])

    link_lakes(network, [LAKE])

    assert flows_into(network, "1-1") == "3-1"


def test_stream_ending_at_a_lake_is_not_its_outflow_even_if_it_starts_near_it():
    """Like a creek whose last piece starts at a junction near the shore"""
    network = build_network([
        osm_way(1, [1, 2], [(0, 0), (0, 290)]),
        osm_way(2, [5, 6], [(300, 100), (100, 260)]),
        osm_way(3, [6, 7], [(100, 260), (100, 290)]),
        osm_way(4, [8, 9], [(0, 710), (0, 1000)], waterway="canal"),
    ])

    link_lakes(network, [LAKE])

    assert flows_into(network, "1-1") == "4-1"


def test_streams_into_a_bay_do_not_flow_into_sloughs_leaving_it():
    bay = ("lake/pond", box(-5000, 300, 5000, 5000))
    network = build_network([
        osm_way(1, [1, 2], [(0, 0), (0, 290)]),
        osm_way(2, [3, 4], [(1000, 290), (1000, 0)]),
    ])

    link_lakes(network, [bay])

    assert by_id(network)["1-1"]["dnhydroseq"] == 0


def test_lake_outflow_that_flows_back_into_the_lake_is_not_linked():
    network = build_network([
        osm_way(1, [1, 2], [(0, 0), (0, 290)]),
        osm_way(2, [3, 1], [(0, 710), (400, 710), (400, 0), (0, 0)]),
    ])

    link_lakes(network, [LAKE])

    assert by_id(network)["1-1"]["dnhydroseq"] == 0


def square(nodes, first_id, left, bottom, size):
    """Node IDs of a closed square way, adding the nodes"""
    ids = list(range(first_id, first_id + 4))
    corners = [(left, bottom), (left + size, bottom), (left + size, bottom + size),
               (left, bottom + size)]
    nodes.update(zip(ids, corners))
    return ids + ids[:1]


@pytest.mark.parametrize("tags, expected", [
    ({"natural": "water"}, ("lake/pond", 1, None)),
    ({"natural": "water", "water": "pond", "intermittent": "yes"},
     ("lake/pond", 1, "intermittent")),
    ({"natural": "water", "water": "lake", "seasonal": "yes"}, ("lake/pond", 1, "intermittent")),
    ({"natural": "water", "water": "lake", "intermittent": "no"}, ("lake/pond", 1, "perennial")),
    ({"natural": "water", "water": "reservoir"}, ("reservoir", 0, None)),
    ({"landuse": "reservoir"}, ("reservoir", 0, None)),
    ({"natural": "water", "water": "basin"}, ("storage", 0, None)),
    ({"landuse": "basin"}, ("storage", 0, None)),
    ({"natural": "water", "water": "wastewater"}, ("treatment", 0, None)),
    ({"natural": "water", "water": "salt_pond"}, ("evaporator", 0, None)),
    ({"natural": "water", "water": "river"}, ("stream/river", 1, None)),
    ({"natural": "water", "water": "stream"}, ("stream/river", 1, None)),
    ({"natural": "water", "water": "canal"}, ("canal/ditch", 0, None)),
    ({"natural": "wetland"}, ("swamp/marsh", 1, None)),
    ({"natural": "wetland", "wetland": "saltmarsh"}, ("swamp/marsh", 1, None)),
    ({"natural": "wetland", "wetland": "tidalflat"}, ("foreshore", 1, None)),
    ({"natural": "wetland", "wetland": "wet_meadow"}, None),
    ({"natural": "water", "water": "fountain"}, None),
    ({"natural": "water", "water": "reflecting_pool"}, None),
    ({"natural": "water", "water": "pool"}, None),
    # The sea made from OSM's coastline covers bays
    ({"natural": "bay"}, None),
    ({"landuse": "residential"}, None),
])
def test_osm_waterbody_attributes(tags, expected):
    attributes = osm_hydrography.osm_waterbody_attributes(tags)
    if expected is None:
        assert attributes is None
    else:
        assert (attributes["type"], attributes["is_natural"], attributes["permanence"]) == \
            expected


def test_read_osm_waterbodies_returns_water_areas_inside_the_bbox(tmp_path):
    nodes = {}
    ways = {
        1: ({"natural": "water", "name": "Kent Lake"}, square(nodes, 10, -122.0, 37.9, 0.01)),
        2: ({"landuse": "residential"}, square(nodes, 20, -121.98, 37.9, 0.01)),
        3: ({"natural": "water"}, square(nodes, 30, -100.0, 40.0, 0.01)),
        # Outer ring of a multipolygon
        4: ({}, square(nodes, 40, -121.96, 37.9, 0.01)),
    }
    pbf = tmp_path / "test.osm.pbf"
    with osmium.SimpleWriter(str(pbf)) as writer:
        for node_id, location in nodes.items():
            writer.add_node(osmium.osm.mutable.Node(id=node_id, location=location))
        for way_id, (tags, node_ids) in ways.items():
            writer.add_way(osmium.osm.mutable.Way(id=way_id, nodes=node_ids, tags=tags))
        writer.add_relation(osmium.osm.mutable.Relation(
            id=1, members=[("w", 4, "outer")],
            tags={"type": "multipolygon", "natural": "water", "water": "river"}))
    bbox = {"left": -122.1, "bottom": 37.8, "right": -121.9, "top": 38.0}

    waterbodies = {(w["source_id_attr"], w["source_id"]): w
                   for w in read_osm_waterbodies(str(pbf), bbox)}

    assert set(waterbodies) == {("OSM way", "1"), ("OSM relation", "1")}
    lake = waterbodies[("OSM way", "1")]
    assert (lake["name"], lake["type"]) == ("Kent Lake", "lake/pond")
    assert lake["geom"].contains(Point(-121.995, 37.905))
    river = waterbodies[("OSM relation", "1")]
    assert (river["name"], river["type"]) == (None, "stream/river")
    assert river["geom"].contains(Point(-121.955, 37.905))


def test_apply_osm_network_writes_the_linked_network(monkeypatch):
    ways = [
        osm_way(1, [1, 2], [(0, 0), (0, 290)]),
        osm_way(2, [3, 4], [(0, 710), (0, 1000)]),
    ]
    bbox = {"left": -122.1, "bottom": 37.8, "right": -121.9, "top": 38.0}
    read, written = [], []
    monkeypatch.setattr(
        osm_hydrography, "read_waterbodies", lambda b: read.append(b) or [LAKE])
    monkeypatch.setattr(osm_hydrography, "write_network", written.append)

    count = osm_hydrography.apply_osm_network(ways, bbox)

    assert count == 2
    [network] = written
    assert flows_into(network, "1-1") == "2-1"
    assert read == [osm_hydrography.widen_bbox(bbox, osm_hydrography.OSM_BBOX_MARGIN_DEG)]


def test_read_osm_waterbodies_skips_areas_too_broken_to_build(tmp_path):
    """Like a lake relation whose outer ring someone left open"""
    nodes = {}
    lake = square(nodes, 10, -122.0, 37.9, 0.01)
    open_ring = square(nodes, 20, -121.98, 37.9, 0.01)[:-1]
    pbf = tmp_path / "test.osm.pbf"
    with osmium.SimpleWriter(str(pbf)) as writer:
        for node_id, location in nodes.items():
            writer.add_node(osmium.osm.mutable.Node(id=node_id, location=location))
        writer.add_way(osmium.osm.mutable.Way(id=1, nodes=lake, tags={"natural": "water"}))
        writer.add_way(osmium.osm.mutable.Way(id=2, nodes=open_ring, tags={}))
        writer.add_relation(osmium.osm.mutable.Relation(
            id=1, members=[("w", 2, "outer")],
            tags={"type": "multipolygon", "natural": "water"}))
    bbox = {"left": -122.1, "bottom": 37.8, "right": -121.9, "top": 38.0}

    waterbodies = read_osm_waterbodies(str(pbf), bbox)

    assert [(w["source_id_attr"], w["source_id"]) for w in waterbodies] == [("OSM way", "1")]


def overture_base(tmp_path, water=(), land=()):
    """Path like overture_base_path()'s to GeoParquet files like Overture's base theme, with
    water and land features as (subtype, class, polygon)"""
    con = duckdb.connect()
    for kind, features in (("water", water), ("land", land)):
        (tmp_path / f"type={kind}").mkdir()
        con.execute("""
            CREATE OR REPLACE TABLE features (
                subtype VARCHAR, class VARCHAR,
                bbox STRUCT(xmin DOUBLE, xmax DOUBLE, ymin DOUBLE, ymax DOUBLE),
                geometry BLOB)
        """)
        for subtype, klass, polygon in features:
            left, bottom, right, top = polygon.bounds
            con.execute(
                """
                    INSERT INTO features
                    VALUES (?, ?, {'xmin': ?, 'xmax': ?, 'ymin': ?, 'ymax': ?}, ?)
                """,
                [subtype, klass, left, right, bottom, top, polygon.wkb])
        con.execute(f"COPY features TO '{tmp_path}/type={kind}/part-0.parquet' (FORMAT parquet)")
    con.close()
    return str(tmp_path)


def test_read_osm_sea_clips_overtures_ocean_to_the_bbox(tmp_path):
    overture_path = overture_base(tmp_path, water=[
        ("ocean", "ocean", shapely_box(-122.3, 37.7, -122.0, 37.9)),
        ("ocean", "ocean", shapely_box(-100.0, 40.0, -99.0, 41.0)),
    ])
    bbox = {"left": -122.1, "bottom": 37.8, "right": -121.9, "top": 38.0}

    [sea] = osm_hydrography.read_osm_sea(overture_path, bbox)

    assert (sea["type"], sea["name"], sea["is_natural"]) == ("ocean/sea", None, 1)
    assert sea["geom"].equals(shapely_box(-122.1, 37.8, -122.0, 37.9))


def test_read_osm_sea_leaves_out_overtures_other_water(tmp_path):
    """Lakes and the bays Overture names over the sea come from elsewhere or not at all"""
    overture_path = overture_base(tmp_path, water=[
        ("lake", "lake", shapely_box(-122.05, 37.85, -122.0, 37.9)),
        ("physical", "bay", shapely_box(-122.1, 37.8, -121.9, 38.0)),
    ])
    bbox = {"left": -122.1, "bottom": 37.8, "right": -121.9, "top": 38.0}

    assert osm_hydrography.read_osm_sea(overture_path, bbox) == []


def test_read_osm_sea_leaves_out_where_water_only_touches_the_bbox(tmp_path):
    """Clipping water that also runs along the bbox's edge outside it adds that edge as a
    line, which the waterbodies table can't hold"""
    bbox = {"left": -122.1, "bottom": 37.8, "right": -121.9, "top": 38.0}
    touching = shapely_box(-122.0, 37.85, -121.8, 38.1).union(
        shapely_box(-122.05, 38.0, -122.0, 38.1))

    [sea] = osm_hydrography.read_osm_sea(
        overture_base(tmp_path, water=[("ocean", "ocean", touching)]), bbox)

    assert sea["geom"].geom_type in ("Polygon", "MultiPolygon")
    assert sea["geom"].equals(shapely_box(-122.0, 37.85, -121.9, 38.0))


def test_read_osm_sea_takes_out_islands_overtures_ocean_covers(tmp_path):
    """Overture's ocean in the 2026-10-21.0 release covers Southeast Farallon Island, which
    its land has as an island"""
    island = shapely_box(-122.06, 37.86, -122.04, 37.88)
    overture_path = overture_base(
        tmp_path,
        water=[("ocean", "ocean", shapely_box(-122.1, 37.8, -122.0, 37.9))],
        land=[("land", "island", island),
              ("land", "islet", shapely_box(-122.02, 37.82, -122.01, 37.83)),
              ("tree", "tree", shapely_box(-122.09, 37.81, -122.08, 37.82))])
    bbox = {"left": -122.1, "bottom": 37.8, "right": -121.9, "top": 38.0}

    [sea] = osm_hydrography.read_osm_sea(overture_path, bbox)

    expected = shapely_box(-122.1, 37.8, -122.0, 37.9).difference(island).difference(
        shapely_box(-122.02, 37.82, -122.01, 37.83))
    assert sea["geom"].equals(expected)


@pytest.fixture(name="overture_catalog")
def fixture_overture_catalog(monkeypatch):
    """Serves Overture's catalog locally. Returns a list of statuses to answer the next
    requests with, before it starts answering with the catalog."""
    statuses = []

    class Handler(BaseHTTPRequestHandler):
        """Answers with the next status, or the catalog when there are none left"""
        def do_GET(self):  # pylint: disable=invalid-name
            status = statuses.pop(0) if statuses else 200
            body = b'{"latest": "2026-10-21.0"}' if status == 200 else b""
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            if status != 200:
                self.send_header("Retry-After", "3600")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):  # pylint: disable=arguments-differ
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setattr(
        osm_hydrography, "OVERTURE_CATALOG_URL",
        f"http://127.0.0.1:{server.server_port}/catalog.json")
    monkeypatch.setattr(
        osm_hydrography, "OVERTURE_CATALOG_RETRY",
        osm_hydrography.OVERTURE_CATALOG_RETRY.new(backoff_factor=0, backoff_jitter=0))
    yield statuses
    server.shutdown()
    server.server_close()


def test_overture_base_path_is_in_the_latest_release(overture_catalog):
    """Overture only keeps a few months of releases"""
    assert not overture_catalog
    assert osm_hydrography.overture_base_path() == \
        "s3://overturemaps-us-west-2/release/2026-10-21.0/theme=base"


def test_overture_base_path_tries_again_when_rate_limited(overture_catalog):
    """Water failed to build for us-sc, us-sd, us-wa, and us-wy when the catalog answered
    with 429 Too Many Requests while every pack was being built"""
    overture_catalog.extend([429, 429, 503])

    assert osm_hydrography.overture_base_path() == \
        "s3://overturemaps-us-west-2/release/2026-10-21.0/theme=base"


def test_overture_base_path_does_not_wait_as_long_as_retry_after_says(
        monkeypatch, overture_catalog):
    """A build that waited an hour for each try could reach CI's 6-hour limit"""
    sleeps = []
    monkeypatch.setattr("time.sleep", sleeps.append)
    overture_catalog.extend([429, 429, 503])

    osm_hydrography.overture_base_path()

    assert sum(sleeps) < 60


def test_overture_base_path_gives_up_eventually(overture_catalog):
    overture_catalog.extend([429] * 50)

    with pytest.raises(requests.exceptions.RequestException):
        osm_hydrography.overture_base_path()


def test_apply_osm_waterbodies_adds_water_areas_and_sea_where_the_ways_were_read(monkeypatch):
    bbox = {"left": -122.1, "bottom": 37.8, "right": -121.9, "top": 38.0}
    waterbodies = [{"source_id": "1"}, {"source_id": "2"}]
    sea = [{"source_id": None}]
    read, written = [], []
    monkeypatch.setattr(
        osm_hydrography, "read_osm_waterbodies",
        lambda pbf_path, b: read.append((pbf_path, b)) or waterbodies)
    monkeypatch.setattr(
        osm_hydrography, "read_osm_sea",
        lambda overture_path, b: read.append((overture_path, b)) or sea)
    monkeypatch.setattr(osm_hydrography, "write_waterbodies", written.append)

    count = osm_hydrography.apply_osm_waterbodies("x.osm.pbf", OVERTURE_PATH, bbox)

    assert count == 3
    assert written == [waterbodies + sea]
    read_bbox = osm_hydrography.widen_bbox(bbox, osm_hydrography.OSM_BBOX_MARGIN_DEG)
    assert read == [("x.osm.pbf", read_bbox), (OVERTURE_PATH, read_bbox)]


def test_apply_osm_sea_adds_the_sea_in_the_bbox(monkeypatch):
    bbox = {"left": -122.1, "bottom": 37.8, "right": -121.9, "top": 38.0}
    sea = [{"source_id": None}]
    read, written = [], []
    monkeypatch.setattr(
        osm_hydrography, "read_osm_sea",
        lambda overture_path, b: read.append((overture_path, b)) or sea)
    monkeypatch.setattr(osm_hydrography, "write_waterbodies", written.append)

    count = osm_hydrography.apply_osm_sea(OVERTURE_PATH, bbox)

    assert count == 1
    assert written == [sea]
    assert read == [(OVERTURE_PATH, bbox)]


def test_apply_osm_sea_writes_nothing_inland(monkeypatch):
    bbox = {"left": -106.1, "bottom": 35.0, "right": -105.9, "top": 35.2}
    written = []
    monkeypatch.setattr(osm_hydrography, "read_osm_sea", lambda overture_path, b: [])
    monkeypatch.setattr(osm_hydrography, "write_waterbodies", written.append)

    assert osm_hydrography.apply_osm_sea(OVERTURE_PATH, bbox) == 0
    assert not written


def test_apply_osm_network_knows_outflows_leaving_the_ways_it_read_go_somewhere(monkeypatch):
    ways = [
        osm_way(1, [1, 2], [(0, 0), (0, 290)]),
        osm_way(2, [3, 4], [(-100, 710), (-100, 1000)]),
        osm_way(3, [5, 6], [(100, 710), (250, 760)]),
    ]
    # Widened to where the ways were read from, the bbox's right edge is at x = 200
    [(edge, _)] = lonlat((200, 0))
    bbox = {"left": -122.1, "bottom": 37.8, "right": edge - osm_hydrography.OSM_BBOX_MARGIN_DEG,
            "top": 38.0}
    written = []
    monkeypatch.setattr(osm_hydrography, "read_waterbodies", lambda b: [LAKE])
    monkeypatch.setattr(osm_hydrography, "write_network", written.append)

    osm_hydrography.apply_osm_network(ways, bbox)

    [network] = written
    assert flows_into(network, "1-1") == "3-1"
