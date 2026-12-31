# pylint: disable=missing-function-docstring
"""Tests for rocks.py against a real PostGIS database"""

import os
import uuid

import psycopg2
import pytest

import rocks
from database import DBNAME
from sources import util
from sources.util.rocks import METADATA_COLUMN_NAMES


@pytest.fixture(name="table_name")
def fixture_table_name():
    try:
        psycopg2.connect(f"dbname={DBNAME}").close()
    except psycopg2.OperationalError:
        pytest.skip("needs a PostGIS database")
    name = f"test_overlaps_{uuid.uuid4().hex[:8]}"
    columns = ", ".join(f"{col} text" for col in METADATA_COLUMN_NAMES)
    util.run_sql(f"CREATE TABLE {name} ({columns}, geom geometry(MultiPolygon, 4326))")
    yield name
    for prefix in ["", "temp_", "dumped_", "pieces_"]:
        util.run_sql(f"DROP TABLE IF EXISTS {prefix}{name}")


def insert_unit(table_name, code, geom_sql):
    util.run_sql(
        f"INSERT INTO {table_name} (code, geom) VALUES (%s, ST_Multi({geom_sql}))",
        interpolations=(code,)
    )


def areas(table_name):
    return dict(util.run_sql(f"SELECT code, ST_Area(geom) FROM {table_name}"))


def test_remove_polygon_overlaps_cuts_smaller_unit_out_of_larger(table_name):
    insert_unit(table_name, "big", "ST_MakeEnvelope(0, 0, 2, 2, 4326)")
    insert_unit(table_name, "small", "ST_MakeEnvelope(1, 1, 1.5, 1.5, 4326)")
    rocks.remove_polygon_overlaps(table_name)
    result = areas(table_name)
    assert result["big"] == pytest.approx(3.75)
    assert result["small"] == pytest.approx(0.25)


def test_remove_polygon_overlaps_leaves_adjacent_units_alone(table_name):
    insert_unit(table_name, "left", "ST_MakeEnvelope(0, 0, 1, 1, 4326)")
    insert_unit(table_name, "right", "ST_MakeEnvelope(1, 0, 3, 1, 4326)")
    rocks.remove_polygon_overlaps(table_name)
    result = areas(table_name)
    assert result["left"] == pytest.approx(1)
    assert result["right"] == pytest.approx(2)


def test_remove_polygon_overlaps_cuts_units_with_many_vertices(table_name):
    # A circle with 800 vertices, more than fit in one subdivided piece
    insert_unit(table_name, "circle", "ST_Buffer(ST_SetSRID(ST_Point(0, 0), 4326), 1, 200)")
    insert_unit(table_name, "square", "ST_MakeEnvelope(-0.25, -0.25, 0.25, 0.25, 4326)")
    circle_area = util.run_sql(
        "SELECT ST_Area(ST_Buffer(ST_SetSRID(ST_Point(0, 0), 4326), 1, 200))"
    )[0][0]
    rocks.remove_polygon_overlaps(table_name)
    result = areas(table_name)
    assert result["circle"] == pytest.approx(circle_area - 0.25)
    assert result["square"] == pytest.approx(0.25)
    assert util.run_sql(f"SELECT count(*) FROM {table_name}")[0][0] == 2


# Cut both by the whole circle and by just the pieces of it each larger piece
# touches
@pytest.mark.parametrize("max_pieces_to_cut_whole", [64, 1])
def test_remove_polygon_overlaps_cuts_with_units_with_many_vertices(
        table_name, monkeypatch, max_pieces_to_cut_whole):
    monkeypatch.setattr(rocks, "MAX_PIECES_TO_CUT_WHOLE", max_pieces_to_cut_whole)
    # The circle is the smaller unit this time, so it's the one split into
    # pieces that does the cutting
    insert_unit(table_name, "square", "ST_MakeEnvelope(-2, -2, 2, 2, 4326)")
    insert_unit(table_name, "circle", "ST_Buffer(ST_SetSRID(ST_Point(0, 0), 4326), 1, 200)")
    circle_area = util.run_sql(
        "SELECT ST_Area(ST_Buffer(ST_SetSRID(ST_Point(0, 0), 4326), 1, 200))"
    )[0][0]
    rocks.remove_polygon_overlaps(table_name)
    result = areas(table_name)
    assert result["square"] == pytest.approx(16 - circle_area)
    assert result["circle"] == pytest.approx(circle_area)


class InlinePool:
    """Stands in for multiprocessing.Pool, which can't pickle stubs"""
    def __init__(self, **_kwargs):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        pass

    def starmap(self, func, iterable):
        return [func(*args) for args in iterable]


def mask_calls(monkeypatch, sources, buffers=None):
    calls = []
    monkeypatch.setattr(rocks, "Pool", InlinePool)
    monkeypatch.setattr(rocks.util, "run_sql", lambda *args, **kwargs: None)
    monkeypatch.setattr(rocks, "process_source", lambda *args: None)
    monkeypatch.setattr(rocks, "clip_source_polygons_by_mask", lambda *args: None)

    def record(kind):
        def fake(_mask, src, **kwargs):
            calls.append((kind, src))
            if buffers is not None:
                buffers.append(kwargs.get("buff"))
        return fake
    monkeypatch.setattr(rocks.util, "initialize_masks_table", record("init"))
    monkeypatch.setattr(rocks.util, "update_masks_table", record("update"))
    rocks.load_units(sources, procs=1)
    return calls


def test_load_units_masks_with_the_rocks_mask_buffer(monkeypatch):
    buffers = []
    mask_calls(monkeypatch, ["first", "second", "third"], buffers=buffers)
    assert buffers == [rocks.MASK_BUFFER, rocks.MASK_BUFFER]


@pytest.fixture(name="mask_table_name")
def fixture_mask_table_name(table_name):
    name = f"{table_name}_mask"
    util.run_sql(f"CREATE TABLE {name} (geom geometry(MultiPolygon, 4326))")
    yield name
    util.run_sql(f"DROP TABLE IF EXISTS {name}")


def mask_covers(mask_table_name, x, y):
    return util.run_sql(
        f"SELECT ST_Intersects(geom, ST_SetSRID(ST_Point({x}, {y}), 4326)) FROM {mask_table_name}"
    )[0][0]


def test_rocks_mask_leaves_holes_in_a_source_for_later_sources(table_name, mask_table_name):
    # A unit about 5 km across with a hole about 500 m across, like a bay
    # between islands that a later source maps as water
    insert_unit(
        table_name, "island",
        "ST_Difference(ST_MakeEnvelope(0, 0, 0.05, 0.05, 4326),"
        " ST_MakeEnvelope(0.0225, 0.0225, 0.0275, 0.0275, 4326))"
    )
    util.initialize_masks_table(mask_table_name, table_name, buff=rocks.MASK_BUFFER)
    assert not mask_covers(mask_table_name, 0.025, 0.025)


def test_rocks_mask_closes_slivers_between_units(table_name, mask_table_name):
    # Units about 1 m apart, which would otherwise let a later source fill the
    # gap with a sliver
    insert_unit(table_name, "left", "ST_MakeEnvelope(0, 0, 0.01, 0.01, 4326)")
    insert_unit(table_name, "right", "ST_MakeEnvelope(0.01001, 0, 0.02, 0.01, 4326)")
    util.initialize_masks_table(mask_table_name, table_name, buff=rocks.MASK_BUFFER)
    assert mask_covers(mask_table_name, 0.010005, 0.005)


def test_load_units_skips_the_mask_for_a_single_source(monkeypatch):
    # The mask only clips later sources, and unioning a large source like
    # sim3340 can run the database out of memory
    assert not mask_calls(monkeypatch, ["only"])


def test_load_units_masks_every_source_but_the_last(monkeypatch):
    # The mask comes from the work tables, the units load_units inserts.
    # process_source leaves units without a code out of them, like the
    # unlabeled coastal polygons in of2006_1272_ct, and a later source should
    # be able to fill those gaps.
    assert mask_calls(monkeypatch, ["first", "second", "third"]) == [
        ("init", "work_first"), ("update", "work_second")
    ]


def make_pmtiles_commands(monkeypatch, tmp_path, **kwargs):
    """Run make_pmtiles with stubbed commands, writing the files they would"""
    commands = []

    def fake_call_cmd(cmd, **_kwargs):
        commands.append(cmd)
        if cmd[0] == "ogr2ogr":
            with open(cmd[cmd.index("GeoJSONSeq") + 1], "w", encoding="utf-8") as outfile:
                outfile.write("{}\n")

    monkeypatch.setattr(rocks.util, "call_cmd", fake_call_cmd)
    monkeypatch.setattr(rocks.util, "add_table_from_query_to_pmtiles", lambda **kwargs: None)
    rocks.make_pmtiles(["fake_source"], path=str(tmp_path / "rocks.pmtiles"), **kwargs)
    export_cmd, tile_cmd = commands
    return export_cmd, tile_cmd


def test_make_pmtiles_tiles_the_clipped_units_with_tippecanoe(monkeypatch, tmp_path):
    export_cmd, tile_cmd = make_pmtiles_commands(
        monkeypatch, tmp_path, geojson_path="/packs/pack.geojson")

    assert export_cmd[export_cmd.index("-clipdst") + 1] == "/packs/pack.geojson"
    exported_path = export_cmd[export_cmd.index("GeoJSONSeq") + 1]
    assert tile_cmd[0] == "tippecanoe"
    assert tile_cmd[-1] == exported_path
    assert f"--output={tmp_path / 'rocks.pmtiles'}" in tile_cmd
    assert "--layer=rock_units" in tile_cmd
    # Simplify the borders units share the same way on both sides, so
    # simplification at low zooms doesn't open gaps between them
    assert "--detect-shared-borders" in tile_cmd


def test_make_pmtiles_tiles_to_the_given_maxzoom(monkeypatch, tmp_path):
    _, tile_cmd = make_pmtiles_commands(monkeypatch, tmp_path, maxzoom=10)

    assert "--maximum-zoom=10" in tile_cmd
    assert "--minimum-zoom=7" in tile_cmd


def test_make_pmtiles_removes_the_exported_units(monkeypatch, tmp_path):
    export_cmd, _ = make_pmtiles_commands(monkeypatch, tmp_path)

    assert not os.path.exists(export_cmd[export_cmd.index("GeoJSONSeq") + 1])


def test_make_rocks_passes_the_maxzoom_and_names_the_structures_file(monkeypatch):
    captured = {}
    monkeypatch.setattr(rocks, "make_database", lambda: None)
    monkeypatch.setattr(rocks, "load_units", lambda *args, **kwargs: None)

    def fake_make_pmtiles(*args, path, **kwargs):  # pylint: disable=unused-argument
        captured.update(kwargs)
        return path

    monkeypatch.setattr(rocks, "make_pmtiles", fake_make_pmtiles)
    monkeypatch.setattr(
        rocks, "make_structures_pmtiles",
        lambda path, **kwargs: captured.update(structures_path=path))

    rocks.make_rocks(["fake_source"], path="build/rocks.pmtiles", maxzoom=10)

    assert captured["maxzoom"] == 10
    # build-pack.yml only keeps files that start with "rocks-" with the rocks layer
    assert captured["structures_path"] == "build/rocks-structures.pmtiles"
