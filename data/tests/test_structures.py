# pylint: disable=missing-function-docstring
"""Tests for structures.py against a real PostGIS database"""

import json
import uuid

import psycopg2
import pytest

import structures
from database import DBNAME
from sources import util


@pytest.fixture(name="mask_table_name")
def fixture_mask_table_name(monkeypatch):
    """A mask that covers x from 0 to 1, with tables for structures that aren't the ones
    real builds use"""
    try:
        psycopg2.connect(f"dbname={DBNAME}").close()
    except psycopg2.OperationalError:
        pytest.skip("needs a PostGIS database")
    prefix = f"test_{uuid.uuid4().hex[:8]}"
    monkeypatch.setattr(structures, "table_name_for", lambda name: f"{prefix}_{name}")
    structures.create_tables()
    mask_table_name = f"{prefix}_mask"
    util.run_sql(f"""
        CREATE TABLE {mask_table_name} AS
        SELECT ST_Multi(ST_MakeEnvelope(0, 0, 1, 1, 4326)) AS geom
    """)
    yield mask_table_name
    for name in ["mask", "units", "contacts", *structures.STRUCTURE_ATTRIBUTES]:
        util.run_sql(f"DROP TABLE IF EXISTS {prefix}_{name}")


def write_geojson(work_path, name, features):
    (work_path / f"{name}.geojson").write_text(json.dumps({
        "type": "FeatureCollection",
        "features": [
            {"type": "Feature", "properties": properties, "geometry": {
                "type": "Point" if name == "dips" else "LineString",
                "coordinates": coordinates
            }}
            for properties, coordinates in features
        ]
    }), encoding="utf-8")


def rows(name, columns):
    return util.run_sql(f"SELECT {columns} FROM {structures.table_name_for(name)} ORDER BY 1")


def test_load_source_structures_does_nothing_without_files(mask_table_name, tmp_path):
    structures.load_source_structures("foo", tmp_path, mask_table_name)
    assert rows("faults", "source") == []


def test_load_source_structures_keeps_everything_without_a_mask(
        mask_table_name, tmp_path):  # pylint: disable=unused-argument
    fault = {"type": "thrust", "slip": None, "certainty": "certain", "queried": False,
             "dip_side": "right"}
    write_geojson(tmp_path, "faults", [(fault, [[0.5, 0.5], [2, 0.5]])])
    structures.load_source_structures("foo", tmp_path)
    assert rows("faults", "source, type, slip, queried, dip_side, ST_AsText(geom)") == [
        ("foo", "thrust", None, False, "right", "LINESTRING(0.5 0.5,2 0.5)")
    ]


# The side a fault dips toward is relative to the direction of the line
@pytest.mark.parametrize("coordinates, expected", [
    ([[0.5, 0.5], [2, 0.5], [3, 0.7]], ["LINESTRING(1 0.5,2 0.5,3 0.7)"]),
    ([[3, 0.7], [2, 0.5], [0.5, 0.5]], ["LINESTRING(3 0.7,2 0.5,1 0.5)"]),
    # In one side and out the other
    ([[2, 0.5], [-1, 0.5]], ["LINESTRING(0 0.5,-1 0.5)", "LINESTRING(2 0.5,1 0.5)"]),
    # Outside the mask
    ([[3, 2], [2, 2]], ["LINESTRING(3 2,2 2)"]),
    # All inside the mask
    ([[0.2, 0.5], [0.8, 0.5]], []),
])
def test_load_source_structures_clips_lines_and_keeps_their_direction(
        mask_table_name, tmp_path, coordinates, expected):
    write_geojson(tmp_path, "faults", [({"dip_side": "right"}, coordinates)])
    structures.load_source_structures("foo", tmp_path, mask_table_name)
    assert [row[0] for row in rows("faults", "ST_AsText(geom)")] == expected


def test_load_source_structures_leaves_out_points_in_the_mask(mask_table_name, tmp_path):
    write_geojson(tmp_path, "dips", [
        ({"strike": 10, "dip": 45}, [0.5, 0.5]),
        ({"strike": 20, "dip": 50}, [2, 0.5]),
    ])
    structures.load_source_structures("foo", tmp_path, mask_table_name)
    assert rows("dips", "strike, dip") == [(20, 50)]


def make_units(mask_table_name, *wkts):
    units_table_name = mask_table_name.replace("_mask", "_units")
    values = ", ".join(f"('foo', ST_Multi(ST_GeomFromText('{wkt}', 4326)))" for wkt in wkts)
    util.run_sql(f"CREATE TABLE {units_table_name} (source text, geom geometry)")
    util.run_sql(f"INSERT INTO {units_table_name} VALUES {values}")
    return units_table_name


def contacts_match(expected_wkt):
    """Whether contacts cover the same lines, give or take the distance from faults"""
    return util.run_sql(f"""
        SELECT ST_HausdorffDistance(ST_Collect(geom), ST_GeomFromText('{expected_wkt}', 4326))
        FROM {structures.table_name_for("contacts")}
    """)[0][0] < 2 * structures.CONTACT_FAULT_DISTANCE


# Two units side by side that share the edge where x is 1
LEFT_UNIT = "POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))"
RIGHT_UNIT = "POLYGON((1 0, 2 0, 2 1, 1 1, 1 0))"
# Doesn't touch either of them
FAR_FAULT = [[5, 5], [6, 6]]


def test_load_contacts_leaves_out_edges_along_faults(mask_table_name, tmp_path):
    write_geojson(tmp_path, "faults", [({}, [[1, -1], [1, 0], [1, 1], [1, 2]])])
    structures.load_source_structures("foo", tmp_path)
    structures.load_contacts(make_units(mask_table_name, LEFT_UNIT, RIGHT_UNIT))
    assert contacts_match("MULTILINESTRING((1 0, 0 0, 0 1, 1 1), (1 0, 2 0, 2 1, 1 1))")
    # The points the lines go through would match even with the edge along the fault
    assert rows("contacts", "round(sum(ST_Length(geom))::numeric, 3)") == [(6,)]


def test_load_contacts_only_has_shared_edges_once(mask_table_name, tmp_path):
    write_geojson(tmp_path, "faults", [({}, FAR_FAULT)])
    structures.load_source_structures("foo", tmp_path)
    structures.load_contacts(make_units(mask_table_name, LEFT_UNIT, RIGHT_UNIT))
    assert rows("contacts", "round(sum(ST_Length(geom))::numeric, 3)") == [(7,)]


def test_load_contacts_only_has_shared_edges_that_cross_squares_once(mask_table_name, tmp_path):
    write_geojson(tmp_path, "faults", [({}, FAR_FAULT)])
    structures.load_source_structures("foo", tmp_path)
    # The edge they share is from 0.5, 0.5 to 0.5, 1.5, and goes the other way in the second
    structures.load_contacts(make_units(
        mask_table_name,
        "POLYGON((-0.5 0.5, 0.5 0.5, 0.5 1.5, -0.5 1.5, -0.5 0.5))",
        "POLYGON((0.5 0.5, 1.5 0.5, 1.5 1.5, 0.5 1.5, 0.5 0.5))"))
    assert rows("contacts", "round(sum(ST_Length(geom))::numeric, 3)") == [(7,)]


def test_load_contacts_ignores_slits_in_units(mask_table_name, tmp_path):
    write_geojson(tmp_path, "faults", [({}, FAR_FAULT)])
    structures.load_source_structures("foo", tmp_path)
    structures.load_contacts(make_units(
        mask_table_name,
        "POLYGON((0 0, 1 0, 1 0.5, 0.5 0.5, 1 0.5000001, 1 1, 0 1, 0 0))"))
    assert rows("contacts", "round(sum(ST_Length(geom))::numeric, 3)") == [(4,)]


def test_load_contacts_does_nothing_without_faults(mask_table_name):
    structures.load_contacts(make_units(mask_table_name, LEFT_UNIT, RIGHT_UNIT))
    assert rows("contacts", "ST_AsText(geom)") == []


def test_make_structures_pmtiles_removes_an_old_file_if_there_are_no_structures(
        mask_table_name, tmp_path):  # pylint: disable=unused-argument
    path = tmp_path / "rocks-structures.pmtiles"
    path.write_text("old")
    assert structures.make_structures_pmtiles(str(path)) is None
    assert not path.exists()
