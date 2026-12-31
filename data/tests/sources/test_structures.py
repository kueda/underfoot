# pylint: disable=missing-function-docstring
"""Tests for sources.util.rocks.structures"""

import fiona
import pytest

from sources.util.rocks import structures
from sources.util.rocks.structures import dip_from_pttype, fault_from_ltype, fold_from_ltype


@pytest.mark.parametrize("ltype, fault_type, slip, certainty, queried", [
    ("fault, certain", None, None, "certain", False),
    ("fault, concealed, queried", None, None, "concealed", True),
    ("thrust fault, approx. located", "thrust", None, "approximate", False),
    ("reverse fault, inferred", "reverse", None, "inferred", False),
    ("normal fault, concealed", "normal", None, "concealed", False),
    # Some labels have a symbol at the end that only mattered for plotting
    ("s.s. fault, r.l., certain@", "strike-slip", "right-lateral", "certain", False),
    ("s.s. fault, l.l., certain", "strike-slip", "left-lateral", "certain", False),
    ("thrust fault, inferred, queried_", "thrust", None, "inferred", True),
    ("thrust fault, uncertain", "thrust", None, "inferred", False),
    ("thurst fault, inferred", "thrust", None, "inferred", False),
    ("fault, active", None, None, None, False),
])
def test_fault_from_ltype(ltype, fault_type, slip, certainty, queried):
    fault = fault_from_ltype(ltype)
    assert fault["type"] == fault_type
    assert fault["slip"] == slip
    assert fault["certainty"] == certainty
    assert fault["queried"] == queried


@pytest.mark.parametrize("ltype", [
    None, "", "contact, certain", "map boundary,", "f.a., syncline, certain"])
def test_fault_from_ltype_ignores_other_lines(ltype):
    assert fault_from_ltype(ltype) is None


@pytest.mark.parametrize("ltype, dip_side", [
    ("thrust fault, certain", "right"),
    ("reverse fault, certain", "right"),
    ("normal fault, certain", None),
    ("fault, certain", None),
])
def test_fault_from_ltype_only_has_dip_side_for_thrust_and_reverse_faults(ltype, dip_side):
    assert fault_from_ltype(ltype, upper_plate_side="right")["dip_side"] == dip_side


def test_fault_from_ltype_only_has_dip_side_for_upper_plate_types():
    kwargs = {"upper_plate_side": "right", "upper_plate_types": ("thrust",)}
    assert fault_from_ltype("thrust fault, certain", **kwargs)["dip_side"] == "right"
    assert fault_from_ltype("reverse fault, certain", **kwargs)["dip_side"] is None


def test_fault_from_ltype_has_no_dip_side_if_the_source_does_not_say():
    assert fault_from_ltype("thrust fault, certain")["dip_side"] is None


@pytest.mark.parametrize("ltype, fold_type, certainty, overturned", [
    ("f.a., syncline, certain", "syncline", "certain", False),
    ("f.a., anticline, approx. located", "anticline", "approximate", False),
    ("f.a., overturned syncline, approx.", "syncline", "approximate", True),
    # Labels are cut off at 35 characters
    ("f.a., f.a., overturned anticline, a", "anticline", None, True),
    ("f.a., overturned anticline, conceal", "anticline", "concealed", True),
])
def test_fold_from_ltype(ltype, fold_type, certainty, overturned):
    assert fold_from_ltype(ltype) == {
        "type": fold_type, "certainty": certainty, "overturned": overturned}


def test_fold_from_ltype_ignores_other_lines():
    assert fold_from_ltype("map boundary") is None
    assert fold_from_ltype(None) is None


@pytest.mark.parametrize("pttype, dip_type, overturned, approximate", [
    ("bedding", "bedding", False, False),
    ("ot bedding w/tops", "bedding", True, False),
    ("approx bedding", "bedding", False, True),
    ("approx dip of bedding", "bedding", False, True),
    ("ot bedding estimated from afar", "bedding", True, True),
    ("joint", "joint", False, False),
    ("vert foliation and bedding", "bedding and foliation", False, False),
    ("", None, False, False),
])
def test_dip_from_pttype(pttype, dip_type, overturned, approximate):
    assert dip_from_pttype(pttype, 120, 45) == {
        "type": dip_type,
        "strike": 120,
        "dip": 45,
        "overturned": overturned,
        "approximate": approximate,
    }


def test_dip_from_pttype_wraps_strike():
    assert dip_from_pttype("bedding", 360, 45)["strike"] == 0


@pytest.mark.parametrize("strike, dip", [(120, None), (None, 45), (120, 91), (120, -9), (999, 45)])
def test_dip_from_pttype_ignores_impossible_measurements(strike, dip):
    assert dip_from_pttype("bedding", strike, dip) is None


@pytest.mark.parametrize("pttype", [
    "fault dip", "f.a., syncline, certain", "_l_lineation_i_", "shear planes", "diamond fill"])
def test_dip_from_pttype_ignores_points_that_are_not_layers(pttype):
    assert dip_from_pttype(pttype, 120, 45) is None


@pytest.mark.parametrize("pttype", ["flat bedding", "horz bedding", "horz joint"])
def test_dip_from_pttype_keeps_horizontal_layers(pttype):
    assert dip_from_pttype(pttype, 120, 0)["dip"] == 0


@pytest.mark.parametrize("pttype", ["bedding", "approx bedding", ""])
def test_dip_from_pttype_ignores_unknown_dips(pttype):
    assert dip_from_pttype(pttype, 120, 0) is None


def write_shapefile(path, geometry_type, records):
    """Write a shapefile like the ones ogr2ogr makes from a coverage"""
    schema = {
        "geometry": geometry_type,
        "properties": {name: type(value).__name__ for name, value in records[0][0].items()},
    }
    with fiona.open(path, "w", "ESRI Shapefile", schema) as shapefile:
        for properties, coordinates in records:
            shapefile.write({
                "type": "Feature",
                "properties": properties,
                "geometry": {"type": geometry_type, "coordinates": coordinates},
            })


@pytest.fixture(name="written")
def fixture_written(tmp_path, monkeypatch):
    """Processes a coverage with one fault and some measurements, and returns a function that
    runs process_alacarte_structures and returns what it would have written"""
    for name in ("lines", "points"):
        (tmp_path / f"{name}.e00").touch()
        (tmp_path / f"{name}-shapefiles").mkdir()
    line = [(0.0, 0.0), (1.0, 1.0)]
    write_shapefile(
        tmp_path / "lines-shapefiles" / "ARC.shp", "LineString",
        [({"LTYPE": "thrust fault, certain"}, line), ({"LTYPE": "contact, certain"}, line)])
    write_shapefile(
        tmp_path / "points-shapefiles" / "LAB.shp", "Point",
        [
            ({"PTTYPE": pttype, "STRIKE": 120, "DIP": dip}, (0.0, 0.0))
            for pttype, dip in (("bedding", 30), ("inclined cleavage", 40), ("bedding", 9))
        ])
    monkeypatch.setattr(structures, "make_work_dir", lambda _: tmp_path)
    monkeypatch.setattr(
        structures, "extract_e00", lambda path: path.replace(".e00", "-shapefiles"))
    result = {}
    monkeypatch.setattr(
        structures, "write_structures",
        lambda name, features, _srs: result.update({name: [f["properties"] for f in features]}))
    monkeypatch.chdir(tmp_path)

    def run(**kwargs):
        structures.process_alacarte_structures(
            "base", "lines.e00", kwargs.pop("structures_path", "points.e00"), "srs", **kwargs)
        return result

    return run


def test_process_alacarte_structures(written):
    result = written(upper_plate_side="right")
    assert [fault["dip_side"] for fault in result["faults"]] == ["right"]
    # Some sources have no lines in the file with the measurements
    assert result["folds"] == []
    assert [dip["dip"] for dip in result["dips"]] == [30, 9]


def test_process_alacarte_structures_translates_labels(written):
    result = written(pttypes={"inclined cleavage": "bedding"})
    assert [(dip["type"], dip["dip"]) for dip in result["dips"]] == [
        ("bedding", 30), ("bedding", 40), ("bedding", 9)]


def test_process_alacarte_structures_ignores_placeholder_dips(written):
    assert [dip["dip"] for dip in written(unknown_dip=9)["dips"]] == [30]


def test_process_alacarte_structures_fails_if_files_are_missing(written):
    with pytest.raises(ValueError, match="missing.e00"):
        written(structures_path="missing.e00")
