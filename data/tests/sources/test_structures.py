# pylint: disable=missing-function-docstring
"""Tests for sources.util.rocks.structures"""

import fiona
import pytest

from sources.util.rocks import structures
from sources.util.rocks.structures import (
    dip_from_pttype,
    dips_from_file,
    fault_from_fgdc_symbol,
    fault_from_ltype,
    faults_from_file,
    faults_from_gems_file,
    fold_from_ltype,
    folds_from_file,
)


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
    ("fault_reverse_concealed", "reverse", None, "concealed", False),
    ("fault_strike-slip_certain", "strike-slip", None, "certain", False),
    ("right-lateral strike-slip fault-approximately located",
     "strike-slip", "right-lateral", "approximate", False),
    # Some sources don't call these faults
    ("detachment, approx. located", None, None, "approximate", False),
])
def test_fault_from_ltype(ltype, fault_type, slip, certainty, queried):
    fault = fault_from_ltype(ltype)
    assert fault["type"] == fault_type
    assert fault["slip"] == slip
    assert fault["certainty"] == certainty
    assert fault["queried"] == queried


@pytest.mark.parametrize("ltype", [
    None, "", "contact, certain", "map boundary,", "f.a., syncline, certain",
    # These are where the ground was offset, not the fault
    "fault_scarp", "landslide scarp"])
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


@pytest.mark.parametrize("symbol, certainty, queried", [
    ("02.01.01", "certain", False),
    ("02.01.02", "certain", True),
    ("02.01.03", "approximate", False),
    ("02.01.04", "approximate", True),
    ("02.08.05", "inferred", False),
    ("02.08.07", "concealed", False),
    ("02.08.08", "concealed", True),
    # Not codes for the location of a fault
    ("31.08", None, False),
    (None, None, False),
])
def test_fault_from_fgdc_symbol(symbol, certainty, queried):
    fault = fault_from_fgdc_symbol("thrust fault", symbol, upper_plate_side="right")
    assert fault == {
        "type": "thrust",
        "slip": None,
        "certainty": certainty,
        "queried": queried,
        "dip_side": "right",
    }


def test_fault_from_fgdc_symbol_ignores_other_lines():
    assert fault_from_fgdc_symbol("contact", "01.01.01") is None
    assert fault_from_fgdc_symbol(None, None) is None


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
    ("bedding_overturned", "bedding", True, False),
    ("foliation_metamorphic", "foliation", False, False),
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


@pytest.mark.parametrize("pttype", [
    "flat bedding", "horz bedding", "horz joint", "bedding_horizontal"])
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


def test_faults_from_file(tmp_path):
    path = tmp_path / "lines.shp"
    line = [(0.0, 0.0), (1.0, 1.0)]
    write_shapefile(path, "LineString", [
        ({"DESCR": "thrust fault, certain"}, line), ({"DESCR": "contact, certain"}, line)])
    faults = faults_from_file(path, label="DESCR", upper_plate_side="left")
    assert [fault["properties"]["dip_side"] for fault in faults] == ["left"]
    assert faults[0]["geometry"] == {"type": "LineString", "coordinates": line}


def test_faults_from_file_uses_ltype_for_files_without_labels(tmp_path):
    path = tmp_path / "thrusts.shp"
    write_shapefile(path, "LineString", [({"ID": 1}, [(0.0, 0.0), (1.0, 1.0)])])
    faults = faults_from_file(path, ltype="thrust fault", upper_plate_side="left")
    assert [(fault["properties"]["type"], fault["properties"]["dip_side"]) for fault in faults] == [
        ("thrust", "left")]


def test_faults_from_gems_file(tmp_path):
    path = tmp_path / "GM_ContactsAndFaults.shp"
    line = [(0.0, 0.0), (1.0, 1.0)]
    write_shapefile(path, "LineString", [
        ({"Type": "fault", "Symbol": "02.01.07"}, line),
        ({"Type": "contact", "Symbol": "01.01.01"}, line)])
    faults = faults_from_gems_file(path)
    assert [fault["properties"]["certainty"] for fault in faults] == ["concealed"]


def test_folds_from_file(tmp_path):
    path = tmp_path / "folds.shp"
    line = [(0.0, 0.0), (1.0, 1.0)]
    write_shapefile(path, "LineString", [({"DESCR": "syncline, concealed"}, line)])
    folds = folds_from_file(path, label="DESCR")
    assert [fold["properties"]["certainty"] for fold in folds] == ["concealed"]


def test_dips_from_file(tmp_path):
    path = tmp_path / "points.shp"
    write_shapefile(path, "Point", [
        ({"Type": kind, "AZIMUTH": 120, "DIP": 30}, (0.0, 0.0))
        for kind in ("bedding", "flow banding", "dike")])
    dips = dips_from_file(
        path, label="Type", strike="AZIMUTH", pttypes={"flow banding": "foliation"})
    assert [(dip["properties"]["type"], dip["properties"]["strike"]) for dip in dips] == [
        ("bedding", 120), ("foliation", 120)]


def test_dips_from_file_uses_pttype_for_files_without_labels(tmp_path):
    path = tmp_path / "foliation.shp"
    write_shapefile(path, "Point", [({"STRIKE": 120, "DIP": 30}, (0.0, 0.0))])
    dips = dips_from_file(path, pttype="foliation")
    assert [dip["properties"]["type"] for dip in dips] == ["foliation"]


def test_dips_from_file_works_out_strike_from_other_fields(tmp_path):
    path = tmp_path / "bedding.shp"
    write_shapefile(path, "Point", [({"ANGLE": -105, "DIP": 25}, (0.0, 0.0))])
    dips = dips_from_file(path, pttype="bedding", strike=lambda props: -90 - props["ANGLE"])
    assert [dip["properties"]["strike"] for dip in dips] == [15]


def test_dips_from_file_reads_numbers_stored_as_text(tmp_path):
    path = tmp_path / "bedding.shp"
    write_shapefile(path, "Point", [
        ({"STRIKE": strike, "DIP": "60"}, (0.0, 0.0)) for strike in ("350", "", None, "?")])
    dips = dips_from_file(path, pttype="bedding")
    assert [(dip["properties"]["strike"], dip["properties"]["dip"]) for dip in dips] == [(350, 60)]


def test_dips_from_file_ignores_points_without_locations(tmp_path):
    path = tmp_path / "bedding.shp"
    lowest = -1.7976931348623157e308
    write_shapefile(path, "Point", [
        ({"STRIKE": 120, "DIP": 30}, point) for point in ((1.0, 2.0), (lowest, lowest))])
    dips = dips_from_file(path, pttype="bedding")
    assert [dip["geometry"]["coordinates"] for dip in dips] == [(1.0, 2.0)]


def test_faults_from_file_reads_layers_of_geodatabases(tmp_path):
    path = tmp_path / "structures.gpkg"
    parts = [[(0.0, 0.0), (1.0, 1.0)], [(2.0, 2.0), (3.0, 3.0)]]
    for layer, label in (("Contacts", "contact"), ("Faults", "fault")):
        schema = {"geometry": "MultiLineString", "properties": {"LTYPE": "str"}}
        with fiona.open(path, "w", "GPKG", schema, layer=layer) as gpkg:
            gpkg.write({
                "type": "Feature",
                "properties": {"LTYPE": label},
                "geometry": {"type": "MultiLineString", "coordinates": parts},
            })
    faults = faults_from_file(path, layer="Faults")
    # The web app expects each feature to be a single line
    assert [fault["geometry"]["type"] for fault in faults] == ["LineString", "LineString"]
    assert [fault["geometry"]["coordinates"] for fault in faults] == parts


def test_faults_from_file_fails_if_the_file_is_missing(tmp_path):
    with pytest.raises(FileNotFoundError):
        faults_from_file(tmp_path / "missing.shp")
