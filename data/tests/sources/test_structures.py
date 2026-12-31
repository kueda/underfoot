# pylint: disable=missing-function-docstring
"""Tests for sources.util.rocks.structures"""

import pytest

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


def test_fault_from_ltype_has_no_dip_side_if_the_source_does_not_say():
    assert fault_from_ltype("thrust fault, certain")["dip_side"] is None


@pytest.mark.parametrize("ltype, fold_type, certainty, overturned", [
    ("f.a., syncline, certain", "syncline", "certain", False),
    ("f.a., anticline, approx. located", "anticline", "approximate", False),
    ("f.a., overturned syncline, approx.", "syncline", "approximate", True),
    # Labels are cut off at 35 characters
    ("f.a., f.a., overturned anticline, a", "anticline", None, True),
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
