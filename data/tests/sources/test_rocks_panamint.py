# pylint: disable=missing-function-docstring
"""Tests for sources.util.rocks.panamint"""

import pytest

from sources.util.rocks.panamint import (
    dip_from_properties,
    fault_from_properties,
    fold_from_properties,
)


def line(**props):
    return {"contact": "fault", "quality": "known", "type": None, "notes": None, **props}


@pytest.mark.parametrize("props, fault_type, slip, certainty, queried", [
    ({}, None, None, "certain", False),
    ({"type": "thrust", "quality": "approximate(?)"}, "thrust", None, "approximate", True),
    ({"type": "Normal", "quality": "concealed"}, "normal", None, "concealed", False),
    ({"type": "Right-Lateral", "quality": None}, None, "right-lateral", None, False),
    ({"notes": "dex"}, None, "right-lateral", "certain", False),
    ({"notes": "dex?"}, None, None, "certain", False),
    ({"type": "Normal", "notes": "dextral oblique normal"},
     "normal", "right-lateral", "certain", False),
    ({"type": "Normal", "notes": "sinistral"}, "normal", "left-lateral", "certain", False),
    ({"type": "Normal", "notes": "norm+sin"}, "normal", "left-lateral", "certain", False),
    ({"type": "Sinistral"}, None, "left-lateral", "certain", False),
    ({"type": "sinistral-strike-slip"}, "strike-slip", "left-lateral", "certain", False),
    ({"contact": "detachment"}, "normal", None, "certain", False),
    ({"type": "detachment"}, "normal", None, "certain", False),
    # Some faults have something about the contact instead
    ({"type": "Unconformable"}, None, None, "certain", False),
])
def test_fault_from_properties(props, fault_type, slip, certainty, queried):
    assert fault_from_properties(line(**props)) == {
        "type": fault_type,
        "slip": slip,
        "certainty": certainty,
        "queried": queried,
        "dip_side": None,
    }


def test_fault_from_properties_ignores_other_lines():
    assert fault_from_properties(line(contact="depositional", type="thrust")) is None
    assert fault_from_properties(line(contact=None)) is None


@pytest.mark.parametrize("contact, kind, fold_type", [
    ("fold trace", "synform", "syncline"),
    ("fold axis", "antiform", "anticline"),
    ("fold trace", "anticline", "anticline"),
])
def test_fold_from_properties(contact, kind, fold_type):
    assert fold_from_properties(line(contact=contact, type=kind))["type"] == fold_type


@pytest.mark.parametrize("quality, certainty", [
    ("known", "certain"), ("approximate(?)", "approximate"), (None, None)])
def test_fold_from_properties_certainty(quality, certainty):
    fold = fold_from_properties(line(contact="fold trace", type="syncline", quality=quality))
    assert fold["certainty"] == certainty


def test_fold_from_properties_ignores_other_lines():
    assert fold_from_properties(line(type="syncline")) is None


def point(**props):
    return {"STRIKETYPE": "bedding", "STRIKE": 120.0, "DIP": 30.0, "Show": "Y", **props}


@pytest.mark.parametrize("kind, dip_type, overturned", [
    ("bedding", "bedding", False),
    ("overbedding", "bedding", True),
    ("cleavage", "foliation", False),
])
def test_dip_from_properties(kind, dip_type, overturned):
    dip = dip_from_properties(point(STRIKETYPE=kind))
    assert (dip["type"], dip["overturned"]) == (dip_type, overturned)


@pytest.mark.parametrize("props", [
    {"STRIKETYPE": None}, {"STRIKETYPE": "fault"}, {"Show": "N"}, {"STRIKE": 1612.0}])
def test_dip_from_properties_ignores_other_points(props):
    assert dip_from_properties(point(**props)) is None
