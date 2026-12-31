"""Functions for processing geologic structures: faults, folds, and measurements of the
strike and dip of rock layers

Sources write these to GeoJSON files in their work dirs next to units.geojson, and
structures.py in the root of the data dir loads them into the database.
"""

import json
import os
import re
from glob import glob

import fiona

from .. import call_cmd, extract_e00, log, make_work_dir
from ..proj import SRS

# Names of the GeoJSON files, without the extension, and the types of their attributes in the
# database
STRUCTURE_ATTRIBUTES = {
    "faults": {
        "type": "text",
        "slip": "text",
        "certainty": "text",
        "queried": "boolean",
        "dip_side": "text",
    },
    "folds": {
        "type": "text",
        "certainty": "text",
        "overturned": "boolean",
    },
    "dips": {
        "type": "text",
        "strike": "integer",
        "dip": "integer",
        "overturned": "boolean",
        "approximate": "boolean",
    },
}

# Faults that dip toward the side that moved up and over the other
FAULT_TYPES_WITH_UPPER_PLATE = ("reverse", "thrust")


def certainty_from_ltype(ltype):
    """How sure the mapper was of where a line is, from a label like "fault, approx.
    located". None if it doesn't say"""
    ltype = ltype.lower()
    for pattern, certainty in (
        ("concealed", "concealed"),
        ("inferred", "inferred"),
        ("approx", "approximate"),
        ("certain", "certain"),
    ):
        if pattern in ltype:
            return certainty
    return None


def fault_from_ltype(ltype, upper_plate_side=None):
    """Attributes of a fault from the label of a line in an ALACARTE coverage, e.g. "s.s.
    fault, r.l., approx. located", or None if the line isn't a fault"""
    ltype = (ltype or "").lower()
    if not re.search(r"\b(fault|thrust)\b", ltype):
        return None
    fault_type = None
    slip = None
    if "thrust" in ltype:
        fault_type = "thrust"
    elif "reverse" in ltype:
        fault_type = "reverse"
    elif "normal" in ltype:
        fault_type = "normal"
    elif re.search(r"s\.s\.|strike.slip", ltype):
        fault_type = "strike-slip"
    if re.search(r"\br\.l\.|right.lateral", ltype):
        slip = "right-lateral"
    elif re.search(r"\bl\.l\.|left.lateral", ltype):
        slip = "left-lateral"
    return {
        "type": fault_type,
        "slip": slip,
        "certainty": certainty_from_ltype(ltype),
        "queried": "queried" in ltype,
        "dip_side": (
            upper_plate_side if fault_type in FAULT_TYPES_WITH_UPPER_PLATE else None
        ),
    }


def fold_from_ltype(ltype):
    """Attributes of a fold from the label of a line in an ALACARTE coverage, e.g. "f.a.,
    overturned syncline, approx.", or None if the line isn't the axis of a fold"""
    ltype = (ltype or "").lower()
    match = re.search(r"anticline|syncline", ltype)
    if not match:
        return None
    return {
        "type": match.group(0),
        "certainty": certainty_from_ltype(ltype),
        "overturned": "overturned" in ltype,
    }


def dip_from_pttype(pttype, strike, dip):
    """Attributes of a strike and dip measurement from a point in an ALACARTE coverage, or
    None if they don't make sense. pttype is a label like "ot bedding w/tops", where "ot"
    means overturned"""
    if strike is None or dip is None or not 0 <= dip <= 90 or not 0 <= strike <= 360:
        return None
    pttype = (pttype or "").lower()
    types = [name for name in ("bedding", "foliation", "joint") if name in pttype]
    return {
        "type": " and ".join(types) or None,
        "strike": int(strike) % 360,
        "dip": int(dip),
        "overturned": bool(re.search(r"\b(ot|overturned)\b", pttype)),
        "approximate": "approx" in pttype,
    }


def _records(shapefile_path):
    """Attributes and geometries of the features in a shapefile, if it exists"""
    if not os.path.isfile(shapefile_path):
        return
    with fiona.open(shapefile_path) as shapefile:
        for record in shapefile:
            if record["geometry"]:
                yield record["properties"], record["geometry"]


def _features(records, attributes_for):
    """GeoJSON features for the records attributes_for returns attributes for"""
    features = []
    for properties, geometry in records:
        attributes = attributes_for(properties)
        if attributes:
            features.append({
                "type": "Feature",
                "properties": attributes,
                "geometry": {
                    "type": geometry["type"],
                    "coordinates": geometry["coordinates"],
                },
            })
    return features


def write_structures(name, features, srs):
    """Write features with coordinates in srs to <name>.geojson in the cwd, in the same
    coordinate system as units.geojson, replacing the file from the last run"""
    path = f"{name}.geojson"
    if os.path.isfile(path):
        os.remove(path)
    if not features:
        return
    log(f"WRITING {len(features)} {name.upper()}...")
    unprojected_path = f"{name}-unprojected.geojson"
    with open(unprojected_path, "w", encoding="utf-8") as unprojected_file:
        json.dump({"type": "FeatureCollection", "features": features}, unprojected_file)
    # Reproject with the same command process_usgs_source uses, so a fault between two
    # units lands right on the border between them
    call_cmd(["ogr2ogr", "-s_srs", srs, "-t_srs", SRS, path, unprojected_path])


def process_alacarte_structures(
    base_path,
    lines_path,
    structures_path,
    srs,
    upper_plate_side=None
):
    """Process the structures in USGS databases made with ALACARTE, which are ArcInfo
    coverages with the same labels for lines and points. Run this after process_usgs_source,
    which downloads and extracts the archive.

    Measurements are assumed to follow the right-hand rule, i.e. layers dip to the right of
    the direction of strike. Check that before using this for a source, e.g. by checking
    that layers on either side of a syncline dip toward it.

    Args:
      base_path: path to the source module's __init__.py
      lines_path: Relative path to the e00 files with contacts and faults, usually the same
        as the ones with the units. Can be a glob
      structures_path: Relative path to the e00 files with folds and measurements. Can be a
        glob
      srs: Proj4 coordinate reference string for the geodata
      upper_plate_side (optional): Which side of a thrust or reverse fault was pushed up and
        over the other, "left" or "right", going the direction the line was drawn. The
        coverages don't say, so compare them with the triangles on the published map. If you
        don't know, leave it out, and the map won't show triangles
    """
    os.chdir(make_work_dir(base_path))
    line_dirs = [extract_e00(path) for path in sorted(glob(lines_path))]
    structure_dirs = [extract_e00(path) for path in sorted(glob(structures_path))]
    faults = []
    folds = []
    dips = []
    for path in line_dirs:
        faults += _features(
            _records(os.path.join(path, "ARC.shp")),
            lambda props: fault_from_ltype(props.get("LTYPE"), upper_plate_side)
        )
    for path in structure_dirs:
        folds += _features(
            _records(os.path.join(path, "ARC.shp")),
            lambda props: fold_from_ltype(props.get("LTYPE"))
        )
        dips += _features(
            _records(os.path.join(path, "LAB.shp")),
            lambda props: dip_from_pttype(
                props.get("PTTYPE"), props.get("STRIKE"), props.get("DIP"))
        )
    write_structures("faults", faults, srs)
    write_structures("folds", folds, srs)
    write_structures("dips", dips, srs)
