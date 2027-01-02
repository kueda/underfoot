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

from .. import call_cmd, extless_basename, extract_e00, log, make_work_dir
from ..proj import SRS
from . import E00CONV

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
        # Labels get cut off at 35 characters, sometimes in the middle of this word
        ("conceal", "concealed"),
        # USGS metadata describes the location of "uncertain" lines the same way as "inferred"
        ("uncertain", "inferred"),
        ("inferred", "inferred"),
        ("approx", "approximate"),
        ("certain", "certain"),
    ):
        if pattern in ltype:
            return certainty
    return None


def fault_from_ltype(
    ltype,
    upper_plate_side=None,
    upper_plate_types=FAULT_TYPES_WITH_UPPER_PLATE
):
    """Attributes of a fault from the label of a line in an ALACARTE coverage, e.g. "s.s.
    fault, r.l., approx. located", or None if the line isn't a fault"""
    # Some sources have underscores instead of spaces
    ltype = (ltype or "").lower().replace("thurst", "thrust").replace("_", " ")
    if not re.search(r"\b(fault|thrust|detachment)\b", ltype) or "scarp" in ltype:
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
        "dip_side": upper_plate_side if fault_type in upper_plate_types else None,
    }


def fault_from_fgdc_symbol(ltype, symbol, **kwargs):
    """Attributes of a fault from a label like "thrust fault" and its code in the FGDC
    Digital Cartographic Standard for Geologic Map Symbolization, e.g. "02.08.03", which sources
    that follow GeMS use, or None if the line isn't a fault. The last part of the code is how
    sure the mapper was of where it is, and it's even if the fault is queried. Takes the same
    keyword arguments as fault_from_ltype"""
    fault = fault_from_ltype(ltype, **kwargs)
    match = re.fullmatch(r"02\.\d\d\.0([1-8])", symbol or "")
    if not fault or not match:
        return fault
    number = int(match.group(1))
    return {
        **fault,
        "certainty": ("certain", "approximate", "inferred", "concealed")[(number - 1) // 2],
        "queried": number % 2 == 0,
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
    None if they don't make sense or measure something else, like the trend of a fold or the
    dip of a fault. pttype is a label like "ot bedding w/tops", where "ot" means
    overturned"""
    if strike is None or dip is None or not 0 <= dip <= 90 or not 0 <= strike <= 360:
        return None
    pttype = (pttype or "").strip().lower().replace("_", " ")
    types = [name for name in ("bedding", "foliation", "joint") if name in pttype]
    if pttype and not types:
        return None
    # Published maps draw these with the symbol for sloping layers but no number, so the dip
    # is unknown
    if dip == 0 and not re.search(r"\b(flat|horz|horizontal)\b", pttype):
        return None
    return {
        "type": " and ".join(types) or None,
        "strike": int(strike) % 360,
        "dip": int(dip),
        "overturned": bool(re.search(r"\b(ot|overturned)\b", pttype)),
        "approximate": bool(re.search(r"approx|estimated", pttype)),
    }


def features_from_file(path, attributes_for, layer=None):
    """GeoJSON features for the features in a file, like a shapefile, that attributes_for
    returns attributes for, given their properties. Files with more than one layer, like
    geodatabases, need the name of one"""
    if not os.path.exists(path):
        raise FileNotFoundError(f"No file at {path}")
    features = []
    with fiona.open(path, layer=layer) as records:
        for record in records:
            geometry = record["geometry"]
            attributes = geometry and attributes_for(record["properties"])
            if not attributes:
                continue
            # Shapefiles can have points with no location, which are at the lowest number there is
            if geometry["type"] == "Point" and min(geometry["coordinates"]) < -1e300:
                continue
            is_multi = geometry["type"].startswith("Multi")
            for coordinates in geometry["coordinates"] if is_multi else [geometry["coordinates"]]:
                features.append({
                    "type": "Feature",
                    "properties": attributes,
                    "geometry": {
                        "type": geometry["type"].removeprefix("Multi"),
                        "coordinates": coordinates,
                    },
                })
    return features


def faults_from_file(path, *, label="LTYPE", ltype=None, layer=None, **kwargs):
    """GeoJSON features for the faults in a file of lines with labels like ALACARTE's in the
    label field. If the file has nothing but one kind of fault and no labels, use ltype to say
    what they are, e.g. "thrust fault". Takes the same keyword arguments as
    fault_from_ltype"""
    return features_from_file(
        path, lambda props: fault_from_ltype(ltype or props.get(label), **kwargs), layer)


def faults_from_gems_file(path, *, label="Type", symbol="Symbol", layer=None, **kwargs):
    """GeoJSON features for the faults in the ContactsAndFaults of a source that follows GeMS,
    if it uses FGDC codes for symbols. label and symbol are the names of fields. Takes the same
    keyword arguments as fault_from_ltype"""
    return features_from_file(
        path,
        lambda props: fault_from_fgdc_symbol(props.get(label), props.get(symbol), **kwargs),
        layer
    )


def folds_from_file(path, *, label="LTYPE", layer=None):
    """GeoJSON features for the folds in a file of lines with labels like ALACARTE's in the
    label field"""
    return features_from_file(path, lambda props: fold_from_ltype(props.get(label)), layer)


def _number(value):
    """Some sources store numbers as text. None if it isn't a number"""
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def dips_from_file(
    path,
    *,
    label="PTTYPE",
    pttype=None,
    strike="STRIKE",
    dip="DIP",
    pttypes=None,
    unknown_dip=None,
    layer=None
):
    """GeoJSON features for the measurements in a file of points. label, strike, and dip are
    the names of fields. If the source records something other than strike from 0 to 360, like
    how far it rotated the symbol, strike can be a function that works out the strike from a
    point's properties. If the file has nothing but one kind of measurement and no labels, use
    pttype to say what they are, e.g. "foliation". See process_alacarte_structures for what to
    check first, and for pttypes and unknown_dip"""
    pttypes = pttypes or {}

    def attributes_for(props):
        point_type = pttype or (props.get(label) or "").strip()
        return dip_from_pttype(
            pttypes.get(point_type, point_type),
            _number(strike(props) if callable(strike) else props.get(strike)),
            None if props.get(dip) == unknown_dip else _number(props.get(dip))
        )

    return features_from_file(path, attributes_for, layer)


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


def _extract_e00s(pattern, uncompress):
    """Extract the e00 files or coverages that match a pattern and return the paths of the
    directories of shapefiles"""
    paths = sorted(glob(pattern))
    if not paths:
        raise ValueError(f"No files match {pattern}")
    if uncompress:
        uncompressed_paths = [f"{extless_basename(path)}-uncompressed.e00" for path in paths]
        for path, uncompressed_path in zip(paths, uncompressed_paths):
            if not os.path.isfile(uncompressed_path):
                call_cmd([E00CONV, path, uncompressed_path])
        paths = uncompressed_paths
    return [extract_e00(path) for path in paths]


def process_alacarte_structures(
    base_path,
    lines_path,
    structures_path,
    srs,
    *,
    upper_plate_side=None,
    upper_plate_types=FAULT_TYPES_WITH_UPPER_PLATE,
    pttypes=None,
    unknown_dip=None,
    uncompress_e00=False
):
    """Process the structures in USGS databases made with ALACARTE, which are ArcInfo
    coverages with the same labels for lines and points. Run this after process_usgs_source,
    which downloads and extracts the archive.

    Measurements are assumed to follow the right-hand rule, i.e. layers dip to the right of
    the direction of strike. Check that before using this for a source, e.g. by checking
    that layers on either side of a syncline dip toward it, or that the ticks on the symbols
    on the published map are on that side.

    Points with labels that aren't for layers of rock are left out, so check for labels that
    should be in pttypes, too.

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
      upper_plate_types (optional): Types of faults upper_plate_side applies to, if the
        published map only has triangles on some of them
      pttypes (optional): Labels of points that mean something else in this source, and the
        ALACARTE labels to use instead, e.g. {"inclined cleavage": "bedding"}
      unknown_dip (optional): Dip the source uses for measurements that don't have one
      uncompress_e00 (optional): Whether the e00 files are compressed
    """
    os.chdir(make_work_dir(base_path))
    faults = []
    folds = []
    dips = []
    for path in _extract_e00s(lines_path, uncompress_e00):
        faults += faults_from_file(
            os.path.join(path, "ARC.shp"),
            upper_plate_side=upper_plate_side,
            upper_plate_types=upper_plate_types
        )
    for path in _extract_e00s(structures_path, uncompress_e00):
        # Some sources only have one or the other
        arcs_path = os.path.join(path, "ARC.shp")
        points_path = os.path.join(path, "LAB.shp")
        if os.path.isfile(arcs_path):
            folds += folds_from_file(arcs_path)
        if os.path.isfile(points_path):
            dips += dips_from_file(points_path, pttypes=pttypes, unknown_dip=unknown_dip)
    write_structures("faults", faults, srs)
    write_structures("folds", folds, srs)
    write_structures("dips", dips, srs)
