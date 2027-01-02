"""Structures in the geologic maps of the Panamint Range and nearby by Joseph E. Andrew, which
all have the same fields"""

from .rocks.structures import (
    dip_from_pttype,
    fault_from_ltype,
    features_from_file,
    fold_from_ltype,
    write_structures,
)


def fault_from_properties(props):
    """Attributes of a fault from the properties of a line, or None if it isn't a fault"""
    if props["contact"] not in ("fault", "detachment"):
        return None
    # type has the type of fault, unless it has something about a contact instead, which
    # fault_from_ltype ignores. quality is like "approximate(?)"
    quality = (props["quality"] or "").replace("known", "certain").replace("(?)", " queried")
    slip = "right-lateral" if props["notes"] == "dex" else ""
    # There are no triangles, because the published maps weren't available to compare with.
    # Nearby measurements of faults suggest thrusts dip to the left of most lines, but only 71
    # of the 89 that are parallel to one do
    return fault_from_ltype(f"{props['type'] or ''} {slip} fault, {quality}")


def fold_from_properties(props):
    """Attributes of a fold from the properties of a line, or None if it isn't a fold"""
    if props["contact"] not in ("fold trace", "fold axis"):
        return None
    label = (props["type"] or "").replace("antiform", "anticline").replace("synform", "syncline")
    return fold_from_ltype(f"{label}, {props['quality'] or ''}")


def dip_from_properties(props):
    """Attributes of a strike and dip measurement from the properties of a point, or None if it
    measures something else or isn't on the published map.

    Strike follows the right-hand rule. 851 of the 994 measurements of a plane with a line on
    it, like the scratches on a fault, have a line that's only on the plane if they do, and
    only 18 have one that's only on it if they don't"""
    pttype = {
        "overbedding": "overturned bedding",
        "cleavage": "foliation",
    }.get(props["STRIKETYPE"], props["STRIKETYPE"])
    if not pttype or (props["Show"] or "").upper() != "Y":
        return None
    return dip_from_pttype(pttype, props["STRIKE"], props["DIP"])


def process_panamint_structures(prefix, srs):
    """Write the structures in <prefix>-contacts.shp and <prefix>-points.shp. Run this after
    process_usgs_source, which downloads and extracts the archive"""
    lines_path = f"{prefix}-contacts.shp"
    write_structures("faults", features_from_file(lines_path, fault_from_properties), srs)
    write_structures("folds", features_from_file(lines_path, fold_from_properties), srs)
    write_structures("dips", features_from_file(f"{prefix}-points.shp", dip_from_properties), srs)
