"""Functions for processing rock sources"""

import csv
import os
import re
from glob import glob
from string import ascii_lowercase, ascii_uppercase
import xml.etree.ElementTree as ET

import fiona

from .. import (
    call_cmd,
    download_file,
    extless_basename,
    extract_e00,
    log,
    make_work_dir,
    met2xml,
    polygonize_arcs,
    unzip
)
from ..proj import NAD27_UTM10_PROJ4, SRS
from .constants import *

# e00conv decompresses ArcInfo .e00 files. The default is relative to the source
# work dir (sources/work-<name>/, which callers os.chdir into); the Docker image
# overrides it with the absolute path to the binary it compiled.
E00CONV = os.environ.get(
    "UNDERFOOT_E00CONV", os.path.join("..", "..", "bin", "e00compr", "e00conv")
)


def _first_match_by_priority(patterns, text):
    """Search text with each pattern in order, returning the first match found.

    Unlike a single combined alternation, this makes the patterns' list order
    the match priority instead of letting it be overridden by where a given
    pattern happens to match in the text.
    """
    for pattern in patterns:
        match = pattern.search(text)
        if match:
            return match.group(0)
    return None


def lithology_from_text(text):
    """Extract normalized lithology from free text"""
    if not text:
        return
    lithology_match = _first_match_by_priority(LITHOLOGY_PRIORITY_PATTERNS, text)
    if lithology_match is None:
        lithology_match = LITHOLOGY_PATTERN.search(text)
        lithology_match = lithology_match[0] if lithology_match else None
    if lithology_match is None:
        lithology_match = LOW_PRIORITY_LITHOLOGY_PATTERN.search(text)
        lithology_match = lithology_match[0] if lithology_match else None
    lithology = (lithology_match or '').lower()
    if lithology in LITHOLOGY_SYNONYMS:
        return LITHOLOGY_SYNONYMS[lithology]
    return lithology


def formation_from_text(text):
    """Extract normalized formation from free text"""
    if not text:
        return
    # basically any proper nouns
    formation_matches = FORMATION_PATTERN.search(text)
    if formation_matches:
        return formation_matches.group(0).title()


def grouping_from_text(text):
    """Extract normalized grouping from free text"""
    if not text:
        return
    grouping_matches = GROUPING_PATTERN.search(text)
    if grouping_matches:
        return grouping_matches.group(0).title()


def rock_type_from_lithology(lithology):
    """Extract rock type from normalized lithology"""
    rock_type = ''
    lithology = lithology.lower()
    if lithology in IGNEOUS_ROCKS:
        rock_type = 'igneous'
    elif lithology in METAMORPHIC_ROCKS:
        rock_type = 'metamorphic'
    elif lithology in SEDIMENTARY_ROCKS:
        rock_type = 'sedimentary'
    return rock_type


def span_from_text(text):
    """Extract normalized geologic time span from free text"""
    if not text:
        return
    span_matches = SPAN_PATTERN.search(text.lower())
    if span_matches:
        return span_matches.group(1).lower()


def span_from_lithology(lithology):
    """Extract normalized geologic time span from normalized lithology"""
    if lithology in ("artificial", "water"):
        return "present"


def span_from_code(code):
    """Extract normalized geologic time span from map unit / code"""
    if code and len(code) <= 4:
        if code[0] == "K":
            return "cretaceous"
        if code[0] == "T":
            return "tertiary"
        if code[0] == "Q":
            return "quaternary"
        if code[0] == "J":
            return "jurassic"
        return "present"


def controlled_span_from_span(text):
    """
    Extract controlled geologic time span from free text.

    Unlike span_from_text, this attempts to make reasonable guesses about the
    meaning of terms like "early" or "upper"
    """
    if not text:
        return
    key = re.sub(r'\(.+?\)', "", text)
    key = re.sub(r'undivided', "", key)
    # Uncertainty, e.g. "Mesoproterozoic?", doesn't change the span
    key = key.replace("?", "")
    key = re.sub(r'\s+', " ", key)
    key = key.lower().strip()
    synonyms = {
      'present': 'holocene'
    }
    if key in synonyms and synonyms[key] in WIKI_SPANS:
        return synonyms[key]
    if key in WIKI_SPANS:
        return key
    key_sans_x_to_y = re.sub(
        r'(early|middle|late|lower|upper) (to|and) (early|middle|late|lower|upper)', "",
        key
    ).strip()
    if key_sans_x_to_y in WIKI_SPANS:
        return key_sans_x_to_y
    key_sans_lower = re.sub(r'early\s+', "lower ", key).strip()
    if key_sans_lower in WIKI_SPANS:
        return key_sans_lower
    key_sans_upper = re.sub(r'late\s+', "upper ", key).strip()
    if key_sans_upper in WIKI_SPANS:
        return key_sans_upper
    key_sans_subspan = re.sub(
        r'(upper|middle|lower|early|late)\s+', "",
        key
    ).strip()
    if key_sans_subspan in WIKI_SPANS:
        return key_sans_subspan
    # Split on (to|\-)
    matches = re.findall(r'([\s\w]+)\s+(to|\-|or|and\/or|and)\s+([\s\w]+)', key)
    if len(matches) > 0:
        # get controlled_span for each half
        start_span = controlled_span_from_span(matches[0][0])
        end_span = controlled_span_from_span(matches[0][2])
        if start_span and end_span:
            # Either half can be the older one, e.g. "Lower Ordovician and
            # Cambrian"
            start_start_age = max(SPANS[start_span][0], SPANS[end_span][0])
            end_end_age = min(SPANS[start_span][1], SPANS[end_span][1])
            # sort wiki spans by start_date asc, then the shortest first, so
            # e.g. the Paleozoic comes before the Phanerozoic, which also
            # begins with the Cambrian
            sorted_spans = sorted(
                [(k, SPANS[k][0], SPANS[k][1]) for k in SPANS],
                key=lambda s: (s[1], -s[2])
            )
            # find first span where start_age >= 1st half start age and end_age
            # <= 2nd half end age
            container_span = next(
                (
                    s for s in sorted_spans
                    if s[1] >= start_start_age and s[2] <= end_end_age
                ),
                None
            )
            if container_span:
                return container_span[0]


def span_ages(span):
    """
    Look up the ages of a normalized span, treating "latest" and "earliest"
    like "late" and "early" if the span isn't recognized as is
    """
    if span in SPANS:
        return SPANS[span]
    span = re.sub(r'\blatest\b', 'late', span)
    span = re.sub(r'\bearliest\b', 'early', span)
    return SPANS.get(span)


def widest_ages_from_span_names(text):
    """
    Return the minimum and maximum ages of all the spans named in some text,
    e.g. "Neogene, mostly Miocene", as a last resort for text that doesn't
    describe a single span or a range of them
    """
    ages = [
        SPANS[name.lower()] for name in SPAN_NAME_PATTERN.findall(text)
        if name.lower() in SPANS
    ]
    if not ages:
        return (None, None)
    return (min(age[1] for age in ages), max(age[0] for age in ages))


def ages_from_span(span):
    """
    Parses a text description of a time span using the names of geologic
    periods, epochs, and other time spans into a list of minimum, maximum, and
    estimated age in years BCE

    >>> ages_from_span("Cretaceous")
    (66000000.0, 145000000.0, 105500000)
    """
    if ";" in span:
        for piece in span.split(";"):
            ages = ages_from_span(piece)
            if ages and None not in ages:
                return ages
    min_age = None
    max_age = None
    est_age = None
    span_to_span_pattern = r'(.+)\s+?(to|\-|and)\s+?(.+)'
    part_to_part_span_pattern = (
        r'(?P<part1>\w+)\s+?(to|\-|and)\s+?(?P<part2>\w+)\s+(?P<span>\w+)'
    )
    ma_range_pattern = r'(\d+(?:\.\d+)?)\s*[–—-]\s*(\d+(?:\.\d+)?)\s*ma\b'
    if span is None:
        return (min_age, max_age, est_age)
    span = span.lower()
    if NEGATION_PATTERN.search(span):
        log(f"Not inferring ages from {span!r} because it excludes part of itself")
        return (min_age, max_age, est_age)
    ma_range_match = re.search(ma_range_pattern, span)
    span = span.replace('undivided', '')
    span = re.sub(r'\(.+\)', '', span).strip()
    span = span.replace('?-', ' -')
    span = span.replace('?', '')
    span = re.sub(r"\-\s*$", "", span)
    span = re.sub(r"^\s*-", "", span)
    span = span.strip()
    if len(span) == 0:
        return (min_age, max_age, est_age)
    ages = span_ages(span)
    if ages:
        max_age = ages[0]
        min_age = ages[1]
    else:
        min_ages = None
        max_ages = None
        if match := re.match(span_to_span_pattern, span):
            min_ages = span_ages(match[1])
            max_ages = span_ages(match[3])
        if not min_ages or not max_ages:
            if match := re.match(part_to_part_span_pattern, span):
                part1 = f"{match.group('part1')} {match.group('span')}".lower()
                part2 = f"{match.group('part2')} {match.group('span')}".lower()
                min_ages = span_ages(part1)
                max_ages = span_ages(part2)
        if min_ages and max_ages:
            # Spans might go from young to old or old to young
            min_age = min(min_ages[1], max_ages[1])
            max_age = max(min_ages[0], max_ages[0])
        elif min_ages:
            min_age = min_ages[1]
        elif max_ages:
            max_age = max_ages[0]
    # Fall back to explicit ages in millions of years, e.g. "late Oligocene,
    # 26–29 Ma"
    if (min_age is None or max_age is None) and ma_range_match:
        min_age, max_age = sorted(float(age) * 1000000 for age in ma_range_match.groups())
    # Fall back to the widest ages of every span named in the text, e.g.
    # "Neogene, mostly Miocene"
    if min_age is None or max_age is None:
        names_min_age, names_max_age = widest_ages_from_span_names(span)
        if names_min_age is not None and names_max_age is not None:
            min_age, max_age = names_min_age, names_max_age
    if min_age is not None and max_age is not None:
        est_age = int((min_age + max_age) / 2.0)
    return (min_age, max_age, est_age)


def span_from_usgs_code(code):
    """
    Derive a span from a USGS geologic map unit code

    USGS geologic data has a convention of using the first letter (or two) to
    indiciate the age of the unit, roughly corresponding to the symbols at
    https://ngmdb.usgs.gov/fgdc_gds/geolsymstd/fgdc-geolsym-sec32.pdf
    """
    mapping = {
        "Cz": "cenozoic",
        "Q": "quaternary",
        "T": "tertiary",
        "N": "neogene",
        "Pe": "paleogene",
        "Mz": "mesozoic",
        "K": "cretaceous",
        "J": "jurassic",
        "Tr": "triassic",
        "Pz": "paleozoic",
        "P": "permian",
        "C": "carboniferous",
        # "P": "pennsylvanian", # not sure how to render this symbol
        "M": "mississippian",
        "D": "devonian",
        "S": "silurian",
        "O": "ordovician",
        # "C": "Cambrian"
        "pC": "precambrian",
        # "P": "proterozoic",
        "Z": "late proterozoic",
        "Y": "middle proterozoic",
        "Y3": "late middle proterozoic",
        "Y2": "middle middle proterozoic"
    }
    for prefix, span in mapping.items():
        if re.match(rf"^{prefix}", code):
            return span

def metadata_from_usgs_met(path):
    """Parse metadata from a USGS met file

    USGS geologic databases seem to come with a somewhat machine-readable
    document with a .met extension that contains information about the
    geological units in the database. This method tries to convert that
    document into an array of arrays suitable for use in underfoot. It's not
    going to do a perfect job for every such document, but it will get you part
    of the way there.
    """
    data = [METADATA_COLUMN_NAMES.copy()]
    xml_path = met2xml(path)
    tree = ET.parse(xml_path)
    enumerated_domain_xpath = './/Attribute[Attribute_Label="PTYPE"]//Enumerated_Domain'
    for enumerated_domain in tree.iterfind(enumerated_domain_xpath):
        row = {col: None for col in METADATA_COLUMN_NAMES}
        edv = enumerated_domain.find('Enumerated_Domain_Value')
        edvd = enumerated_domain.find('Enumerated_Domain_Value_Definition')
        if edv is None or edvd is None:
            continue
        row['code'] = edv.text
        row['title'] = edvd.text
        if row['code'] is None or row['title'] is None:
            continue
        row['title'] = re.sub(r"\n", " ", row['title'])
        row['lithology'] = lithology_from_text(row['title'])
        row['formation'] = formation_from_text(row['title'])
        row['rock_type'] = rock_type_from_lithology(row['lithology'])
        row['span'] = span_from_text(row['title'])
        if not row['span']:
            row['span'] = span_from_lithology(row['lithology'])
        if not row['span']:
            row['span'] = span_from_code(row['code'])
        row['min_age'], row['max_age'], row['est_age'] = ages_from_span(
            row['span']
        )
        row['controlled_span'] = controlled_span_from_span(row['span'])
        if row['controlled_span'] and not row['min_age']:
            row['min_age'], row['max_age'], row['est_age'] = ages_from_span(
                row['controlled_span']
            )
        data.append([row[col] for col in METADATA_COLUMN_NAMES])
    return data


def metadata_from_csv(infile_path, mapping):
    """
    Return a CSV with metadata extracted from an existing CSV. Mapping uses
    controlled metadata col names for keys. Values can either be the
    attribute names in the source data to use, or callables that take the
    entire source row as an argument.
    """
    outfile_path = "metadata_from_csv.csv"
    with open(infile_path, encoding="utf-8") as infile:
        reader = csv.DictReader(infile)
        with open(outfile_path, 'w', encoding="utf-8") as outfile:
            writer = csv.DictWriter(
                outfile,
                fieldnames=mapping.keys(),
                extrasaction='ignore'
            )
            writer.writeheader()
            for row in reader:
                new_row = {}
                for key, value in mapping.items():
                    # If the mapping value is callable, use it to extract the
                    # mapped value out of the row
                    if callable(value):
                        new_row[key] = value(row)
                    else:
                        new_row[key] = row[value]
                writer.writerow(new_row)
    return outfile_path


def gems_description_with_subunits(dmu_row, dmu_rows):
    """
    Return the description of a row in a GeMS DescriptionOfMapUnits table,
    completed with the names and codes of its subunits if it ends by
    introducing them, e.g. "Unit is mapped separately as:". In the source the
    subunits are the rows below it in the DMU hierarchy, but we display each
    unit on its own.
    """
    description = (dmu_row.get("Descr") or "").rstrip()
    hkey = dmu_row.get("HKey")
    if not description.endswith(":") or not hkey:
        return description
    depth = hkey.count("-") + 1
    subunits = [
        f"{row['FullName']} ({row['MapUnit']})" if row.get("MapUnit") else row["FullName"]
        for row in dmu_rows
        if (row.get("HKey") or "").startswith(f"{hkey}-")
        and row["HKey"].count("-") == depth
    ]
    if not subunits:
        return description
    return f"{description} {'; '.join(subunits)}."


def override_metadata_from_csv(infile_path, overrides_path):
    """
    Return a CSV with metadata from an existing CSV, overridden by non-blank
    values in rows with the same code in an overrides CSV, e.g. to fix
    lithologies that can't be inferred from the text
    """
    with open(overrides_path, encoding="utf-8") as overrides_file:
        reader = csv.DictReader(overrides_file)
        override_fieldnames = reader.fieldnames
        overrides = {row["code"]: row for row in reader}
    overridden_codes = set()
    outfile_path = "metadata_with_overrides.csv"
    with open(infile_path, encoding="utf-8") as infile:
        reader = csv.DictReader(infile)
        fieldnames = reader.fieldnames + [
            col for col in override_fieldnames if col not in reader.fieldnames
        ]
        with open(outfile_path, 'w', encoding="utf-8") as outfile:
            writer = csv.DictWriter(outfile, fieldnames=fieldnames)
            writer.writeheader()
            for row in reader:
                if override := overrides.get(row["code"]):
                    row.update({col: val for col, val in override.items() if val})
                    overridden_codes.add(row["code"])
                writer.writerow(row)
    for code in overrides.keys() - overridden_codes:
        log(f"  Override for {code!r} doesn't match any unit")
    return outfile_path


def _warn_about_ambiguous_codes(
    polygons_path, layer, polygons_join_col, metadata_path, metadata_join_col
):
    """Flag polygons with multiple case-insensitive matches and no exact match."""
    # SQLite's NOCASE collation only folds ASCII letters.
    nocase = str.maketrans(ascii_uppercase, ascii_lowercase)
    spellings = {}
    with open(metadata_path, encoding="utf-8") as metadata:
        for row in csv.DictReader(metadata):
            if code := row[metadata_join_col]:
                spellings.setdefault(code.translate(nocase), set()).add(code)
    ambiguous = {key: values for key, values in spellings.items() if len(values) > 1}
    if not ambiguous:
        return
    with fiona.open(polygons_path, layer=layer, ignore_geometry=True) as polygons:
        # Field names, unlike their values, are case-insensitive in SQL.
        field = next(name for name in polygons.schema["properties"]
                     if name.lower() == polygons_join_col.lower())
        codes = {feature["properties"][field] for feature in polygons}
    for code in sorted(c for c in codes if isinstance(c, str)):
        matches = ambiguous.get(code.translate(nocase))
        if matches and code not in matches:
            log(f"  Ambiguous metadata match for {polygons_join_col} {code!r} "
                f"in {os.path.abspath(polygons_path)}. Check case against {sorted(matches)}.")


def join_polygons_and_metadata(
    polygons_path,
    metadata_path,
    output_path="units.geojson",
    polygons_join_col="PTYPE",
    polygons_table_name=None,
    metadata_join_col="code",
    output_format="GeoJSON"
):
    """Prefer an exact code match, ignoring case only for a unique spelling."""
    polygons_table_name = polygons_table_name or extless_basename(
        polygons_path)
    metadata_layer_name = extless_basename(metadata_path)
    _warn_about_ambiguous_codes(
        polygons_path, polygons_table_name, polygons_join_col, metadata_path, metadata_join_col
    )
    # Keep the first CSV row per exact code before counting spellings. This
    # keeps OCw and Ocw distinct in Vermont while allowing case differences
    # between the shapefiles and CSVs for Nevada and Washington.
    columns = ", ".join(f"m.{name}" for name in METADATA_COLUMN_NAMES)
    sql = f"""
      WITH ranked AS (
        SELECT *, ROW_NUMBER() OVER (
          PARTITION BY "{metadata_join_col}" ORDER BY rowid
        ) AS position
        FROM "{metadata_path}"."{metadata_layer_name}"
      ), metadata AS (
        SELECT *, COUNT(*) OVER (
          PARTITION BY "{metadata_join_col}" COLLATE NOCASE
        ) AS spelling_count
        FROM ranked WHERE position = 1
      )
      SELECT p.geometry, {columns}
      FROM "{polygons_table_name}" AS p
      LEFT JOIN metadata AS m
        ON p."{polygons_join_col}" = m."{metadata_join_col}" COLLATE NOCASE
        AND (m.spelling_count = 1 OR p."{polygons_join_col}" = m."{metadata_join_col}")
    """
    call_cmd(["rm", "-f", output_path])
    call_cmd([
      "ogr2ogr",
      "-dialect", "SQLite",
      "-sql", sql.replace("\n", " "),
      "-nln", polygons_table_name,
      "-f", output_format,
      output_path,
      polygons_path
    ])
    return output_path


def infer_metadata_from_csv_row(row, lithology_from_description=False):
    """Infer metadata from a row in a metadata file"""
    csv_lithology = row.get("lithology")
    csv_title = row.get("title")
    csv_description = row.get("description")
    if csv_lithology and csv_lithology not in LITHOLOGIES:
        if csv_lithology in LITHOLOGY_SYNONYMS:
            row["lithology"] = LITHOLOGY_SYNONYMS[csv_lithology]
        else:
            raise ValueError(f"Metadata CSV specified an unrecognized lithology: '{csv_lithology}'")
    if not row.get('lithology') or len(row['lithology']) == 0:
        if lithology_from_description:
            row['lithology'] = lithology_from_text(csv_description)
        else:
            row['lithology'] = lithology_from_text(csv_title)
    if not row.get('lithology') or len(row['lithology']) == 0:
        row['lithology'] = lithology_from_text(csv_title)
    if not row.get('lithology') or len(row['lithology']) == 0:
        row['lithology'] = lithology_from_text(csv_description)
    # Sources that follow the GeMS schema classify units with a controlled
    # GeoMaterial vocabulary, usually less specific than what the text gives us
    if not row.get('lithology') and row.get('geomaterial'):
        row['lithology'] = lithology_from_text(row['geomaterial'])
    row['span'] = row.get('span')
    if not row.get('span') or len(row['span']) == 0:
        row['span'] = span_from_text(csv_title)
    if not row['span'] and row['lithology']:
        row['span'] = span_from_lithology(row['lithology'])
    if not row.get('span') and row.get('code'):
        row['span'] = span_from_code(row['code'])
    row['controlled_span'] = controlled_span_from_span(row['span'])
    row['formation'] = formation_from_text(csv_title)
    if row['lithology']:
        row['rock_type'] = rock_type_from_lithology(
            row['lithology']
        )
    # Ages the source specifies, e.g. in an overrides CSV, win over anything we
    # infer from the span, which lets you fix ages without rewriting the span
    supplied_ages = {
        col: row.get(col) for col in ("min_age", "max_age", "est_age") if row.get(col)
    }
    if row['span']:
        row['min_age'], row['max_age'], row['est_age'] = ages_from_span(row['span'])
    row.update(supplied_ages)
    if 'est_age' not in supplied_ages and row.get('min_age') and row.get('max_age'):
        row['est_age'] = int((float(row['min_age']) + float(row['max_age'])) / 2.0)
    return row


def infer_metadata_from_csv(infile_path, lithology_from_description=False):
    """Fill in missing metadata columns in a CSV

    The metadata file *can* have every column, but in general it just has the
    info that can't be inferred and we infer the rest from the title and
    description.
    """
    outfile_path = "data.csv"
    with open(infile_path, encoding="utf-8") as infile:
        reader = csv.DictReader(infile)
        with open(outfile_path, 'w', encoding="utf-8") as outfile:
            writer = csv.DictWriter(
                outfile,
                fieldnames=METADATA_COLUMN_NAMES,
                extrasaction='ignore'
            )
            writer.writeheader()
            for row in reader:
                row = infer_metadata_from_csv_row(
                    row,
                    lithology_from_description=lithology_from_description
                )
                writer.writerow(row)
                uncertain_row = row.copy()
                uncertain_row['code'] = f"{row['code']}?"
                uncertain_row['title'] = f"[?] {row['title']}"
                uncertain_row['description'] = f"[UNCERTAIN] {row['description']}"
                writer.writerow(uncertain_row)
    return outfile_path


def convert_e00_to_shapefiles(
    e00_path,
    uncompress_e00=False,
    skip_polygonize_arcs=False,
    polygon_pattern=None
):
    """Convert an ESRI E00 file to an array of shapefile paths"""
    log("CONVERTING E00 TO SHAPEFILES...")
    polygon_paths = []
    for path in glob(e00_path):
        if uncompress_e00:
            uncompressed_e00_path = "uncompressed.e00"
            if not os.path.isfile(uncompressed_e00_path):
                log("\tUncompressing e00")
                call_cmd([
                    E00CONV,
                    path,
                    uncompressed_e00_path
                ])
                path = uncompressed_e00_path
        log("\tExtracting e00...")
        shapefiles_path = extract_e00(path)
        log(f"\tshapefiles_path: {shapefiles_path}")
        log("\tPolygonizing arcs...")
        if skip_polygonize_arcs:
            polygon_paths.append(os.path.join(shapefiles_path, "PAL.shp"))
        elif polygon_pattern:
            polygon_paths.append(polygonize_arcs(
                shapefiles_path,
                polygon_pattern=polygon_pattern
            ))
        else:
            polygon_paths.append(polygonize_arcs(shapefiles_path))
    return polygon_paths


def convert_geodatabase_to_shapefiles(gdb_path, layer_name):
    """Convert a layer in an ESRI Personal Geodatabase (MDB) or File
    Geodatabase (GDB) to an array of shapefile paths"""
    log("CONVERTING GEODATABASE TO SHAPEFILES...")
    shp_path = f"{layer_name}.shp"
    call_cmd(["ogr2ogr", "-overwrite", shp_path, gdb_path, layer_name])
    return [shp_path]


def csv_from_layer(path, layer_name):
    """Export a layer, e.g. a table in a geodatabase, to a CSV file"""
    csv_path = f"{layer_name}.csv"
    call_cmd(["rm", "-f", csv_path])
    call_cmd(["ogr2ogr", "-f", "CSV", csv_path, path, layer_name])
    return csv_path


def apply_join_col_modifier(shapefile_path, join_col, join_col_modifier):
    """Apply a lambda to modify the join column in a shapefile"""
    output_path = f"{extless_basename(shapefile_path)}_mod.shp"
    schema = {
      'geometry': 'Polygon',
      'properties': {
        join_col: 'str'
      }
    }
    with fiona.collection(output_path, "w", "ESRI Shapefile", schema) as output_shapefile:
        with fiona.open(shapefile_path) as input_shapefile:
            for shape in input_shapefile:
                output_shapefile.write({
                    "properties": {
                      join_col: join_col_modifier(shape["properties"][join_col])
                    },
                    "geometry": shape["geometry"]
                })
    return output_path


def process_usgs_source(
    base_path,
    url,
    extracted_file_path,
    polygon_pattern=None,
    srs=NAD27_UTM10_PROJ4,
    metadata_csv_path=None,
    polygons_join_col="PTYPE",
    skip_polygonize_arcs=False,
    uncompress_e00=False,
    # As opposed to gunzip
    use_unzip=False,
    layer_name=None,
    join_col_modifier=None,
    mappable_metadata_csv_path=None,
    mappable_metadata_mapping=None,
    mappable_metadata_layer_name=None,
    metadata_overrides_csv_path=None,
    lithology_from_description=False,
):
    """Process units from a USGS Arc Info, MDB, or GDB archive given a couple
    configurations.

    Args:
      base_path: path to the source module's __init__.py
      url: URL of the gzipped tarball
      extracted_file_path: Relative path to the extracted file containing the
        geodata, e.g. an e00 file. For 7z archives (including ArcGIS map
        packages, .mpk), only this path is extracted
      polygon_pattern (optional): Pattern to use when finding the polygon ID
        column in the e00 arcs
      srs (optional): Proj4 coordinate reference string for the geodata.
        Default is NAD27 UTM Zone 10
      metadata_csv_path: Full path to a CSV containing transcribed metadata for
        the map units. Default behavior is to try and import unit titles
      polygons_join_col: Name of the column to dissolve polygons by and to join
        them to the units column in the metadata
      skip_polygonize_arcs: If ogr2ogr successfully creates a useable polygon
        shapefile in PAL.shp, then we don't need to polygonize arcs, but this
        usually isn't the case. Default value is false.
      uncompress_e00: If the e00 is itself compressed, uncompress it with
        e00conv. Default is false.
      layer_name: Layer to pull out of extracted file if it contains multiple;
        required for MDB and GDB
      mappable_metadata_layer_name: Table in the geodatabase at
        extracted_file_path to use instead of mappable_metadata_csv_path, e.g.
        DescriptionOfMapUnits in sources that follow the GeMS schema. Requires
        mappable_metadata_mapping
      metadata_overrides_csv_path: Full path to a CSV with a code column and
        any other metadata columns whose non-blank values override the mappable
        metadata before inference, e.g. to fix lithologies. Requires
        mappable_metadata_mapping
    """
    work_path = make_work_dir(base_path)
    os.chdir(work_path)
    download_path = os.path.basename(url)
    # download the file if necessary
    if not os.path.isfile(download_path):
        log(f"DOWNLOADING {url}")
        download_file(url)

    # extract the archive if necessary
    if len(glob(extracted_file_path)) == 0:
        log("EXTRACTING ARCHIVE...")
        if (
            ".tar.gz" in download_path
            or ".tgz" in download_path
            or ".tar.Z" in download_path
        ):
            call_cmd(["tar", "xzvf", download_path])
        elif download_path.endswith((".7z", ".mpk")):
            # ArcGIS map packages are 7z archives that can bundle large
            # datasets we don't need, so just extract the one we do
            call_cmd(["7z", "x", "-y", download_path, extracted_file_path])
        elif use_unzip:
            unzip(download_path)
        else:
            copy_path = download_path + "-copy"
            call_cmd(["cp", download_path, copy_path])
            call_cmd(["gunzip", download_path])
            call_cmd(["cp", copy_path, download_path])
            call_cmd(["rm", copy_path])

    # convert the Arc Info coverages to shapefiles
    extracted_polygons_path = "extracted_polygons.shp"
    if not os.path.isfile(extracted_polygons_path):
        if (
            extracted_file_path.endswith(".e00")
            or os.path.isfile(os.path.join(extracted_file_path, "pal"))
        ):
            polygon_paths = convert_e00_to_shapefiles(
                extracted_file_path,
                uncompress_e00=uncompress_e00,
                skip_polygonize_arcs=skip_polygonize_arcs,
                polygon_pattern=polygon_pattern
            )
        elif extracted_file_path.endswith((".mdb", ".gdb")):
            polygon_paths = convert_geodatabase_to_shapefiles(
                extracted_file_path,
                layer_name
            )
        elif extracted_file_path.endswith(".shp"):
            polygon_paths = [extracted_file_path]
        else:
            raise ValueError(f"Can't convert {extracted_file_path}")
        log("MERGING SHAPEFILES...")
        call_cmd(["ogr2ogr", "-overwrite", extracted_polygons_path, polygon_paths.pop()])
        for path in polygon_paths:
            call_cmd(["ogr2ogr", "-update", "-append", extracted_polygons_path, path])

    # dissolve all the shapes by polygons_join_col and project them into Google Mercator
    log("DISSOLVING SHAPES AND REPROJECTING...")
    final_polygons_path = "polygons.shp"
    call_cmd([
        "ogr2ogr",
        "-s_srs", srs,
        "-t_srs", SRS,
        final_polygons_path, extracted_polygons_path,
        "-overwrite",
        "-dialect", "sqlite",
        "-sql",
        f"SELECT {polygons_join_col},ST_Union(geometry) as geometry "
        f"FROM '{extless_basename(extracted_polygons_path)}' "
        f"WHERE {polygons_join_col} IS NOT NULL AND {polygons_join_col} != ''"
        f"GROUP BY {polygons_join_col}"
    ])

    if join_col_modifier:
        final_polygons_path = apply_join_col_modifier(
            final_polygons_path, polygons_join_col, join_col_modifier
        )

    log("EXTRACTING METADATA...")
    metadata_path = "data.csv"
    globs = glob(os.path.join(os.path.dirname(extracted_file_path), "*.met"))
    met_path = globs[0] if globs else None
    if mappable_metadata_layer_name:
        mappable_metadata_csv_path = csv_from_layer(
            extracted_file_path,
            mappable_metadata_layer_name
        )
    if metadata_csv_path:
        metadata_path = infer_metadata_from_csv(
            metadata_csv_path,
            lithology_from_description=lithology_from_description
        )
        if met_path:
            fill_in_custom_metadata_from_met(met_path, metadata_path)
    elif mappable_metadata_csv_path and mappable_metadata_mapping:
        mappable_metadata_path = metadata_from_csv(
            mappable_metadata_csv_path,
            mappable_metadata_mapping
        )
        if metadata_overrides_csv_path:
            mappable_metadata_path = override_metadata_from_csv(
                mappable_metadata_path,
                metadata_overrides_csv_path
            )
        metadata_path = infer_metadata_from_csv(
            mappable_metadata_path,
            lithology_from_description=lithology_from_description
        )
    elif met_path:
        data = metadata_from_usgs_met(met_path)
        with open(metadata_path, "w", encoding="utf-8") as metadata_file:
            csv.writer(metadata_file).writerows(data)
    else:
        # write an empty metadata csv file
        data = [METADATA_COLUMN_NAMES]
        with open(metadata_path, "w", encoding="utf-8") as metadata_file:
            csv.writer(metadata_file).writerows(data)

    log("CHECKING LITHOLOGY COVERAGE...")
    with open(metadata_path, encoding="utf-8") as metadata_file:
        reader = csv.DictReader(metadata_file)
        missing = [
            row for row in reader
            if not row.get('lithology') and not row['code'].endswith('?')
        ]
    if missing:
        log(f"  {len(missing)} unit(s) without lithology:")
        for row in missing:
            log(f"    {row['code']!r}: {row['title']}")
    else:
        log("  All units have lithology.")

    log("JOINING METADATA...")
    join_polygons_and_metadata(final_polygons_path, metadata_path,
      polygons_join_col=polygons_join_col)

    log("COPYING CITATION")
    call_cmd([
      "cp",
      os.path.join(os.path.dirname(base_path), "citation.json"),
      os.path.join(work_path, "citation.json")
    ])


def fill_in_custom_metadata_from_met(met_path, metadata_path):
    """Fill gaps in existing metadata file with USGS metadata file"""
    met_data = metadata_from_usgs_met(met_path)
    hashed_met_data = {}
    for row in met_data:
        hashed_met_data[row[0]] = dict(zip(METADATA_COLUMN_NAMES, row))
    with open(metadata_path, 'r', encoding="utf-8") as infile:
        reader = csv.DictReader(infile)
        outfile_path = "temp.csv"
        with open(outfile_path, 'w', encoding="utf-8") as outfile:
            writer = csv.DictWriter(
                outfile,
                fieldnames=METADATA_COLUMN_NAMES,
                extrasaction='ignore'
            )
            writer.writeheader()
            for row in reader:
                met_row = hashed_met_data.get(row['code'], None)
                for col in METADATA_COLUMN_NAMES:
                    if (
                        (not row[col] or len(row[col]) == 0)
                        and met_row
                        and met_row[col]
                    ):
                        row[col] = met_row[col]
                    writer.writerow(row)
        os.rename(outfile_path, metadata_path)
