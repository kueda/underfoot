# underfoot data
Data prep for [Underfoot](../README.md): Python scripts that download geologic and hydrologic sources, process them in PostGIS, and build the map packs that the [web app](../web/) displays.

## Setup
You'll need [Docker](https://docs.docker.com/get-docker/) (Docker Desktop on macOS or Windows).
```bash
git clone https://github.com/kueda/underfoot.git
cd underfoot/data

docker compose build
docker compose up -d db     # Postgres, reachable from the host at localhost:5433
docker compose run --rm app python packs.py us-ca-oakland
```

The database lives in the `pgdata` Docker volume and survives `docker compose
down`. To inspect it in QGIS or `psql`, connect to host `localhost`, port
`5433`, databases `underfoot` and `underfoot_osm`, user/password
`underfoot` / `underfoot`.

There is a `Makefile` for the common commands: `make build`, `make shell`, `make
pack PACK=us-ca-oakland`, `make test`.

### Running without Docker
The pipeline runs on any Linux host with PostgreSQL/PostGIS 16 and GDAL >= 3.8.
Install the apt packages from the `Dockerfile`'s `runtime` stage plus `golang-go
libleveldb-dev libgeos-dev build-essential`, run `./setup` to build `bin/imposm`
and `bin/e00compr` and create the venv, and export `PGHOST` / `PGUSER` /
`PGPASSWORD`. This is not supported directly on macOS.

# Adding Sources

Each source is an executable Python script that creates a directory at `sources/work-SCRIPT_NAME` containing data in a standardized format that can be synthesized. Rocks and water sources have different requirements.

Some water sources don't need a script. `water.py` handles `nhdplus_*` (NHDPlus HR, e.g. `nhdplus_h_1805_hu4`) and `tiger_water_<fips>` (TIGER water for a single county, e.g. `tiger_water_06001`) using only the identifier, so you can list them in a pack's `water` sources as is. Only write a script for a water source that needs custom processing or combines several counties, like `tiger_ny_water`.

## Rocks

1. A GeoJSON filed named `units.geojson` that contains all the geological map units, each of which contains the following properties:
    1. `code`: Code used to label the unit
    1. `title`
    1. `description`
    1. `lithology`: rocks included in this unit
    1. `rock_type`: igneous, sedimentary, or metamorphic
    1. `formation`
    1. `grouping`: i.e. the group, e.g. Franciscan Complex 
    1. `span`: geologic time span of unit formation, e.g. Cretaceous, extracted from source but generally verbatim
    1. `controlled_span`: geologic time span of unit based on a controlled vocabulary dereived from the [Wikipedia "Period start" template](https://en.wikipedia.org/w/index.php?title=Template:Period_start&action=edit)
    1. `min_age`: Minimum age of the unit
    1. `max_age`: Maximum age of the unit
    1. `est_age`: Estimated age of the unit
1. A JSON file named `citation.json` containing a single-item array of [CSL Data](https://github.com/citation-style-language/schema/blob/master/csl-data.json) items of the kind exported from Zotero.

1. Optionally, GeoJSON files of geologic structures, if the source has them. `process_alacarte_structures` in `sources/util/rocks/structures.py` writes these for USGS databases made with ALACARTE. Its docstring explains what to check before using it for another source. For shapefiles and geodatabases, use `faults_from_file`, `folds_from_file`, and `dips_from_file` in the same module with `write_structures`, like `sources/sim3002` does. For sources that follow GeMS and use FGDC codes for symbols, `faults_from_gems_file` reads how certain each fault is from its code. `process_usgs_states` in `sources/util/usgs_states.py` writes faults, and a few folds, for the statewide USGS sources.
    1. `faults.geojson`: `LineString`s with the following properties. Which side is left or right depends on the direction of the line, so don't reverse them.
        1. `type`: `thrust`, `reverse`, `normal`, `strike-slip`, or null if the source doesn't say
        1. `slip`: `right-lateral`, `left-lateral`, or null
        1. `certainty`: how sure the source is of the location, one of `certain`, `approximate`, `inferred`, `concealed`, or null
        1. `queried`: boolean, whether the source marks it as questionable
        1. `dip_side`: for a thrust or reverse fault, `left` or `right`, the side that was pushed up and over the other, which is also the way the fault dips. Null if you haven't confirmed it, e.g. by comparing with the triangles on the published map
    1. `folds.geojson`: `LineString`s along the axes of folds
        1. `type`: `anticline` or `syncline`
        1. `certainty`: same as for faults
        1. `overturned`: boolean
    1. `dips.geojson`: `Point`s where the strike and dip of rock layers were measured
        1. `type`: what was measured, e.g. `bedding`, `foliation`, or `joint`
        1. `strike`: degrees clockwise from north, following the right-hand rule, i.e. the layers dip to the right of this direction
        1. `dip`: degrees down from horizontal
        1. `overturned`: boolean
        1. `approximate`: boolean

## Water

1. A [GeoPackage](https://www.geopackage.org/) named `waterbodies.gpkg` containing a single `waterbodies` layer with the following properties:
    1. `waterbody_id`: unique identifier within this file
    1. `source_id`: unique identifier provided by the source
    1. `source_id_attr`: name of the attribute the `source_id` was derived from
    1. `name`
    1. `type`: type of waterbody, one of
        1. `treatment`
        1. `storage`
        1. `evaporator`
        1. `swamp/marsh`
        1. `reservoir`
        1. `lake/pond`
        1. `foreshore`
        1. `floodplain`
        1. `stream/river`
    1. `is_natural`: boolean indicating whether or not the body was made by humans
    1. `permanence`: `perennial` or `ephemeral`
    1. `geom`: `MultiPolygon` geometry
1. A [GeoPackage](https://www.geopackage.org/) named `waterways.gpkg` containing a single `waterways` layer with the following properties:
    1. TODO
1. A [GeoPackage](https://www.geopackage.org/) named `watersheds.gpkg` containing a single `watersheds` layer with the following properties:
    1. TODO
1. Optionally, a CSV named `waterways-flow.csv` describing the direction of flow in the `waterways`. Each segment flows into the one whose `hydroseq` matches its `dnhydroseq`, following the main path where a waterway splits. `water.py` uses it to label `waterways` with `flow_pre` and `flow_upstream` so the app can trace flow up and downstream.
    1. `source_id`: the waterway's `source_id`
    1. `hydroseq`: a number identifying the segment, unique across all sources, e.g. NHDPlus's `HydroSeq`
    1. `dnhydroseq`: the `hydroseq` of the segment downstream, or 0 if there isn't one
1. A JSON file named `citation.json` containing a single-item array of [CSL Data](https://github.com/citation-style-language/schema/blob/master/csl-data.json) items of the kind exported from Zotero.

Sources can be single scripts or modules. Preferrably they will contain as little data as possible and instead download and transorm open data from the Internet, e.g. USGS publications, though some data will probably be necessary since few sources are fully machine-readable. There are numerous helper methods for writing source scripts in the `sources/util` module.

If you'd like to contribute a source, please file an issue first proposing a new source, and if we agree it should be added, work on a feature branch in your own fork and issue a pull request when it's ready. If that sounds like too much coding, file an issue anyway and I might put together a script if you perform some of the digitization / transcription.

# Adding Packs

A pack is a `packs/<id>.json` file listing the rocks and water sources to build and some metadata. Don't write it by hand; `create_pack.py` runs the sources, computes the boundary, finds the OSM and water sources that cover it, and writes the JSON and a boundary GeoJSON:

```bash
docker compose run --rm app python create_pack.py sim3040 sim3151 \
    --id us-ca-darwin-hills \
    --name "Darwin Hills, CA, USA" \
    --description "Surficial and bedrock geology of the Darwin Hills area, Inyo County" \
    --admin1 "United States" \
    --admin2 "California"
```

Run `create_pack.py --help` for the options, or `-i` to be prompted for each one.

## Pack IDs

The ID is `<country>-<state>[-<area>]`, all lowercase, e.g. `us` + `ca` + `sfba`. The web app uses it to nest packs in its Packs dialog:

- The first two segments are the country and state levels, and `--admin1` and `--admin2` (full names, e.g. "United States" and "California") label them. `cr` would be a country-level pack and `us-ca` a state-level one.
- Everything after the state is the pack's name, so hyphens there do not add levels. `us-ca-central-coast` sits directly under `us-ca`, not under a "central" level.
- A pack sits under the longest other pack ID that is a prefix of its own, so `us-ca-oakland` sits under `us-ca` if that pack exists. The packs above don't have to exist: `us-wy-tetons` still appears under "United States" and "Wyoming" with no `us` or `us-wy` pack, named from its `--admin1` and `--admin2`, so set those carefully.
- Don't give an unrelated pack an ID that is a prefix of another's (`us-ca-central` next to `us-ca-central-coast`), or it will adopt that pack.
- Within a level, packs are sorted alphabetically by `--name`.

Changing a pack's ID after release breaks existing downloads and shared links, so choose it carefully.

# Running Tests
Coverage is pretty limited but there are a few.
```bash
docker compose run --rm app pytest
```
