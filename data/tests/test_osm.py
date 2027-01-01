"""Tests for osm.py helpers that need neither a database nor imposm."""

import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import osmium
import pytest

import osm


@pytest.fixture(autouse=True)
def _clear_pg_env(monkeypatch):
    """Start every test from a clean libpq environment."""
    for var in ("PGHOST", "PGPORT", "PGUSER", "PGPASSWORD"):
        monkeypatch.delenv(var, raising=False)


def test_imposm_connection_string_defaults():
    # No env vars: byte-for-byte what osm.py hardcoded before, so bare-metal and
    # Vagrant (unix-socket peer auth on localhost) keep working.
    assert osm.imposm_connection_string() == (
        "postgis://underfoot:underfoot@localhost/underfoot_osm"
    )


def test_imposm_connection_string_from_env(monkeypatch):
    monkeypatch.setenv("PGHOST", "db")
    monkeypatch.setenv("PGPORT", "5432")
    monkeypatch.setenv("PGUSER", "u")
    monkeypatch.setenv("PGPASSWORD", "p")
    assert osm.imposm_connection_string() == "postgis://u:p@db:5432/underfoot_osm"


def test_imposm_connection_string_omits_port_when_unset(monkeypatch):
    monkeypatch.setenv("PGHOST", "db")
    assert osm.imposm_connection_string() == (
        "postgis://underfoot:underfoot@db/underfoot_osm"
    )


def test_imposm_connection_string_quotes_credentials(monkeypatch):
    monkeypatch.setenv("PGUSER", "user name")
    monkeypatch.setenv("PGPASSWORD", "p@ss/w:rd")
    assert osm.imposm_connection_string() == (
        "postgis://user%20name:p%40ss%2Fw%3Ard@localhost/underfoot_osm"
    )


def test_imposm_connection_string_respects_dbname_arg():
    assert osm.imposm_connection_string("other_db") == (
        "postgis://underfoot:underfoot@localhost/other_db"
    )


def test_load_osm_from_pbf_uses_env_binary_and_connection(monkeypatch):
    monkeypatch.setenv("PGHOST", "db")
    monkeypatch.setenv("UNDERFOOT_IMPOSM", "/usr/local/bin/imposm")
    captured = {}
    monkeypatch.setattr(
        osm.util, "call_cmd", lambda cmd, **kwargs: captured.setdefault("cmd", cmd)
    )
    osm.load_osm_from_pbf("norcal-latest.osm.pbf")
    cmd = captured["cmd"]
    assert cmd[0] == "/usr/local/bin/imposm"
    assert cmd[cmd.index("-connection") + 1] == (
        "postgis://underfoot:underfoot@db/underfoot_osm"
    )


def test_load_osm_from_pbf_defaults_cachedir_into_the_tree(monkeypatch):
    # imposm's default cachedir is /tmp/imposm3, which is ephemeral and grows to
    # multiple GB for large extracts. Keep it in the working tree instead.
    monkeypatch.delenv("UNDERFOOT_IMPOSM_CACHEDIR", raising=False)
    captured = {}
    monkeypatch.setattr(
        osm.util, "call_cmd", lambda cmd, **kwargs: captured.setdefault("cmd", cmd)
    )
    osm.load_osm_from_pbf("norcal-latest.osm.pbf")
    cmd = captured["cmd"]
    assert cmd[cmd.index("-cachedir") + 1] == "imposm-cache"


def test_load_osm_from_pbf_cachedir_from_env(monkeypatch):
    monkeypatch.setenv("UNDERFOOT_IMPOSM_CACHEDIR", "/app/imposm-cache")
    captured = {}
    monkeypatch.setattr(
        osm.util, "call_cmd", lambda cmd, **kwargs: captured.setdefault("cmd", cmd)
    )
    osm.load_osm_from_pbf("norcal-latest.osm.pbf")
    cmd = captured["cmd"]
    assert cmd[cmd.index("-cachedir") + 1] == "/app/imposm-cache"


def test_load_natural_nodes_data_includes_volcanoes_as_peaks(monkeypatch):
    # natural=volcano nodes should be loaded and treated as peaks (issue #20),
    # alongside the existing natural=peak, saddle, and spring nodes.
    monkeypatch.setattr(osm, "is_osm_loaded", lambda: True)
    queries = []
    monkeypatch.setattr(
        osm.util, "run_sql", lambda sql, **kwargs: queries.append(sql)
    )
    osm.load_natural_nodes_data("norcal-latest.osm.pbf")
    create_table_sql = next(sql for sql in queries if "CREATE TABLE" in sql)
    assert "'volcano'" in create_table_sql
    assert "'peak'" in create_table_sql
    assert "WHEN tags -> 'natural' = 'volcano' THEN 'peak'" in create_table_sql


def load_ways_queries(monkeypatch):
    """The SQL that load_ways_data runs"""
    monkeypatch.setattr(osm, "is_osm_loaded", lambda: True)
    monkeypatch.setattr(osm, "trailhead_service_road_ids", lambda: [])
    queries = []
    monkeypatch.setattr(
        osm.util, "run_sql", lambda sql, **kwargs: queries.append(" ".join(sql.split()))
    )
    osm.load_ways_data("norcal-latest.osm.pbf")
    return queries


def test_load_ways_data_includes_steps_and_footways_that_are_likely_trails(monkeypatch):
    # Most footways are paths in town, with no name or surface (issue #158)
    create_table_sql = next(
        sql for sql in load_ways_queries(monkeypatch) if "CREATE TABLE" in sql)
    assert "tags -> 'highway' NOT IN ('footway', 'service', 'steps')" in create_table_sql
    assert "tags -> 'highway' = 'steps'" in create_table_sql
    assert "tags ? 'name' OR tags -> 'surface' IN ('compacted', 'dirt'" in create_table_sql
    # Only for footways, since these can be part of a path too
    assert "COALESCE(tags -> 'footway', '') NOT IN ( 'access_aisle', 'crossing'" in (
        create_table_sql)


def test_load_ways_data_leaves_out_steps_that_do_not_meet_trails(monkeypatch):
    # Steps between paths in town that aren't included look like specks. This
    # has to come before choosing service roads, which might lead to them.
    queries = load_ways_queries(monkeypatch)
    delete_index = next(i for i, sql in enumerate(queries) if "DELETE FROM" in sql)
    insert_index = next(i for i, sql in enumerate(queries) if "INSERT INTO" in sql)
    assert delete_index < insert_index
    assert "highway = 'steps' AND name IS NULL" in queries[delete_index]


def test_load_ways_data_only_includes_service_roads_that_lead_to_trails(monkeypatch):
    monkeypatch.setattr(osm, "is_osm_loaded", lambda: True)
    calls = []

    def run_sql(sql, interpolations=None, **_kwargs):
        calls.append((" ".join(sql.split()), interpolations))
        if "ST_DumpPoints" in sql:
            # An aisle from a trail to a road, and one that only leads to a road.
            # Way 12 got split at the edge of the pack, so it has two lines.
            return [
                (12, 1, 1, 0, True, False), (12, 1, 2, 30, False, True),
                (12, 2, 3, 0, False, False), (12, 2, 2, 30, False, True),
                (34, 3, 2, 0, False, True), (34, 3, 4, 30, False, False),
            ]
        return None

    monkeypatch.setattr(osm.util, "run_sql", run_sql)
    osm.load_ways_data("norcal-latest.osm.pbf")
    insert_sql, interpolations = next(call for call in calls if "INSERT INTO" in call[0])
    assert "tags -> 'highway' = 'service'" in insert_sql
    assert interpolations == ([12],)


def write_pbf(path, node_versions):
    """Write a PBF of nodes given their versions by ID"""
    with osmium.SimpleWriter(str(path), overwrite=True) as writer:
        for node_id, version in node_versions.items():
            writer.add_node(osmium.osm.mutable.Node(
                id=node_id, version=version, location=(1.0, 2.0)))


def read_node_versions(path):
    """Read the versions of the nodes in a PBF by ID"""
    return {node.id: node.version for node in osmium.FileProcessor(str(path))}


def fake_download(downloads, node_versions_by_url):
    """Stand-in for util.download_file that writes a PBF and records the URL"""
    def download_file(url, path, curl_args=None):
        downloads.append(url)
        write_pbf(path, node_versions_by_url[url])
    return download_file


URLS = ["https://example.com/a-latest.osm.pbf", "https://example.com/b-latest.osm.pbf"]
NODE_VERSIONS = {URLS[0]: {1: 1, 2: 1}, URLS[1]: {2: 1, 3: 1}}


def test_fetch_data_returns_the_file_for_a_single_url(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    downloads = []
    monkeypatch.setattr(osm.util, "download_file", fake_download(downloads, NODE_VERSIONS))
    assert osm.fetch_data(URLS[0]) == "a-latest.osm.pbf"
    assert downloads == URLS[:1]


def test_fetch_data_retries_stalled_downloads(tmp_path, monkeypatch):
    body = b"x" * 1000
    requests = []

    class StallsOnce(BaseHTTPRequestHandler):
        """Stops halfway through the first response"""
        def do_GET(self):  # pylint: disable=invalid-name
            requests.append(self.path)
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body[:500])
            self.wfile.flush()
            if len(requests) == 1:
                time.sleep(10)
            self.wfile.write(body[500:])

        def log_message(self, *_args):  # pylint: disable=arguments-differ
            pass

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(osm, "STALLED_DOWNLOAD_SECONDS", 1)
    with ThreadingHTTPServer(("127.0.0.1", 0), StallsOnce) as server:
        server.daemon_threads = True
        Thread(target=server.serve_forever, daemon=True).start()
        path = osm.fetch_data(f"http://127.0.0.1:{server.server_port}/a.osm.pbf")
        server.shutdown()
    assert len(requests) == 2
    assert (tmp_path / path).read_bytes() == body


def test_fetch_data_does_not_limit_how_long_downloads_take(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    all_args = []
    monkeypatch.setattr(
        osm.util, "download_file", lambda *_args, curl_args: all_args.extend(curl_args))
    osm.fetch_data(URLS[0])
    assert "--max-time" not in all_args


def test_fetch_data_merges_a_list_of_urls_into_one_pbf(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    downloads = []
    monkeypatch.setattr(osm.util, "download_file", fake_download(downloads, NODE_VERSIONS))
    path = osm.fetch_data(URLS)
    assert path.endswith(".osm.pbf")
    assert downloads == URLS
    # The node in both extracts only appears once
    assert read_node_versions(tmp_path / path) == {1: 1, 2: 1, 3: 1}


def test_fetch_data_keeps_the_newest_version_of_an_object_in_several_extracts(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    node_versions = {URLS[0]: {1: 2}, URLS[1]: {1: 3}}
    monkeypatch.setattr(osm.util, "download_file", fake_download([], node_versions))
    assert read_node_versions(tmp_path / osm.fetch_data(URLS)) == {1: 3}


def test_fetch_data_reuses_a_merged_pbf(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(osm.util, "download_file", fake_download([], NODE_VERSIONS))
    path = osm.fetch_data(URLS)
    write_pbf(tmp_path / path, {9: 1})
    assert read_node_versions(tmp_path / osm.fetch_data(URLS)) == {9: 1}


def test_fetch_data_remerges_when_cleaning(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    downloads = []
    monkeypatch.setattr(osm.util, "download_file", fake_download(downloads, NODE_VERSIONS))
    path = osm.fetch_data(URLS)
    write_pbf(tmp_path / path, {9: 1})
    osm.fetch_data(URLS, clean=True)
    assert downloads == URLS + URLS
    assert read_node_versions(tmp_path / path) == {1: 1, 2: 1, 3: 1}


def test_fetch_data_gives_different_lists_of_urls_different_files(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    node_versions = {**NODE_VERSIONS, "https://example.com/c.osm.pbf": {4: 1}}
    monkeypatch.setattr(osm.util, "download_file", fake_download([], node_versions))
    assert osm.fetch_data(URLS) != osm.fetch_data(URLS[:1] + ["https://example.com/c.osm.pbf"])
