#!/usr/bin/env python3
"""Spatial join benchmark from ClickHouse issue #126454.

https://github.com/ClickHouse/ClickHouse/issues/126454 lists four joins from
https://tech.marksblogg.com/ that are slow in ClickHouse. The issue has no SQL;
the queries were matched to blog posts by dataset and row count:

  S1  land cover points x GeoFabrik regions    overture-land-cover.html
  S2  GeoFabrik regions x building file bboxes  overture-2024-revisit.html
  S3  division points x RADARSAT footprints     reverse-geocoding-overture-maps.html
      (a loop in the post, written as a join here)
  S4  H3 cells x countries                      no post found; cells are synthetic

S1 and S3 compute the point inside the ON clause, as the posts do. ClickHouse
plans that as a cross join with a filter. S1b and S3b compute it in a subquery,
which lets ClickHouse use SpatialRTreeJoin; the results are the same.

Datasets are a newer snapshot than the issue used, so times are not comparable
with the ones quoted there.

Usage:
    ./scripts/fetch_spatial_join_data.sh        # once
    python3 scripts/bench_spatial_join.py [--ch clickhouse] [--queries S1,S3]
        [--engine clickhouse|duckdb|both] [--runs 5]
        [--settings "key=val, ..."] [--json FILE]
    python3 scripts/bench_spatial_join.py --verify   # compare results with DuckDB

Both engines read the same Parquet files, use their default thread count and
send all rows to the client. Startup is not timed: ClickHouse is a running
server, and DuckDB runs all repetitions of a query in one session.

Exit status is non-zero if a query fails or, with --verify, differs.
"""

import argparse
import os
import re
import shutil
import subprocess
import sys
from datetime import datetime, timezone

from bench_sf import get_git_sha, run_query_once, write_json_line

DATA_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.realpath(__file__))),
    "tmp", "data", "user_files", "spatial_join",
)

# Tables whose geom column holds WKB; DuckDB has to decode it.
GEOMETRY_TABLES = ("geofabrik", "building_files", "footprints", "h3_cells", "countries")
POINT_TABLES = ("land_cover", "divisions")

# Valid in both ClickHouse and DuckDB, and fully ordered, so that --verify can
# compare the output of the two as text.
QUERIES = {
    "S1": """\
SELECT g.id, count(*) AS num_points
 FROM {land_cover} l
 JOIN {geofabrik} g ON st_contains(g.geom, {make_point}((l.xmin + l.xmax) / 2, (l.ymin + l.ymax) / 2))
 GROUP BY g.id
 ORDER BY g.id""",
    "S1b": """\
SELECT g.id, count(*) AS num_points
 FROM (SELECT {make_point}((xmin + xmax) / 2, (ymin + ymax) / 2) AS geom FROM {land_cover}) l
 JOIN {geofabrik} g ON st_contains(g.geom, l.geom)
 GROUP BY g.id
 ORDER BY g.id""",
    "S2": """\
SELECT DISTINCT g.id AS region, b.id AS building_file
 FROM {geofabrik} g
 JOIN {building_files} b ON st_intersects(g.geom, b.geom)
 ORDER BY region, building_file""",
    "S3": """\
SELECT DISTINCT f.id AS footprint, d.country AS country
 FROM {divisions} d
 JOIN {footprints} f ON st_intersects({make_point}(d.xmin, d.ymin), f.geom)
 ORDER BY footprint, country""",
    "S3b": """\
SELECT DISTINCT f.id AS footprint, d.country AS country
 FROM (SELECT country, {make_point}(xmin, ymin) AS geom FROM {divisions}) d
 JOIN {footprints} f ON st_intersects(d.geom, f.geom)
 ORDER BY footprint, country""",
    "S4": """\
SELECT h.id AS cell, c.id AS country
 FROM {h3_cells} h
 JOIN {countries} c ON st_intersects(h.geom, c.geom)
 ORDER BY cell, country""",
}


def clickhouse_sql(query, timeout, extra_settings):
    tables = {t: f"file('{DATA_DIR}/{t}.parquet', Parquet)" for t in GEOMETRY_TABLES + POINT_TABLES}
    settings = f"webassembly_udf_max_fuel=0, max_execution_time={timeout}"
    if extra_settings:
        settings += ", " + extra_settings
    return f"{QUERIES[query].format(make_point='st_makepoint', **tables)}\n SETTINGS {settings}"


def duckdb_sql(query):
    tables = {t: f"'{DATA_DIR}/{t}.parquet'" for t in POINT_TABLES}
    for t in GEOMETRY_TABLES:
        tables[t] = f"(SELECT id, ST_GeomFromWKB(geom) AS geom FROM '{DATA_DIR}/{t}.parquet')"
    # DuckDB's ST_MakePoint returns POINT_2D, which the predicates do not accept.
    return QUERIES[query].format(make_point="ST_Point", **tables)


def duckdb_cmd(args, *commands):
    cmd = [args.duckdb, "-bail", "-noheader", "-list", "-separator", "\t", "-nullvalue", "\\N",
           "-c", "LOAD spatial"]
    for c in commands:
        cmd += ["-c", c]
    return cmd


def fetch_rows(cmd, timeout):
    """Run a client command and return its output lines; raise on failure."""
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(r.stderr.strip())
    return r.stdout.splitlines()


def verify(query, args):
    """Compare ClickHouse with DuckDB; return True if the rows are identical."""
    try:
        actual = fetch_rows(
            [args.ch, "client", f"--port={args.port}", "--format=TSV",
             "-q", clickhouse_sql(query, args.timeout, args.settings)], args.timeout + 30)
        expected = fetch_rows(
            duckdb_cmd(args, duckdb_sql(query)), args.timeout + 30)
    except (RuntimeError, subprocess.TimeoutExpired) as e:
        print(f"{query}: ERROR {e}")
        return False
    if not expected:
        print(f"{query}: ERROR DuckDB returned no rows")
        return False
    if actual == expected:
        print(f"{query}: OK, {len(actual)} rows")
        return True
    missing, extra = set(expected) - set(actual), set(actual) - set(expected)
    print(f"{query}: MISMATCH, {len(actual)} rows, DuckDB {len(expected)}; "
          f"missing {sorted(missing)[:3]}, unexpected {sorted(extra)[:3]}")
    return False


def time_clickhouse(query, args):
    """Return (list of ms, rows, status)."""
    sql = clickhouse_sql(query, args.timeout, args.settings)
    times, rows = [], None
    for _ in range(args.runs):
        ms, rows, status = run_query_once(args.ch, args.port, sql, args.timeout)
        if status != "OK":
            return times, None, status
        times.append(ms)
    return times, rows or 0, "OK"


def time_duckdb(query, args):
    """Return (list of ms, rows, status). The timeout covers all runs together."""
    cmd = duckdb_cmd(args, ".timer on", *[duckdb_sql(query)] * args.runs)
    try:
        lines = fetch_rows(cmd, args.timeout * args.runs)
    except subprocess.TimeoutExpired:
        return [], None, "TIMEOUT"
    except RuntimeError as e:
        print(f"{query}: DuckDB: {e}", file=sys.stderr)
        return [], None, "ERROR"
    timers = [m for line in lines if (m := re.match(r"Run Time \(s\): real (\S+)", line))]
    if len(timers) != args.runs:
        print(f"{query}: DuckDB printed {len(timers)} timings for {args.runs} runs", file=sys.stderr)
        return [], None, "ERROR"
    times = [round(float(m.group(1)) * 1000) for m in timers]
    return times, (len(lines) - len(timers)) // args.runs, "OK"


ENGINES = {"clickhouse": time_clickhouse, "duckdb": time_duckdb}


def benchmark(engine, query, args):
    """Time a query args.runs times; print a table row and return the record."""
    times, rows, status = ENGINES[engine](query, args)
    ok = status == "OK"
    avg = sum(times) / len(times) if ok else None
    cells = (min(times), round(avg), max(times), rows) if ok else (status, "", "", "")
    print("| %-6s | %-10s | %8s | %8s | %8s | %8s |" % (query, engine, *cells), flush=True)
    return {
        "query": query,
        "time_seconds": round(avg / 1000, 3) if ok else None,
        "row_count": rows,
        "status": "success" if ok else status.lower(),
    }


def engine_version(engine, args):
    """chgeos commit for ClickHouse, as in bench_sf.py; program version for DuckDB."""
    if engine == "clickhouse":
        return get_git_sha()
    return fetch_rows([args.duckdb, "--version"], 30)[0].split()[0]


def parse_args():
    p = argparse.ArgumentParser(description="Spatial join benchmark from ClickHouse issue #126454.")
    p.add_argument("--ch", default=os.environ.get("CLICKHOUSE_BIN") or shutil.which("clickhouse"))
    p.add_argument("--duckdb", default=os.environ.get("DUCKDB_BIN") or shutil.which("duckdb"),
                   help="DuckDB binary, used by --verify and --engine duckdb|both")
    p.add_argument("--engine", choices=[*ENGINES, "both"], default="clickhouse")
    p.add_argument("--port", type=int, default=int(os.environ.get("CH_PORT", 19000)))
    p.add_argument("--timeout", type=int, default=int(os.environ.get("BENCH_TIMEOUT", 120)))
    p.add_argument("--runs", type=int, default=int(os.environ.get("BENCH_RUNS", 5)))
    p.add_argument("--queries", default=",".join(QUERIES), help="comma-separated, e.g. S1b,S3b")
    p.add_argument("--settings", help="extra ClickHouse settings, e.g. \"max_threads=8\"")
    p.add_argument("--json", metavar="FILE", help="append results to FILE as a JSON line")
    p.add_argument("--verify", action="store_true", help="compare results with DuckDB instead of timing")
    args = p.parse_args()

    names = {q.upper(): q for q in QUERIES}
    args.queries = [names.get(q.strip().upper(), q.strip()) for q in args.queries.split(",")]
    args.engines = list(ENGINES) if args.engine == "both" else [args.engine]
    if unknown := set(args.queries) - set(QUERIES):
        p.error(f"unknown queries: {', '.join(sorted(unknown))}")
    if args.runs < 1:
        p.error("--runs must be at least 1")
    if not args.ch and (args.verify or "clickhouse" in args.engines):
        p.error("ClickHouse binary not found; pass --ch")
    if not args.duckdb and (args.verify or "duckdb" in args.engines):
        p.error("DuckDB binary not found; pass --duckdb")
    if not os.path.isdir(DATA_DIR):
        p.error(f"{DATA_DIR} not found; run scripts/fetch_spatial_join_data.sh")
    return args


def main():
    args = parse_args()
    if args.verify:
        results = [verify(q, args) for q in args.queries]
        sys.exit(0 if all(results) else 1)

    print("| Query  | Engine     |  min, ms |  avg, ms |  max, ms |     rows |")
    print("|--------|------------|----------|----------|----------|----------|")
    results = {e: [] for e in args.engines}
    # Engines alternate per query, so that changing machine load hits both.
    for q in args.queries:
        for e in args.engines:
            results[e].append(benchmark(e, q, args))
    if args.json:
        for e in args.engines:
            write_json_line(args.json, {
                "engine": "chgeos" if e == "clickhouse" else e,
                "benchmark": "spatial_join",
                "version": engine_version(e, args),
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "results": results[e],
            })
    sys.exit(0 if all(r["status"] == "success" for rs in results.values() for r in rs) else 1)


if __name__ == "__main__":
    main()
