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
builds that still have SpatialRTreeJoin plan this as a cross join with a filter
and time out; the spatial join index that replaced it handles computed keys.

The "native" engine runs the same joins on ClickHouse without chgeos: the ON
condition uses pointInPolygon or polygonsIntersectCartesian and converts the WKB
with readWKB. It needs no WebAssembly support in the server.

Datasets are a newer snapshot than the issue used, so times are not comparable
with the ones quoted there.

Usage:
    ./scripts/fetch_spatial_join_data.sh        # once
    python3 scripts/bench_spatial_join.py [--ch clickhouse] [--queries S1,S3]
        [--engine chgeos|native|duckdb|all] [--runs 5]
        [--settings "key=val, ..."] [--json FILE]
    python3 scripts/bench_spatial_join.py --verify   # compare results with DuckDB
    python3 scripts/bench_spatial_join.py --verify --engine native

All engines read the same Parquet files, use their default thread count and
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
# compare the output of the two as text. {on} comes from ST_ON or NATIVE_ON.
QUERIES = {
    "S1": """\
SELECT g.id, count(*) AS num_points
 FROM {land_cover} l
 JOIN {geofabrik} g ON {on}
 GROUP BY g.id
 ORDER BY g.id""",
    "S2": """\
SELECT DISTINCT g.id AS region, b.id AS building_file
 FROM {geofabrik} g
 JOIN {building_files} b ON {on}
 ORDER BY region, building_file""",
    "S3": """\
SELECT DISTINCT f.id AS footprint, d.country AS country
 FROM {divisions} d
 JOIN {footprints} f ON {on}
 ORDER BY footprint, country""",
    "S4": """\
SELECT h.id AS cell, c.id AS country
 FROM {h3_cells} h
 JOIN {countries} c ON {on}
 ORDER BY cell, country""",
}


# ON conditions for chgeos and DuckDB.
ST_ON = {
    "S1": "st_contains(g.geom, {make_point}((l.xmin + l.xmax) / 2, (l.ymin + l.ymax) / 2))",
    "S2": "st_intersects(g.geom, b.geom)",
    "S3": "st_intersects({make_point}(d.xmin, d.ymin), f.geom)",
    "S4": "st_intersects(h.geom, c.geom)",
}


def read_wkb_as_multipolygon(column):
    """ClickHouse expression for a WKB column that mixes Polygon and MultiPolygon.

    readWKBMultiPolygon throws on a Polygon, and the predicates get no spatial
    index for the Geometry type that readWKB returns.
    """
    geometry = f"readWKB({column})"
    return (f"if(variantType({geometry}) = 'Polygon', "
            f"[assumeNotNull(variantElement({geometry}, 'Polygon'))], "
            f"assumeNotNull(variantElement({geometry}, 'MultiPolygon')))")


# ON conditions for the predicates built into ClickHouse. building_files,
# footprints and h3_cells hold only Polygon.
NATIVE_ON = {
    "S1": "pointInPolygon(((l.xmin + l.xmax) / 2, (l.ymin + l.ymax) / 2), "
          f"{read_wkb_as_multipolygon('g.geom')})",
    "S2": f"polygonsIntersectCartesian({read_wkb_as_multipolygon('g.geom')}, readWKBPolygon(b.geom))",
    "S3": "pointInPolygon((d.xmin, d.ymin), readWKBPolygon(f.geom))",
    "S4": f"polygonsIntersectCartesian(readWKBPolygon(h.geom), {read_wkb_as_multipolygon('c.geom')})",
}


def clickhouse_sql(engine, query, timeout, extra_settings):
    tables = {t: f"file('{DATA_DIR}/{t}.parquet', Parquet)" for t in GEOMETRY_TABLES + POINT_TABLES}
    settings = f"max_execution_time={timeout}"
    if engine == "native":
        on = NATIVE_ON[query]
        # The native functions do not accept the Nullable columns inferred by default.
        settings += ", schema_inference_make_columns_nullable=0"
    else:
        on = ST_ON[query].format(make_point="st_makepoint")
        settings += ", webassembly_udf_max_fuel=0"
    if extra_settings:
        settings += ", " + extra_settings
    return f"{QUERIES[query].format(on=on, **tables)}\n SETTINGS {settings}"


def duckdb_sql(query):
    tables = {t: f"'{DATA_DIR}/{t}.parquet'" for t in POINT_TABLES}
    for t in GEOMETRY_TABLES:
        tables[t] = f"(SELECT id, ST_GeomFromWKB(geom) AS geom FROM '{DATA_DIR}/{t}.parquet')"
    # DuckDB's ST_MakePoint returns POINT_2D, which the predicates do not accept.
    return QUERIES[query].format(on=ST_ON[query].format(make_point="ST_Point"), **tables)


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


def verify(engine, query, args):
    """Compare ClickHouse with DuckDB; return True if the rows are identical."""
    try:
        actual = fetch_rows(
            [args.ch, "client", f"--port={args.port}", "--format=TSV",
             "-q", clickhouse_sql(engine, query, args.timeout, args.settings)], args.timeout + 30)
        expected = fetch_rows(
            duckdb_cmd(args, duckdb_sql(query)), args.timeout + 30)
    except (RuntimeError, subprocess.TimeoutExpired) as e:
        print(f"{query} {engine}: ERROR {e}")
        return False
    if not expected:
        print(f"{query} {engine}: ERROR DuckDB returned no rows")
        return False
    if actual == expected:
        print(f"{query} {engine}: OK, {len(actual)} rows")
        return True
    missing, extra = set(expected) - set(actual), set(actual) - set(expected)
    print(f"{query} {engine}: MISMATCH, {len(actual)} rows, DuckDB {len(expected)}; "
          f"missing {sorted(missing)[:3]}, unexpected {sorted(extra)[:3]}")
    return False


def time_clickhouse(engine, query, args):
    """Return (list of ms, rows, status)."""
    sql = clickhouse_sql(engine, query, args.timeout, args.settings)
    times, rows = [], None
    for _ in range(args.runs):
        ms, rows, status = run_query_once(args.ch, args.port, sql, args.timeout)
        if status != "OK":
            return times, None, status
        times.append(ms)
    return times, rows or 0, "OK"


def time_duckdb(_engine, query, args):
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


ENGINES = {"chgeos": time_clickhouse, "native": time_clickhouse, "duckdb": time_duckdb}


def benchmark(engine, query, args):
    """Time a query args.runs times; print a table row and return the record."""
    times, rows, status = ENGINES[engine](engine, query, args)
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
    """chgeos commit for chgeos, as in bench_sf.py; server commit for native; DuckDB version."""
    if engine == "chgeos":
        return get_git_sha()
    if engine == "native":
        return fetch_rows([args.ch, "client", f"--port={args.port}", "-q",
                           "SELECT value FROM system.build_options WHERE name = 'GIT_HASH'"], 30)[0]
    return fetch_rows([args.duckdb, "--version"], 30)[0].split()[0]


def parse_args():
    p = argparse.ArgumentParser(description="Spatial join benchmark from ClickHouse issue #126454.")
    p.add_argument("--ch", default=os.environ.get("CLICKHOUSE_BIN") or shutil.which("clickhouse"))
    p.add_argument("--duckdb", default=os.environ.get("DUCKDB_BIN") or shutil.which("duckdb"),
                   help="DuckDB binary, used by --verify and --engine duckdb|all")
    p.add_argument("--engine", choices=[*ENGINES, "all"], default="chgeos")
    p.add_argument("--port", type=int, default=int(os.environ.get("CH_PORT", 19000)))
    p.add_argument("--timeout", type=int, default=int(os.environ.get("BENCH_TIMEOUT", 120)))
    p.add_argument("--runs", type=int, default=int(os.environ.get("BENCH_RUNS", 5)))
    p.add_argument("--queries", default=",".join(QUERIES), help="comma-separated, e.g. S1,S3")
    p.add_argument("--settings", help="extra ClickHouse settings, e.g. \"max_threads=8\"")
    p.add_argument("--json", metavar="FILE", help="append results to FILE as a JSON line")
    p.add_argument("--verify", action="store_true", help="compare results with DuckDB instead of timing")
    args = p.parse_args()

    args.queries = [q.strip().upper() for q in args.queries.split(",")]
    args.engines = list(ENGINES) if args.engine == "all" else [args.engine]
    if unknown := set(args.queries) - set(QUERIES):
        p.error(f"unknown queries: {', '.join(sorted(unknown))}")
    if args.runs < 1:
        p.error("--runs must be at least 1")
    if args.verify and args.engine == "duckdb":
        p.error("--verify compares with DuckDB; pick another engine")
    if not args.ch and args.engine != "duckdb":
        p.error("ClickHouse binary not found; pass --ch")
    if not args.duckdb and (args.verify or "duckdb" in args.engines):
        p.error("DuckDB binary not found; pass --duckdb")
    if not os.path.isdir(DATA_DIR):
        p.error(f"{DATA_DIR} not found; run scripts/fetch_spatial_join_data.sh")
    return args


def main():
    args = parse_args()
    if args.verify:
        results = [verify(e, q, args) for q in args.queries for e in args.engines if e != "duckdb"]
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
                "engine": e,
                "benchmark": "spatial_join",
                "version": engine_version(e, args),
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "results": results[e],
            })
    sys.exit(0 if all(r["status"] == "success" for rs in results.values() for r in rs) else 1)


if __name__ == "__main__":
    main()
