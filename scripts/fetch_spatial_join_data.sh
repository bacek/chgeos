#!/usr/bin/env bash
# Download and freeze the datasets used by scripts/bench_spatial_join.py.
#
# The sources change or disappear (Overture keeps a release for about 60 days,
# RADARSAT plans are overwritten every two weeks), so this builds one snapshot:
# keep the output directory if results must stay comparable.
#
# Usage:
#   ./scripts/fetch_spatial_join_data.sh [overture-release]   # default: latest
#
# Needs: duckdb (or $DUCKDB_BIN), curl, unzip.
# Output: tmp/data/user_files/spatial_join/*.parquet, geometry as WKB, plus
#         MANIFEST.txt with the Overture release, row counts and checksums.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT="${SCRIPT_DIR}/../tmp/data/user_files/spatial_join"
DUCKDB="${DUCKDB_BIN:-$(command -v duckdb || true)}"
BUCKET="https://overturemaps-us-west-2.s3.us-west-2.amazonaws.com"
RADARSAT="https://ftp.maps.canada.ca/pub/csa_asc/Space-technology_Technologie-spatiale/radarsat_constellation_mission_plan/radarsat_constellation_mission_planned.shp.zip"
COUNTRIES="https://raw.githubusercontent.com/nvkelso/natural-earth-vector/v5.1.2/geojson/ne_50m_admin_0_countries.geojson"

[[ -x "${DUCKDB}" ]] || { echo "ERROR: duckdb not found; set DUCKDB_BIN" >&2; exit 1; }
[[ ! -e "${OUT}" ]] || { echo "ERROR: ${OUT} exists; move it away to build a new snapshot" >&2; exit 1; }

RELEASE="${1:-$(curl -sS --fail "${BUCKET}/?list-type=2&delimiter=/&prefix=release/" \
    | grep -oE 'release/[0-9][^/<]+' | sort -V | tail -1 | cut -d/ -f2)}"
[[ -n "${RELEASE}" ]] || { echo "ERROR: could not find an Overture release" >&2; exit 1; }
OVERTURE="s3://overturemaps-us-west-2/release/${RELEASE}"
echo "Overture release: ${RELEASE}"

# Build next to the target and rename at the end, so a failure leaves no
# half-finished snapshot behind.
mkdir -p "$(dirname "${OUT}")"
WORK="$(mktemp -d "${OUT}.XXXXXX")"
trap 'rm -rf "${WORK}"' EXIT
mkdir "${WORK}/raw" "${WORK}/out"

curl -sSL --fail -o "${WORK}/raw/geofabrik.geojson" https://download.geofabrik.de/index-v1.json
curl -sSL --fail -o "${WORK}/raw/countries.geojson" "${COUNTRIES}"
curl -sSL --fail -o "${WORK}/raw/radarsat.zip" "${RADARSAT}"
unzip -qj "${WORK}/raw/radarsat.zip" -d "${WORK}/raw/radarsat"

"${DUCKDB}" -bail <<SQL
INSTALL spatial; LOAD spatial;
INSTALL httpfs;  LOAD httpfs;
INSTALL h3 FROM community; LOAD h3;
SET s3_region = 'us-west-2';

COPY (SELECT id, ST_AsWKB(ST_MakeValid(geom))::BLOB AS geom
      FROM ST_Read('${WORK}/raw/geofabrik.geojson') ORDER BY id)
TO '${WORK}/out/geofabrik.parquet';

COPY (SELECT ADM0_A3 AS id, ST_AsWKB(ST_MakeValid(geom))::BLOB AS geom
      FROM ST_Read('${WORK}/raw/countries.geojson') ORDER BY id)
TO '${WORK}/out/countries.parquet';

-- Planar predicates are meaningless for footprints that wrap the antimeridian
-- and undefined for invalid ones, so both are dropped.
COPY (SELECT row_number() OVER (ORDER BY ST_XMin(geom), ST_YMin(geom), ST_AsWKB(geom)::BLOB) AS id,
             ST_AsWKB(geom)::BLOB AS geom
      FROM ST_Read('${WORK}/raw/radarsat/radarsat_constellation_mission_planned.shp')
      WHERE ST_IsValid(geom) AND ST_XMax(geom) - ST_XMin(geom) < 180)
TO '${WORK}/out/footprints.parquet';

-- One file of the land_cover theme (about 950k rows).
COPY (SELECT id, bbox.xmin AS xmin, bbox.ymin AS ymin, bbox.xmax AS xmax, bbox.ymax AS ymax
      FROM read_parquet('${OVERTURE}/theme=base/type=land_cover/part-00000-*.parquet'))
TO '${WORK}/out/land_cover.parquet';

COPY (SELECT id, country, bbox.xmin AS xmin, bbox.ymin AS ymin
      FROM read_parquet('${OVERTURE}/theme=divisions/type=division_area/*.parquet'))
TO '${WORK}/out/divisions.parquet';

-- Bounding box of each buildings file, from the Parquet footers.
COPY (WITH stats AS (
          SELECT regexp_extract(file_name, 'part-(\d+)', 1) AS id, path_in_schema AS col,
                 min(stats_min::DOUBLE) AS lo, max(stats_max::DOUBLE) AS hi
          FROM parquet_metadata('${OVERTURE}/theme=buildings/type=building/*.parquet')
          WHERE path_in_schema IN ('bbox, xmin', 'bbox, ymin', 'bbox, xmax', 'bbox, ymax')
          GROUP BY 1, 2)
      SELECT id, ST_AsWKB(ST_MakeEnvelope(
                 min(lo) FILTER (col = 'bbox, xmin'), min(lo) FILTER (col = 'bbox, ymin'),
                 max(hi) FILTER (col = 'bbox, xmax'), max(hi) FILTER (col = 'bbox, ymax')))::BLOB AS geom
      FROM stats GROUP BY id ORDER BY id)
TO '${WORK}/out/building_files.parquet';

-- Synthetic: the issue gives a cell count (3,285) but not where the cells came
-- from. Take that many resolution 2 cells, spread over the globe by hash.
COPY (WITH cells AS (
          SELECT h3_h3_to_string(cell) AS id, ST_GeomFromText(h3_cell_to_boundary_wkt(cell)) AS geom
          FROM (SELECT unnest(h3_cell_to_children(base, 2)) AS cell
                FROM (SELECT unnest(h3_get_res0_cells()) AS base)))
      SELECT id, ST_AsWKB(geom)::BLOB AS geom FROM cells
      WHERE ST_XMax(geom) - ST_XMin(geom) < 180
      ORDER BY md5(id) LIMIT 3285)
TO '${WORK}/out/h3_cells.parquet';
SQL

{
    echo "created: $(date -u +%FT%TZ)"
    echo "overture release: ${RELEASE}"
    "${DUCKDB}" -csv -noheader -separator ' ' -c \
        "SELECT parse_filename(file_name), num_rows FROM parquet_file_metadata('${WORK}/out/*.parquet') ORDER BY 1"
    (cd "${WORK}/out" && sha256sum ./*.parquet)
} > "${WORK}/out/MANIFEST.txt"

mv "${WORK}/out" "${OUT}"
cat "${OUT}/MANIFEST.txt"
