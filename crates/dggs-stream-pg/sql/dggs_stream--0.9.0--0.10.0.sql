-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION dggs_stream UPDATE TO '0.10.0'" to load this file. \quit

-- 0.10.0 adds the ground-area functions below, as dggs_stream--0.10.0.sql declares them.

-- ============================================================================
-- Ground area: every pixel weighed by its area on the WGS84 ellipsoid, in m².
-- One single-band raster with a known CRS (source_crs when its metadata names
-- none). transfer is 'auto', 'assign_centers' or 'overlay'.
-- valid_coverage_threshold needs overlay. area_weighted_sum is in the raster's
-- value unit times m².
-- ============================================================================

CREATE OR REPLACE FUNCTION h3_raster_ground_area(
    raster_path text,
    h3_res integer DEFAULT 8,
    source_crs text DEFAULT NULL,
    nodata double precision DEFAULT NULL,
    bbox text DEFAULT NULL,
    transfer text DEFAULT 'auto',
    valid_coverage_threshold double precision DEFAULT NULL,
    decimals integer DEFAULT NULL
)
RETURNS TABLE (
    h3_index bigint,
    h3_hex text,
    resolution smallint,
    pixel_count double precision,
    retained_area_m2 double precision,
    area_weighted_sum double precision,
    area_weighted_mean double precision,
    wkb bytea
)
AS 'MODULE_PATHNAME', 'pg_h3_raster_ground_area'
LANGUAGE C VOLATILE PARALLEL SAFE;

CREATE OR REPLACE FUNCTION h3_raster_categorical_ground_area(
    raster_path text,
    h3_res integer DEFAULT 8,
    source_crs text DEFAULT NULL,
    nodata double precision DEFAULT NULL,
    bbox text DEFAULT NULL,
    transfer text DEFAULT 'auto',
    valid_coverage_threshold double precision DEFAULT NULL,
    decimals integer DEFAULT NULL
)
RETURNS TABLE (
    h3_index bigint,
    h3_hex text,
    resolution smallint,
    pixel_count double precision,
    retained_area_m2 double precision,
    majority_class bigint,
    majority_area_m2 double precision,
    majority_fraction double precision,
    unique_classes bigint,
    class_areas_m2 text,
    wkb bytea
)
AS 'MODULE_PATHNAME', 'pg_h3_raster_categorical_ground_area'
LANGUAGE C VOLATILE PARALLEL SAFE;

CREATE OR REPLACE FUNCTION a5_raster_ground_area(
    raster_path text,
    a5_res integer DEFAULT 8,
    source_crs text DEFAULT NULL,
    nodata double precision DEFAULT NULL,
    bbox text DEFAULT NULL,
    transfer text DEFAULT 'auto',
    valid_coverage_threshold double precision DEFAULT NULL,
    decimals integer DEFAULT NULL
)
RETURNS TABLE (
    a5_index bigint,
    a5_hex text,
    resolution smallint,
    pixel_count double precision,
    retained_area_m2 double precision,
    area_weighted_sum double precision,
    area_weighted_mean double precision,
    wkb bytea
)
AS 'MODULE_PATHNAME', 'pg_a5_raster_ground_area'
LANGUAGE C VOLATILE PARALLEL SAFE;

CREATE OR REPLACE FUNCTION a5_raster_categorical_ground_area(
    raster_path text,
    a5_res integer DEFAULT 8,
    source_crs text DEFAULT NULL,
    nodata double precision DEFAULT NULL,
    bbox text DEFAULT NULL,
    transfer text DEFAULT 'auto',
    valid_coverage_threshold double precision DEFAULT NULL,
    decimals integer DEFAULT NULL
)
RETURNS TABLE (
    a5_index bigint,
    a5_hex text,
    resolution smallint,
    pixel_count double precision,
    retained_area_m2 double precision,
    majority_class bigint,
    majority_area_m2 double precision,
    majority_fraction double precision,
    unique_classes bigint,
    class_areas_m2 text,
    wkb bytea
)
AS 'MODULE_PATHNAME', 'pg_a5_raster_categorical_ground_area'
LANGUAGE C VOLATILE PARALLEL SAFE;

CREATE OR REPLACE FUNCTION s2_raster_ground_area(
    raster_path text,
    s2_res integer DEFAULT 8,
    source_crs text DEFAULT NULL,
    nodata double precision DEFAULT NULL,
    bbox text DEFAULT NULL,
    transfer text DEFAULT 'auto',
    valid_coverage_threshold double precision DEFAULT NULL,
    decimals integer DEFAULT NULL
)
RETURNS TABLE (
    s2_index bigint,
    s2_hex text,
    resolution smallint,
    pixel_count double precision,
    retained_area_m2 double precision,
    area_weighted_sum double precision,
    area_weighted_mean double precision,
    wkb bytea
)
AS 'MODULE_PATHNAME', 'pg_s2_raster_ground_area'
LANGUAGE C VOLATILE PARALLEL SAFE;

CREATE OR REPLACE FUNCTION s2_raster_categorical_ground_area(
    raster_path text,
    s2_res integer DEFAULT 8,
    source_crs text DEFAULT NULL,
    nodata double precision DEFAULT NULL,
    bbox text DEFAULT NULL,
    transfer text DEFAULT 'auto',
    valid_coverage_threshold double precision DEFAULT NULL,
    decimals integer DEFAULT NULL
)
RETURNS TABLE (
    s2_index bigint,
    s2_hex text,
    resolution smallint,
    pixel_count double precision,
    retained_area_m2 double precision,
    majority_class bigint,
    majority_area_m2 double precision,
    majority_fraction double precision,
    unique_classes bigint,
    class_areas_m2 text,
    wkb bytea
)
AS 'MODULE_PATHNAME', 'pg_s2_raster_categorical_ground_area'
LANGUAGE C VOLATILE PARALLEL SAFE;

CREATE OR REPLACE FUNCTION healpix_raster_ground_area(
    raster_path text,
    healpix_res integer DEFAULT 8,
    source_crs text DEFAULT NULL,
    nodata double precision DEFAULT NULL,
    bbox text DEFAULT NULL,
    transfer text DEFAULT 'auto',
    valid_coverage_threshold double precision DEFAULT NULL,
    decimals integer DEFAULT NULL
)
RETURNS TABLE (
    healpix_index bigint,
    healpix_hex text,
    resolution smallint,
    pixel_count double precision,
    retained_area_m2 double precision,
    area_weighted_sum double precision,
    area_weighted_mean double precision,
    wkb bytea
)
AS 'MODULE_PATHNAME', 'pg_healpix_raster_ground_area'
LANGUAGE C VOLATILE PARALLEL SAFE;

CREATE OR REPLACE FUNCTION healpix_raster_categorical_ground_area(
    raster_path text,
    healpix_res integer DEFAULT 8,
    source_crs text DEFAULT NULL,
    nodata double precision DEFAULT NULL,
    bbox text DEFAULT NULL,
    transfer text DEFAULT 'auto',
    valid_coverage_threshold double precision DEFAULT NULL,
    decimals integer DEFAULT NULL
)
RETURNS TABLE (
    healpix_index bigint,
    healpix_hex text,
    resolution smallint,
    pixel_count double precision,
    retained_area_m2 double precision,
    majority_class bigint,
    majority_area_m2 double precision,
    majority_fraction double precision,
    unique_classes bigint,
    class_areas_m2 text,
    wkb bytea
)
AS 'MODULE_PATHNAME', 'pg_healpix_raster_categorical_ground_area'
LANGUAGE C VOLATILE PARALLEL SAFE;

-- Restricted like the aggregate functions above: these open server-side files too.
REVOKE EXECUTE ON FUNCTION h3_raster_ground_area(text, integer, text, double precision, text, text, double precision, integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION h3_raster_categorical_ground_area(text, integer, text, double precision, text, text, double precision, integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION a5_raster_ground_area(text, integer, text, double precision, text, text, double precision, integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION a5_raster_categorical_ground_area(text, integer, text, double precision, text, text, double precision, integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION s2_raster_ground_area(text, integer, text, double precision, text, text, double precision, integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION s2_raster_categorical_ground_area(text, integer, text, double precision, text, text, double precision, integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION healpix_raster_ground_area(text, integer, text, double precision, text, text, double precision, integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION healpix_raster_categorical_ground_area(text, integer, text, double precision, text, text, double precision, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION h3_raster_ground_area(text, integer, text, double precision, text, text, double precision, integer) TO pg_read_server_files;
GRANT EXECUTE ON FUNCTION h3_raster_categorical_ground_area(text, integer, text, double precision, text, text, double precision, integer) TO pg_read_server_files;
GRANT EXECUTE ON FUNCTION a5_raster_ground_area(text, integer, text, double precision, text, text, double precision, integer) TO pg_read_server_files;
GRANT EXECUTE ON FUNCTION a5_raster_categorical_ground_area(text, integer, text, double precision, text, text, double precision, integer) TO pg_read_server_files;
GRANT EXECUTE ON FUNCTION s2_raster_ground_area(text, integer, text, double precision, text, text, double precision, integer) TO pg_read_server_files;
GRANT EXECUTE ON FUNCTION s2_raster_categorical_ground_area(text, integer, text, double precision, text, text, double precision, integer) TO pg_read_server_files;
GRANT EXECUTE ON FUNCTION healpix_raster_ground_area(text, integer, text, double precision, text, text, double precision, integer) TO pg_read_server_files;
GRANT EXECUTE ON FUNCTION healpix_raster_categorical_ground_area(text, integer, text, double precision, text, text, double precision, integer) TO pg_read_server_files;
