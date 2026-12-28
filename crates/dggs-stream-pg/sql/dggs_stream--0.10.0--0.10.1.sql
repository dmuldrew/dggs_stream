-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION dggs_stream UPDATE TO '0.10.1'" to load this file. \quit

-- 0.10.1 declares the same SQL functions as 0.10.0; only the shared library changed.
-- This script exists so that `ALTER EXTENSION dggs_stream UPDATE` moves a 0.10.0
-- database to 0.10.1 once the new library and scripts are installed.
