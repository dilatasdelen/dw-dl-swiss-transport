-- Add versioned lookup receivers only. Does not change summary data.
-- Run as datavault_admin in datavault. Fail on existing names to expose drift.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL lock_timeout='10s';
CREATE TABLE gold.station_lookup (
    reference_feed_version text NOT NULL,
    stop_id text NOT NULL,
    stop_name text,
    didok text,
    stop_lat double precision,
    stop_lon double precision,
    study_canton_code text,
    canton_join_status text,
    in_study_area boolean,
    boundary_release text,
    boundary_crs text,
    location_type text,
    parent_station text,
    canton_number bigint,
    canton_name text,
    canton_candidate_count bigint,
    boundary_layer text,
    canton_joined_at_utc timestamptz,
    PRIMARY KEY (reference_feed_version,stop_id)
);
CREATE INDEX station_lookup_didok_idx ON gold.station_lookup(didok,reference_feed_version);
COMMENT ON TABLE gold.station_lookup IS
    'Six pinned Silver GTFS stop references, including platforms and out-of-study stops; no historical name inference.';
COMMENT ON COLUMN gold.station_lookup.didok IS
    'Not unique: multiple stops/platforms and feed versions may share a DIDOK. Do not directly join unversioned station summaries without resolving this grain.';
CREATE TABLE gold.gtfs_route_lookup (
    reference_feed_version text NOT NULL,
    route_id text NOT NULL,
    agency_id text,
    route_short_name text,
    route_long_name text,
    route_desc text,
    route_type text,
    PRIMARY KEY (reference_feed_version,route_id)
);
COMMENT ON TABLE gold.gtfs_route_lookup IS
    'routes.txt from the six exact pinned GTFS ZIPs. Join persistence only where route_namespace=gtfs_route; Ist-Daten line codes remain separate.';
GRANT SELECT,INSERT,DELETE ON gold.station_lookup,gold.gtfs_route_lookup TO gold_loader;
GRANT SELECT ON gold.station_lookup,gold.gtfs_route_lookup TO tableau_reader;
COMMIT;
