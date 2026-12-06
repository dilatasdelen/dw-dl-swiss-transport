-- Run as the database administrator in datavault after the original Gold receiver DDL.
-- Creates missing roles/accounts; NEVER sets or resets passwords.
\set ON_ERROR_STOP on
BEGIN;
DO $$
BEGIN
    IF current_database() <> 'datavault' THEN RAISE EXCEPTION 'Connect to datavault'; END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='gold_loader') THEN
        CREATE ROLE gold_loader NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='tableau_reader') THEN
        CREATE ROLE tableau_reader NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='gold_loader_user') THEN
        CREATE ROLE gold_loader_user LOGIN;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='tableau_user') THEN
        CREATE ROLE tableau_user LOGIN;
    END IF;
END $$;
GRANT gold_loader TO gold_loader_user;
GRANT tableau_reader TO tableau_user;
GRANT CONNECT ON DATABASE datavault TO gold_loader,tableau_reader;
GRANT USAGE ON SCHEMA gold TO gold_loader,tableau_reader;
GRANT SELECT,INSERT,UPDATE,DELETE ON
    gold.weather_impact,gold.stop_differences,gold.elevation_patterns,gold.network_hotspots
TO gold_loader;
GRANT SELECT ON
    gold.weather_impact,gold.stop_differences,gold.elevation_patterns,gold.network_hotspots
TO tableau_reader;
COMMIT;
-- Set passwords privately afterward using psql: \password gold_loader_user
-- and \password tableau_user. Do not commit passwords or connection secrets.
