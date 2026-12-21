-- Wallet Service: one-time PostgreSQL bootstrap (docs/database.md).
--
-- Creates the two roles and the database that `wallet migrate` expects, and
-- locks the database down so only those roles can use it. Run it as a
-- PostgreSQL superuser with psql, BEFORE the first `wallet migrate`:
--
--   psql "postgres://postgres@db.example:5432/postgres" -X \
--     -v db=wallet \
--     -v owner_password="$WALLET_OWNER_PASSWORD" \
--     -v app_password="$WALLET_APP_PASSWORD" \
--     -f deploy/postgres/bootstrap.sql
--
-- Variables:
--   db              database name (default: wallet)
--   owner_password  password of wallet_owner (required)
--   app_password    password of wallet_app (required)
--
-- Safe to re-run: existing roles get the given passwords and attributes again
-- (use this to rotate passwords) and wallet_app loses any role memberships;
-- an existing database is only re-owned and re-locked, never dropped.
--
-- The role names are fixed: migrations/00007_grants.sql grants to wallet_app,
-- and the service refuses to run as the table owner or as a superuser.

\set ON_ERROR_STOP on

\if :{?db}
\else
  \set db wallet
\endif
\if :{?owner_password}
\else
  DO $$ BEGIN RAISE EXCEPTION 'bootstrap: pass -v owner_password=...'; END $$;
\endif
\if :{?app_password}
\else
  DO $$ BEGIN RAISE EXCEPTION 'bootstrap: pass -v app_password=...'; END $$;
\endif

-- 1. Roles. Neither role may be a superuser, create roles or databases,
--    replicate, or bypass row-level security.
SELECT 'CREATE ROLE wallet_owner'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'wallet_owner') \gexec
SELECT 'CREATE ROLE wallet_app'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'wallet_app') \gexec

ALTER ROLE wallet_owner LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS
  PASSWORD :'owner_password';
ALTER ROLE wallet_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS
  PASSWORD :'app_password';

-- wallet_app must not inherit the owner's rights through role membership:
-- remove every membership it holds (including wallet_owner).
SELECT format('REVOKE %I FROM wallet_app', g.rolname)
FROM pg_auth_members m
JOIN pg_roles g ON g.oid = m.roleid
JOIN pg_roles u ON u.oid = m.member
WHERE u.rolname = 'wallet_app' \gexec

-- 2. Database, owned by wallet_owner. UTF8 with C collation, the same as
--    the test databases.
SELECT format('CREATE DATABASE %I OWNER wallet_owner TEMPLATE template0 ENCODING %L LC_COLLATE %L LC_CTYPE %L',
              :'db', 'UTF8', 'C', 'C')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'db') \gexec

ALTER DATABASE :"db" OWNER TO wallet_owner;
-- Only the two roles may connect; nobody else gets TEMP either.
REVOKE ALL ON DATABASE :"db" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"db" TO wallet_app;

-- 3. Schema. wallet_owner owns public and is the only role that can create
--    objects in it; wallet_app can only use what the migrations grant.
\connect :"db"
ALTER SCHEMA public OWNER TO wallet_owner;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO wallet_app;

\echo 'bootstrap: done. Next: wallet migrate as wallet_owner, then serve/seed as wallet_app.'
