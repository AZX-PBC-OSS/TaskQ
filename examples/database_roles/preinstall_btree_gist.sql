-- Pre-install btree_gist for the 01.00.61 post-phase fence migration.
--
-- Run once per database as the database owner or a superuser:
--   psql -v ON_ERROR_STOP=1 -f examples/database_roles/preinstall_btree_gist.sql
--
-- Without this prerequisite, the migration identity needs CREATE privilege on
-- the database to install the trusted extension itself.
\set ON_ERROR_STOP on

CREATE EXTENSION IF NOT EXISTS btree_gist WITH SCHEMA public;
