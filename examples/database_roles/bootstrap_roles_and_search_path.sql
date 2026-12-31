-- Bootstrap the TaskQ database roles and a safe search_path.
--
-- Run as the administrative role that creates cluster roles:
--   psql -v ON_ERROR_STOP=1 -f examples/database_roles/bootstrap_roles_and_search_path.sql
--
-- Environment overrides (all optional):
--   TASKQ_SCHEMA_NAME      TaskQ schema (default: taskq)
--   TASKQ_OWNER_ROLE       NOLOGIN shared owner role (default: taskq_owner)
--   TASKQ_MIGRATION_ROLES  space-separated migration identities (default: taskq_migrate)
--   TASKQ_RUNTIME_ROLES    space-separated runtime roles (default: taskq_runtime)
--
-- The statements are idempotent. Roles that already exist, including managed
-- identity login roles, are left untouched apart from their search_path and
-- the migration roles' database CREATE grant. The session must own the
-- current database or hold CREATE WITH GRANT OPTION on it (or be superuser)
-- so it can grant database CREATE to the migration roles. A non-superuser
-- CREATEROLE session additionally grants itself INHERIT TRUE, SET TRUE
-- membership on the shared owner role and every migration role it still
-- lacks it on (see the step below); superuser sessions are left untouched. On
-- PostgreSQL 16 and newer the session also needs ADMIN OPTION on every
-- PRE-EXISTING role it touches — directly or through inheritable membership
-- in a role that holds it — or the read-only preflight below refuses before
-- any mutation.
-- New login roles are created without passwords; set credentials through
-- your cluster's managed identity, IAM, certificate, or DBA-managed
-- password method.
\set ON_ERROR_STOP on

\getenv schema_name TASKQ_SCHEMA_NAME
\if :{?schema_name}
\else
\set schema_name taskq
\endif

\getenv owner_role TASKQ_OWNER_ROLE
\if :{?owner_role}
\else
\set owner_role taskq_owner
\endif

\getenv migration_roles TASKQ_MIGRATION_ROLES
\if :{?migration_roles}
\else
\set migration_roles taskq_migrate
\endif

\getenv runtime_roles TASKQ_RUNTIME_ROLES
\if :{?runtime_roles}
\else
\set runtime_roles taskq_runtime
\endif

-- Read-only preflight: a non-superuser CREATEROLE session needs the admin
-- rights the later batches exercise, including the database grant authority
-- the migration-role CREATE grant needs; without it PostgreSQL emits only a
-- no-privileges warning and exits 0. Without the admin rights PostgreSQL
-- 16+ aborts partway through, after earlier \gexec batches have already
-- committed, so refuse up front instead. Superuser sessions already hold
-- every right and skip the checks. Each refusal is emitted as a single-quoted
-- DO block whose message is a parameterized RAISE argument, so role names
-- containing %, quotes, backslashes, or dollar signs cannot break the
-- formatting or the quoting.
WITH preflight_role(role_name) AS (
    SELECT :'owner_role'
    UNION ALL
    SELECT unnest(regexp_split_to_array(:'migration_roles', '[[:space:]]+'))
    UNION ALL
    SELECT unnest(regexp_split_to_array(:'runtime_roles', '[[:space:]]+'))
),
refusal(message) AS (
    SELECT format(
        'taskq bootstrap requires the CREATEROLE attribute, which %s lacks; run as a CREATEROLE or superuser role',
        current_user
    )
      WHERE NOT (SELECT rolcreaterole FROM pg_catalog.pg_roles WHERE rolname = current_user)
    UNION ALL
    SELECT format(
        'taskq bootstrap requires ownership of database %s or CREATE WITH GRANT OPTION on it, which %s lacks; run as the database owner or grant that privilege and re-run',
        current_database(),
        current_user
    )
      WHERE NOT pg_catalog.has_database_privilege(
          current_user,
          current_database(),
          'CREATE WITH GRANT OPTION'
      )
    UNION ALL
    SELECT format(
        'taskq bootstrap cannot manage pre-existing superuser role %s from a non-superuser session',
        r.role_name
    )
      FROM preflight_role AS r
      JOIN pg_catalog.pg_roles AS g ON g.rolname = r.role_name
     WHERE r.role_name <> ''
       AND r.role_name <> current_user
       AND g.rolsuper
    UNION ALL
    SELECT format(
        'taskq bootstrap requires ADMIN OPTION on pre-existing role %s, which %s lacks; grant it (for example as the platform administrator) and re-run',
        r.role_name,
        current_user
    )
      FROM preflight_role AS r
      JOIN pg_catalog.pg_roles AS g ON g.rolname = r.role_name
     WHERE r.role_name <> ''
       AND r.role_name <> current_user
       AND NOT EXISTS (
           SELECT 1
             FROM pg_catalog.pg_auth_members AS am
            WHERE am.roleid = g.oid
              AND am.admin_option
              AND pg_catalog.pg_has_role(
                  current_user, pg_catalog.pg_get_userbyid(am.member), 'USAGE'
              )
       )
)
SELECT format(
           'DO %L;',
           format('BEGIN RAISE EXCEPTION ''%%'', %L; END', refusal.message)
       )
  FROM refusal
 WHERE NOT (SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = current_user)
\gexec

SELECT format('CREATE ROLE %I NOLOGIN', :'owner_role')
 WHERE NOT EXISTS (
     SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = :'owner_role'
 )
\gexec

SELECT format('CREATE ROLE %I LOGIN', role_name)
  FROM regexp_split_to_table(:'migration_roles', '[[:space:]]+') AS roles(role_name)
 WHERE role_name <> ''
   AND NOT EXISTS (
       SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = roles.role_name
   )
 ORDER BY role_name
\gexec

-- The initial migration uses CREATE SCHEMA IF NOT EXISTS, which requires
-- database CREATE even when the shared-owner schema already exists.
SELECT format('GRANT CREATE ON DATABASE %I TO %I', current_database(), role_name)
  FROM regexp_split_to_table(:'migration_roles', '[[:space:]]+') AS roles(role_name)
 WHERE role_name <> ''
 ORDER BY role_name
\gexec

SELECT format('CREATE ROLE %I LOGIN', role_name)
  FROM regexp_split_to_table(:'runtime_roles', '[[:space:]]+') AS roles(role_name)
 WHERE role_name <> ''
   AND NOT EXISTS (
       SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = roles.role_name
   )
 ORDER BY role_name
\gexec

-- PostgreSQL 16 and newer grant a CREATEROLE non-superuser only an inert
-- membership (ADMIN OPTION, INHERIT FALSE, SET FALSE) in the roles it
-- creates, which cannot run the ALTER DEFAULT PRIVILEGES FOR ROLE and
-- ALTER ... OWNER TO statements of `taskq roles apply`. A non-superuser
-- session therefore grants itself INHERIT TRUE, SET TRUE membership on the
-- shared owner role and every migration role it still lacks it on;
-- superuser sessions skip this, they already hold every right.
SELECT format('GRANT %I TO %I WITH INHERIT TRUE, SET TRUE', role_name, current_user)
  FROM (
        SELECT :'owner_role' AS role_name
        UNION ALL
        SELECT unnest(regexp_split_to_array(:'migration_roles', '[[:space:]]+'))
       ) AS roles(role_name)
 WHERE role_name <> ''
   AND role_name <> current_user
   AND NOT (SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = current_user)
   AND NOT COALESCE((
        SELECT pg_catalog.pg_has_role(current_user, r.rolname, 'USAGE')
             AND pg_catalog.pg_has_role(current_user, r.rolname, 'SET')
          FROM pg_catalog.pg_roles AS r
         WHERE r.rolname = roles.role_name
       ), false)
 ORDER BY role_name
\gexec

SELECT format('ALTER ROLE %I SET search_path = %I, public', role_name, :'schema_name')
  FROM (
        SELECT :'owner_role' AS role_name
        UNION ALL
        SELECT unnest(regexp_split_to_array(:'migration_roles', '[[:space:]]+'))
        UNION ALL
        SELECT unnest(regexp_split_to_array(:'runtime_roles', '[[:space:]]+'))
       ) AS roles(role_name)
 WHERE role_name <> ''
 ORDER BY role_name
\gexec
