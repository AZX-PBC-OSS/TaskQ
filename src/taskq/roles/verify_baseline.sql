-- TaskQ database role baseline (verify).
--
-- Read-only catalog inspection. Parameters are read from the same session
-- settings written by `taskq roles verify` and `render_verify_baseline_sql`:
--
--   taskq_roles.schema             schema identifier
--   taskq_roles.owner_role         shared owner role name
--   taskq_roles.migration_roles    JSON array of migration role names
--   taskq_roles.runtime_roles      JSON array of runtime role names
--   taskq_roles.exclude_workflows  boolean
--   taskq_roles.exclude_leader     boolean
--
-- Returns one row per finding with columns code, role_name, object_name,
-- privilege, message. An empty result means every check passed.

WITH RECURSIVE settings AS (
    SELECT
        NULLIF(pg_catalog.current_setting('taskq_roles.schema', true), '') AS schema_name,
        NULLIF(pg_catalog.current_setting('taskq_roles.owner_role', true), '') AS owner_role,
        COALESCE(
            NULLIF(pg_catalog.current_setting('taskq_roles.migration_roles', true), ''),
            '[]'
        )::jsonb AS migration_roles_json,
        COALESCE(
            NULLIF(pg_catalog.current_setting('taskq_roles.runtime_roles', true), ''),
            '[]'
        )::jsonb AS runtime_roles_json,
        COALESCE(
            NULLIF(pg_catalog.current_setting('taskq_roles.exclude_workflows', true), ''),
            'false'
        )::boolean AS exclude_workflows,
        COALESCE(
            NULLIF(pg_catalog.current_setting('taskq_roles.exclude_leader', true), ''),
            'false'
        )::boolean AS exclude_leader
),
-- require_schema admits ASCII identifiers up to PostgreSQL's 63-byte
-- NAMEDATALEN limit, so the catalog row resolves with the exact name.
context AS (
    SELECT
        s.schema_name,
        s.owner_role,
        s.migration_roles_json,
        s.runtime_roles_json,
        s.exclude_workflows,
        s.exclude_leader,
        n.oid AS schema_oid
      FROM settings AS s
      LEFT JOIN pg_catalog.pg_namespace AS n
        ON n.nspname = s.schema_name
),
owner_role AS (
    SELECT
        c.owner_role AS role_name,
        r.oid AS role_oid
      FROM context AS c
      LEFT JOIN pg_catalog.pg_roles AS r
        ON r.rolname = c.owner_role
),
migration_role AS (
    SELECT
        mr.role_name,
        r.oid AS role_oid
      FROM context AS c
     CROSS JOIN LATERAL jsonb_array_elements_text(c.migration_roles_json) AS mr(role_name)
      LEFT JOIN pg_catalog.pg_roles AS r
        ON r.rolname = mr.role_name
),
runtime_role AS (
    SELECT
        rr.role_name,
        r.oid AS role_oid,
        r.rolsuper
      FROM context AS c
     CROSS JOIN LATERAL jsonb_array_elements_text(c.runtime_roles_json) AS rr(role_name)
      LEFT JOIN pg_catalog.pg_roles AS r
        ON r.rolname = rr.role_name
),
-- Required privileges must be usable without SET ROLE. Forbidden privileges
-- and delegation rights also matter on roles the runtime identity can assume.
-- PostgreSQL's usable reachability from a runtime role is every role it may
-- SET ROLE to (set_option edges, evaluated from SESSION_USER) followed by
-- every role whose privileges it then inherits (inherit_option edges from
-- the assumed role). Neither pg_has_role 'USAGE' nor 'SET' composes that
-- SET* -> INHERIT* chain, so the closure is computed directly over
-- pg_auth_members: SET* first, then INHERIT* from each reachable role.
-- Inert memberships (both options false) and INHERIT -> SET chains (SET ROLE
-- evaluates reachability from SESSION_USER, not CURRENT_USER) are never
-- traversed, and UNION deduplication keeps each closure cycle-safe.
runtime_set_role AS (
    SELECT
        rt.role_name,
        rt.role_oid,
        rt.role_oid AS set_role_oid
      FROM runtime_role AS rt
     WHERE rt.role_oid IS NOT NULL
    UNION
    SELECT
        rs.role_name,
        rs.role_oid,
        am.roleid
      FROM runtime_set_role AS rs
      JOIN pg_catalog.pg_auth_members AS am
        ON am.member = rs.set_role_oid
       AND am.set_option
),
runtime_access_role AS (
    SELECT
        rs.role_name,
        rs.role_oid,
        rs.set_role_oid AS access_role_oid
      FROM runtime_set_role AS rs
    UNION
    SELECT
        ra.role_name,
        ra.role_oid,
        am.roleid
      FROM runtime_access_role AS ra
      JOIN pg_catalog.pg_auth_members AS am
        ON am.member = ra.access_role_oid
       AND am.inherit_option
),
grantor_role AS (
    SELECT o.role_name, o.role_oid
      FROM owner_role AS o
     WHERE o.role_oid IS NOT NULL
    UNION
    SELECT m.role_name, m.role_oid
      FROM migration_role AS m
     WHERE m.role_oid IS NOT NULL
),
relation AS (
    SELECT
        c.oid,
        c.relname,
        c.relkind,
        c.relowner,
        ctx.schema_name,
        ctx.exclude_workflows,
        ctx.exclude_leader
      FROM pg_catalog.pg_class AS c
      JOIN context AS ctx
        ON c.relnamespace = ctx.schema_oid
     WHERE c.relkind IN ('r', 'p', 'f', 'v', 'm', 'S', 'i', 'I')
       AND NOT EXISTS (
           SELECT 1
             FROM pg_catalog.pg_depend AS d
            WHERE d.classid = 'pg_catalog.pg_class'::regclass
              AND d.objid = c.oid
              AND d.deptype = 'e'
       )
),
function_obj AS (
    SELECT
        p.oid,
        p.proname,
        p.proowner,
        p.prosecdef,
        pg_catalog.pg_get_function_identity_arguments(p.oid) AS identity_args
      FROM pg_catalog.pg_proc AS p
      JOIN context AS ctx
        ON p.pronamespace = ctx.schema_oid
     WHERE NOT EXISTS (
         SELECT 1
           FROM pg_catalog.pg_depend AS d
          WHERE d.classid = 'pg_catalog.pg_proc'::regclass
            AND d.objid = p.oid
            AND d.deptype = 'e'
     )
),
-- Relation row types are included alongside standalone types. Array-type
-- privileges derive from their element type and cannot be set directly.
type_obj AS (
    SELECT
        t.oid,
        t.typname,
        t.typtype,
        t.typowner
      FROM pg_catalog.pg_type AS t
      JOIN context AS ctx
        ON t.typnamespace = ctx.schema_oid
     WHERE (
         t.typtype IN ('e', 'r', 'd')
         OR (
             t.typtype = 'c'
             AND EXISTS (
                 SELECT 1
                   FROM pg_catalog.pg_class AS c
                  WHERE c.oid = t.typrelid
                    AND c.relkind IN ('c', 'r', 'p', 'f', 'v', 'm')
             )
         )
     )
       AND NOT EXISTS (
           SELECT 1
             FROM pg_catalog.pg_depend AS d
            WHERE d.classid = 'pg_catalog.pg_type'::regclass
              AND d.objid = t.oid
              AND d.deptype = 'e'
       )
),
statistic_obj AS (
    SELECT
        s.oid,
        s.stxname,
        s.stxowner
      FROM pg_catalog.pg_statistic_ext AS s
      JOIN context AS ctx
        ON s.stxnamespace = ctx.schema_oid
     WHERE NOT EXISTS (
         SELECT 1
           FROM pg_catalog.pg_depend AS d
          WHERE d.classid = 'pg_catalog.pg_statistic_ext'::regclass
            AND d.objid = s.oid
            AND d.deptype = 'e'
     )
),
table_priv(privilege) AS (
    VALUES
        ('SELECT'),
        ('INSERT'),
        ('UPDATE'),
        ('DELETE'),
        ('TRUNCATE'),
        ('REFERENCES'),
        ('TRIGGER'),
        ('MAINTAIN')
),
sequence_priv(privilege) AS (
    VALUES
        ('USAGE'),
        ('SELECT'),
        ('UPDATE')
),
default_acl_entry AS (
    SELECT
        d.defaclnamespace,
        d.defaclrole AS grantor_oid,
        d.defaclobjtype::text AS objtype,
        exploded.grantee AS grantee_oid,
        exploded.privilege_type AS privilege,
        exploded.is_grantable
      FROM pg_catalog.pg_default_acl AS d
      JOIN context AS ctx
        ON d.defaclnamespace = 0
        OR d.defaclnamespace = ctx.schema_oid
     CROSS JOIN LATERAL pg_catalog.aclexplode(d.defaclacl) AS exploded
),
-- The class-wide default policy is grantor-independent, so forbidden
-- defaults and grant-option defaults can be evaluated across every grantor
-- in pg_default_acl, not only the configured owner and migration roles.
default_policy AS (
    SELECT
        rule.objtype,
        rule.privilege,
        CASE
            WHEN rule.objtype = 'f' AND rule.privilege = 'EXECUTE' THEN true
            WHEN rule.objtype = 'T' AND rule.privilege = 'USAGE' THEN true
            WHEN rule.objtype = 'r'
                 AND NOT (ctx.exclude_workflows OR ctx.exclude_leader)
                 AND rule.privilege IN ('SELECT', 'INSERT', 'UPDATE', 'DELETE') THEN true
            WHEN rule.objtype = 'S'
                 AND NOT ctx.exclude_workflows
                 AND rule.privilege IN ('USAGE', 'SELECT') THEN true
            ELSE false
        END AS is_required,
        CASE
            WHEN rule.objtype = 'r'
                 AND (ctx.exclude_workflows OR ctx.exclude_leader) THEN true
            WHEN rule.objtype = 'r'
                 AND rule.privilege IN ('TRUNCATE', 'REFERENCES', 'TRIGGER', 'MAINTAIN') THEN true
            WHEN rule.objtype = 'S' AND ctx.exclude_workflows THEN true
            WHEN rule.objtype = 'S' AND rule.privilege = 'UPDATE' THEN true
            ELSE false
        END AS is_forbidden
      FROM context AS ctx
     CROSS JOIN (
         VALUES
             ('r', 'SELECT'),
             ('r', 'INSERT'),
             ('r', 'UPDATE'),
             ('r', 'DELETE'),
             ('r', 'TRUNCATE'),
             ('r', 'REFERENCES'),
             ('r', 'TRIGGER'),
             ('r', 'MAINTAIN'),
             ('S', 'USAGE'),
             ('S', 'SELECT'),
             ('S', 'UPDATE'),
             ('f', 'EXECUTE'),
             ('T', 'USAGE')
     ) AS rule(objtype, privilege)
),
-- Only configured grantors are REQUIRED to define defaults, so the missing
-- check stays scoped to the owner and listed migration roles.
default_rule AS (
    SELECT
        ctx.schema_name,
        ctx.schema_oid,
        rt.role_name,
        rt.role_oid,
        g.role_name AS grantor_name,
        g.role_oid AS grantor_oid,
        p.objtype,
        p.privilege,
        p.is_required,
        p.is_forbidden
      FROM context AS ctx
     CROSS JOIN runtime_role AS rt
     CROSS JOIN grantor_role AS g
     CROSS JOIN default_policy AS p
     WHERE ctx.schema_oid IS NOT NULL
       AND rt.role_oid IS NOT NULL
       AND g.role_oid IS NOT NULL
),
relation_rule AS (
    SELECT
        rel.oid AS rel_oid,
        rel.relname,
        rel.relkind,
        rel.schema_name,
        rt.role_name,
        rt.role_oid,
        p.privilege,
        CASE
            WHEN (
                rel.exclude_workflows AND left(rel.relname, 3) = 'wf_'
            ) OR (
                rel.exclude_leader
                AND rel.relkind IN ('r', 'p', 'f')
                AND rel.relname = 'maintenance_leader'
            ) THEN false
            WHEN rel.relkind IN ('v', 'm') OR rel.relname = 'schema_migrations' THEN
                p.privilege = 'SELECT'
            ELSE p.privilege IN ('SELECT', 'INSERT', 'UPDATE', 'DELETE')
        END AS is_required,
        CASE
            WHEN (
                rel.exclude_workflows AND left(rel.relname, 3) = 'wf_'
            ) OR (
                rel.exclude_leader
                AND rel.relkind IN ('r', 'p', 'f')
                AND rel.relname = 'maintenance_leader'
            ) THEN true
            WHEN rel.relkind IN ('v', 'm') OR rel.relname = 'schema_migrations' THEN
                p.privilege <> 'SELECT'
            ELSE p.privilege IN ('TRUNCATE', 'REFERENCES', 'TRIGGER', 'MAINTAIN')
        END AS is_forbidden
      FROM relation AS rel
     CROSS JOIN runtime_role AS rt
     CROSS JOIN table_priv AS p
     WHERE rel.relkind IN ('r', 'p', 'f', 'v', 'm')
       AND rt.role_oid IS NOT NULL
),
sequence_rule AS (
    SELECT
        rel.oid AS rel_oid,
        rel.relname,
        rel.schema_name,
        rt.role_name,
        rt.role_oid,
        p.privilege,
        CASE
            WHEN rel.exclude_workflows AND left(rel.relname, 3) = 'wf_' THEN false
            ELSE p.privilege IN ('USAGE', 'SELECT')
        END AS is_required,
        CASE
            WHEN rel.exclude_workflows AND left(rel.relname, 3) = 'wf_' THEN true
            ELSE p.privilege = 'UPDATE'
        END AS is_forbidden
      FROM relation AS rel
     CROSS JOIN runtime_role AS rt
     CROSS JOIN sequence_priv AS p
     WHERE rel.relkind = 'S'
       AND rt.role_oid IS NOT NULL
),
forbidden_default_acl AS (
    SELECT DISTINCT
        ctx.schema_name,
        rt.role_name,
        pg_catalog.pg_get_userbyid(e.grantor_oid)::text AS grantor_name,
        p.objtype,
        p.privilege,
        e.defaclnamespace
      FROM context AS ctx
     CROSS JOIN runtime_role AS rt
      JOIN default_policy AS p
        ON p.is_forbidden
      JOIN default_acl_entry AS e
        ON e.objtype = p.objtype
       AND e.privilege = p.privilege
     WHERE rt.role_oid IS NOT NULL
       AND (
           e.grantee_oid = rt.role_oid
           OR EXISTS (
               SELECT 1
                 FROM runtime_access_role AS ar
                WHERE ar.role_oid = rt.role_oid
                  AND ar.access_role_oid = e.grantee_oid
           )
       )
),
forbidden_default_grant_option AS (
    SELECT DISTINCT
        ctx.schema_name,
        rt.role_name,
        pg_catalog.pg_get_userbyid(e.grantor_oid)::text AS grantor_name,
        p.objtype,
        p.privilege,
        e.defaclnamespace
      FROM context AS ctx
     CROSS JOIN runtime_role AS rt
      JOIN default_policy AS p
        ON p.is_required
      JOIN default_acl_entry AS e
        ON e.objtype = p.objtype
       AND e.privilege = p.privilege
     WHERE rt.role_oid IS NOT NULL
       AND e.is_grantable
       AND (
           e.grantee_oid = rt.role_oid
           OR EXISTS (
               SELECT 1
                 FROM runtime_access_role AS ar
                WHERE ar.role_oid = rt.role_oid
                  AND ar.access_role_oid = e.grantee_oid
           )
       )
),
-- PUBLIC default privileges are reported under their own role name. Any
-- schema-scoped PUBLIC default is forbidden across all four classes. Global
-- defaults keep PostgreSQL's built-in PUBLIC EXECUTE on FUNCTIONS and USAGE
-- on TYPES (present whenever any DBA touched global defaults), so only
-- TABLES and SEQUENCES are rejected globally.
public_default_acl AS (
    SELECT DISTINCT
        ctx.schema_name,
        pg_catalog.pg_get_userbyid(e.grantor_oid)::text AS grantor_name,
        e.objtype,
        e.privilege,
        e.defaclnamespace
      FROM context AS ctx
      JOIN default_acl_entry AS e
        ON e.grantee_oid = 0
       AND (
           e.defaclnamespace = ctx.schema_oid
           OR (e.defaclnamespace = 0 AND e.objtype IN ('r', 'S'))
       )
     WHERE ctx.schema_oid IS NOT NULL
),
findings AS (
    SELECT
        'missing_schema'::text AS code,
        NULL::text AS role_name,
        c.schema_name AS object_name,
        NULL::text AS privilege,
        CASE
            WHEN c.schema_name IS NULL THEN 'taskq_roles.schema is not set'
            ELSE format('schema %s does not exist', c.schema_name)
        END AS message
      FROM context AS c
     WHERE c.schema_oid IS NULL

    UNION ALL

    SELECT
        'missing_role',
        o.role_name,
        NULL::text,
        NULL::text,
        CASE
            WHEN o.role_name IS NULL THEN 'taskq_roles.owner_role is not set'
            ELSE format('owner role %s does not exist', o.role_name)
        END
      FROM owner_role AS o
     WHERE o.role_oid IS NULL

    UNION ALL

    SELECT
        'missing_role',
        m.role_name,
        NULL::text,
        NULL::text,
        format('migration role %s does not exist', m.role_name)
      FROM migration_role AS m
     WHERE m.role_oid IS NULL

    UNION ALL

    SELECT
        'missing_role',
        rt.role_name,
        NULL::text,
        NULL::text,
        format('runtime role %s does not exist', rt.role_name)
      FROM runtime_role AS rt
     WHERE rt.role_oid IS NULL

    UNION ALL

    SELECT
        'forbidden_superuser',
        rt.role_name,
        NULL::text,
        NULL::text,
        format('runtime role %s must not be a superuser', rt.role_name)
      FROM runtime_role AS rt
     WHERE rt.role_oid IS NOT NULL
       AND rt.rolsuper

    UNION ALL

    SELECT
        'missing_owner_membership',
        m.role_name,
        o.role_name,
        NULL::text,
        format(
            'migration role %s is not a direct member of owner role %s',
            m.role_name,
            o.role_name
        )
      FROM migration_role AS m
     CROSS JOIN owner_role AS o
     WHERE m.role_oid IS NOT NULL
       AND o.role_oid IS NOT NULL
       AND NOT EXISTS (
           SELECT 1
             FROM pg_catalog.pg_auth_members AS am
            WHERE am.roleid = o.role_oid
              AND am.member = m.role_oid
       )

    UNION ALL

    SELECT
        'invalid_owner_membership',
        m.role_name,
        o.role_name,
        NULL::text,
        format(
            'migration role %s membership in owner role %s must be WITH INHERIT TRUE, SET TRUE',
            m.role_name,
            o.role_name
        )
      FROM migration_role AS m
     CROSS JOIN owner_role AS o
     WHERE m.role_oid IS NOT NULL
       AND o.role_oid IS NOT NULL
       -- PostgreSQL keeps one row per grantor. Effective INHERIT and SET are
       -- the OR of those grants, so one inert row must not mask another
       -- grantor's usable membership (the direct-membership check is above).
       AND NOT (
           pg_catalog.pg_has_role(m.role_oid, o.role_oid, 'USAGE')
           AND pg_catalog.pg_has_role(m.role_oid, o.role_oid, 'SET')
       )

    UNION ALL

    -- Direct membership rows name their grantors so an operator can run the
    -- matching `REVOKE ... GRANTED BY <grantor>`; on PostgreSQL 16+ a row
    -- granted by another role survives an unqualified REVOKE.
    SELECT
        'forbidden_owner_membership',
        rt.role_name,
        o.role_name,
        NULL::text,
        format(
            'runtime role %s must not be a member of owner role %s%s',
            rt.role_name,
            o.role_name,
            CASE WHEN direct.grantors IS NOT NULL
                THEN format(' (granted directly by %s)', direct.grantors)
                ELSE ' (granted through an intermediate role; revoke that membership manually)'
            END
        )
      FROM runtime_role AS rt
     CROSS JOIN owner_role AS o
     CROSS JOIN LATERAL (
         SELECT string_agg(
                    pg_catalog.pg_get_userbyid(am.grantor)::text,
                    ', '
                    ORDER BY pg_catalog.pg_get_userbyid(am.grantor)::text
                ) AS grantors
           FROM pg_catalog.pg_auth_members AS am
          WHERE am.roleid = o.role_oid
            AND am.member = rt.role_oid
     ) AS direct
     WHERE rt.role_oid IS NOT NULL
       AND o.role_oid IS NOT NULL
       AND pg_catalog.pg_has_role(rt.role_oid, o.role_oid, 'MEMBER')

    UNION ALL

    SELECT
        'forbidden_migration_membership',
        rt.role_name,
        m.role_name,
        NULL::text,
        format(
            'runtime role %s must not be a member of migration role %s%s',
            rt.role_name,
            m.role_name,
            CASE WHEN direct.grantors IS NOT NULL
                THEN format(' (granted directly by %s)', direct.grantors)
                ELSE ' (granted through an intermediate role; revoke that membership manually)'
            END
        )
      FROM runtime_role AS rt
     CROSS JOIN migration_role AS m
     CROSS JOIN LATERAL (
         SELECT string_agg(
                    pg_catalog.pg_get_userbyid(am.grantor)::text,
                    ', '
                    ORDER BY pg_catalog.pg_get_userbyid(am.grantor)::text
                ) AS grantors
           FROM pg_catalog.pg_auth_members AS am
          WHERE am.roleid = m.role_oid
            AND am.member = rt.role_oid
     ) AS direct
     WHERE rt.role_oid IS NOT NULL
       AND m.role_oid IS NOT NULL
       AND pg_catalog.pg_has_role(rt.role_oid, m.role_oid, 'MEMBER')

    UNION ALL

    -- DISTINCT collapses one finding per (runtime role, granted role): the
    -- closure can reach the same ADMIN OPTION holder through several assumed
    -- or inherited roles, and PostgreSQL records one row per grantor.
    SELECT DISTINCT
        'forbidden_role_admin_option',
        rt.role_name,
        granted.rolname,
        'ADMIN OPTION',
        format(
            'runtime role %s must not have ADMIN OPTION on role %s',
            rt.role_name,
            granted.rolname
        )
      FROM runtime_access_role AS rt
      JOIN pg_catalog.pg_auth_members AS am
        ON am.member = rt.access_role_oid
      JOIN pg_catalog.pg_roles AS granted
        ON granted.oid = am.roleid
     WHERE am.admin_option

    UNION ALL

    SELECT
        CASE
            WHEN EXISTS (
                SELECT 1 FROM runtime_role AS rt WHERE rt.role_oid = n.nspowner
            ) THEN 'forbidden_ownership'
            ELSE 'ownership_drift'
        END,
        pg_catalog.pg_get_userbyid(n.nspowner)::text,
        c.schema_name,
        NULL::text,
        CASE
            WHEN EXISTS (
                SELECT 1 FROM runtime_role AS rt WHERE rt.role_oid = n.nspowner
            ) THEN format(
                'runtime role %s must not own schema %s',
                pg_catalog.pg_get_userbyid(n.nspowner),
                c.schema_name
            )
            ELSE format(
                'schema %s is owned by role %s, expected owner role %s',
                c.schema_name,
                pg_catalog.pg_get_userbyid(n.nspowner),
                COALESCE(c.owner_role, '(unset)')
            )
        END
      FROM context AS c
      JOIN pg_catalog.pg_namespace AS n
        ON n.oid = c.schema_oid
     WHERE pg_catalog.pg_get_userbyid(n.nspowner) IS DISTINCT FROM c.owner_role

    UNION ALL

    SELECT
        CASE
            WHEN EXISTS (
                SELECT 1 FROM runtime_role AS rt WHERE rt.role_oid = rel.relowner
            ) THEN 'forbidden_ownership'
            ELSE 'ownership_drift'
        END,
        pg_catalog.pg_get_userbyid(rel.relowner)::text,
        format('%s.%s', rel.schema_name, rel.relname),
        NULL::text,
        CASE
            WHEN EXISTS (
                SELECT 1 FROM runtime_role AS rt WHERE rt.role_oid = rel.relowner
            ) THEN format(
                'runtime role %s must not own relation %s.%s',
                pg_catalog.pg_get_userbyid(rel.relowner),
                rel.schema_name,
                rel.relname
            )
            ELSE format(
                'relation %s.%s is owned by role %s, expected owner role %s',
                rel.schema_name,
                rel.relname,
                pg_catalog.pg_get_userbyid(rel.relowner),
                COALESCE(c.owner_role, '(unset)')
            )
        END
      FROM relation AS rel
     CROSS JOIN context AS c
     WHERE pg_catalog.pg_get_userbyid(rel.relowner) IS DISTINCT FROM c.owner_role

    UNION ALL

    SELECT
        CASE
            WHEN EXISTS (
                SELECT 1 FROM runtime_role AS rt WHERE rt.role_oid = f.proowner
            ) THEN 'forbidden_ownership'
            ELSE 'ownership_drift'
        END,
        pg_catalog.pg_get_userbyid(f.proowner)::text,
        format('%s.%s(%s)', c.schema_name, f.proname, f.identity_args),
        NULL::text,
        CASE
            WHEN EXISTS (
                SELECT 1 FROM runtime_role AS rt WHERE rt.role_oid = f.proowner
            ) THEN format(
                'runtime role %s must not own function %s.%s(%s)',
                pg_catalog.pg_get_userbyid(f.proowner),
                c.schema_name,
                f.proname,
                f.identity_args
            )
            ELSE format(
                'function %s.%s(%s) is owned by role %s, expected owner role %s',
                c.schema_name,
                f.proname,
                f.identity_args,
                pg_catalog.pg_get_userbyid(f.proowner),
                COALESCE(c.owner_role, '(unset)')
            )
        END
      FROM function_obj AS f
     CROSS JOIN context AS c
     WHERE pg_catalog.pg_get_userbyid(f.proowner) IS DISTINCT FROM c.owner_role

    UNION ALL

    SELECT
        CASE
            WHEN EXISTS (
                SELECT 1 FROM runtime_role AS rt WHERE rt.role_oid = t.typowner
            ) THEN 'forbidden_ownership'
            ELSE 'ownership_drift'
        END,
        pg_catalog.pg_get_userbyid(t.typowner)::text,
        format('%s.%s', c.schema_name, t.typname),
        NULL::text,
        CASE
            WHEN EXISTS (
                SELECT 1 FROM runtime_role AS rt WHERE rt.role_oid = t.typowner
            ) THEN format(
                'runtime role %s must not own type %s.%s',
                pg_catalog.pg_get_userbyid(t.typowner),
                c.schema_name,
                t.typname
            )
            ELSE format(
                'type %s.%s is owned by role %s, expected owner role %s',
                c.schema_name,
                t.typname,
                pg_catalog.pg_get_userbyid(t.typowner),
                COALESCE(c.owner_role, '(unset)')
            )
        END
      FROM type_obj AS t
     CROSS JOIN context AS c
     WHERE pg_catalog.pg_get_userbyid(t.typowner) IS DISTINCT FROM c.owner_role

    UNION ALL

    SELECT
        CASE
            WHEN EXISTS (
                SELECT 1 FROM runtime_role AS rt WHERE rt.role_oid = st.stxowner
            ) THEN 'forbidden_ownership'
            ELSE 'ownership_drift'
        END,
        pg_catalog.pg_get_userbyid(st.stxowner)::text,
        format('%s.%s', c.schema_name, st.stxname),
        NULL::text,
        CASE
            WHEN EXISTS (
                SELECT 1 FROM runtime_role AS rt WHERE rt.role_oid = st.stxowner
            ) THEN format(
                'runtime role %s must not own extended statistics %s.%s',
                pg_catalog.pg_get_userbyid(st.stxowner),
                c.schema_name,
                st.stxname
            )
            ELSE format(
                'extended statistics %s.%s is owned by role %s, expected owner role %s',
                c.schema_name,
                st.stxname,
                pg_catalog.pg_get_userbyid(st.stxowner),
                COALESCE(c.owner_role, '(unset)')
            )
        END
      FROM statistic_obj AS st
     CROSS JOIN context AS c
     WHERE pg_catalog.pg_get_userbyid(st.stxowner) IS DISTINCT FROM c.owner_role

    UNION ALL

    SELECT
        'missing_privilege',
        rt.role_name,
        c.schema_name,
        'USAGE',
        format(
            'runtime role %s is missing USAGE on schema %s',
            rt.role_name,
            c.schema_name
        )
      FROM runtime_role AS rt
     CROSS JOIN context AS c
     WHERE rt.role_oid IS NOT NULL
       AND c.schema_oid IS NOT NULL
       AND NOT pg_catalog.has_schema_privilege(rt.role_oid, c.schema_oid, 'USAGE')

    UNION ALL

    SELECT
        'forbidden_privilege',
        rt.role_name,
        c.schema_name,
        'CREATE',
        format(
            'runtime role %s must not have CREATE on schema %s',
            rt.role_name,
            c.schema_name
        )
      FROM runtime_role AS rt
     CROSS JOIN context AS c
     WHERE rt.role_oid IS NOT NULL
       AND c.schema_oid IS NOT NULL
       AND EXISTS (
           SELECT 1
             FROM runtime_access_role AS ar
            WHERE ar.role_oid = rt.role_oid
              AND pg_catalog.has_schema_privilege(ar.access_role_oid, c.schema_oid, 'CREATE')
       )

    UNION ALL

    SELECT
        'forbidden_grant_option',
        rt.role_name,
        c.schema_name,
        'USAGE',
        format(
            'runtime role %s must not have GRANT OPTION for USAGE on schema %s',
            rt.role_name,
            c.schema_name
        )
      FROM runtime_role AS rt
     CROSS JOIN context AS c
     WHERE rt.role_oid IS NOT NULL
       AND c.schema_oid IS NOT NULL
       AND EXISTS (
           SELECT 1
             FROM runtime_access_role AS ar
            WHERE ar.role_oid = rt.role_oid
              AND pg_catalog.has_schema_privilege(
                  ar.access_role_oid,
                  c.schema_oid,
                  'USAGE WITH GRANT OPTION'
              )
       )

    UNION ALL

    SELECT
        'missing_privilege',
        rr.role_name,
        format('%s.%s', rr.schema_name, rr.relname),
        rr.privilege,
        format(
            'runtime role %s is missing %s on %s %s.%s',
            rr.role_name,
            rr.privilege,
            CASE WHEN rr.relkind IN ('v', 'm') THEN 'view' ELSE 'table' END,
            rr.schema_name,
            rr.relname
        )
      FROM relation_rule AS rr
     WHERE rr.is_required
       AND NOT pg_catalog.has_table_privilege(rr.role_oid, rr.rel_oid, rr.privilege)

    UNION ALL

    SELECT
        'forbidden_privilege',
        rr.role_name,
        format('%s.%s', rr.schema_name, rr.relname),
        rr.privilege,
        format(
            'runtime role %s must not have %s on %s %s.%s',
            rr.role_name,
            rr.privilege,
            CASE WHEN rr.relkind IN ('v', 'm') THEN 'view' ELSE 'table' END,
            rr.schema_name,
            rr.relname
        )
      FROM relation_rule AS rr
     WHERE rr.is_forbidden
       AND EXISTS (
           SELECT 1
             FROM runtime_access_role AS ar
            WHERE ar.role_oid = rr.role_oid
              AND CASE
                  WHEN rr.privilege IN ('SELECT', 'INSERT', 'UPDATE', 'REFERENCES')
                      THEN pg_catalog.has_any_column_privilege(
                          ar.access_role_oid, rr.rel_oid, rr.privilege
                      )
                  ELSE pg_catalog.has_table_privilege(
                      ar.access_role_oid, rr.rel_oid, rr.privilege
                  )
              END
       )

    UNION ALL

    SELECT
        'forbidden_grant_option',
        rr.role_name,
        format('%s.%s', rr.schema_name, rr.relname),
        rr.privilege,
        format(
            'runtime role %s must not have GRANT OPTION for %s on %s %s.%s',
            rr.role_name,
            rr.privilege,
            CASE WHEN rr.relkind IN ('v', 'm') THEN 'view' ELSE 'table' END,
            rr.schema_name,
            rr.relname
        )
      FROM relation_rule AS rr
     WHERE rr.is_required
       AND EXISTS (
           SELECT 1
             FROM runtime_access_role AS ar
            WHERE ar.role_oid = rr.role_oid
              AND CASE
                  WHEN rr.privilege IN ('SELECT', 'INSERT', 'UPDATE')
                      THEN pg_catalog.has_any_column_privilege(
                          ar.access_role_oid,
                          rr.rel_oid,
                          rr.privilege || ' WITH GRANT OPTION'
                      )
                  ELSE pg_catalog.has_table_privilege(
                      ar.access_role_oid,
                      rr.rel_oid,
                      rr.privilege || ' WITH GRANT OPTION'
                  )
              END
       )

    UNION ALL

    SELECT
        'missing_privilege',
        sr.role_name,
        format('%s.%s', sr.schema_name, sr.relname),
        sr.privilege,
        format(
            'runtime role %s is missing %s on sequence %s.%s',
            sr.role_name,
            sr.privilege,
            sr.schema_name,
            sr.relname
        )
      FROM sequence_rule AS sr
     WHERE sr.is_required
       AND NOT pg_catalog.has_sequence_privilege(sr.role_oid, sr.rel_oid, sr.privilege)

    UNION ALL

    SELECT
        'forbidden_privilege',
        sr.role_name,
        format('%s.%s', sr.schema_name, sr.relname),
        sr.privilege,
        format(
            'runtime role %s must not have %s on sequence %s.%s',
            sr.role_name,
            sr.privilege,
            sr.schema_name,
            sr.relname
        )
      FROM sequence_rule AS sr
     WHERE sr.is_forbidden
       AND EXISTS (
           SELECT 1
             FROM runtime_access_role AS ar
            WHERE ar.role_oid = sr.role_oid
              AND pg_catalog.has_sequence_privilege(ar.access_role_oid, sr.rel_oid, sr.privilege)
       )

    UNION ALL

    SELECT
        'forbidden_grant_option',
        sr.role_name,
        format('%s.%s', sr.schema_name, sr.relname),
        sr.privilege,
        format(
            'runtime role %s must not have GRANT OPTION for %s on sequence %s.%s',
            sr.role_name,
            sr.privilege,
            sr.schema_name,
            sr.relname
        )
      FROM sequence_rule AS sr
     WHERE sr.is_required
       AND EXISTS (
           SELECT 1
             FROM runtime_access_role AS ar
            WHERE ar.role_oid = sr.role_oid
              AND pg_catalog.has_sequence_privilege(
                  ar.access_role_oid,
                  sr.rel_oid,
                  sr.privilege || ' WITH GRANT OPTION'
              )
       )

    UNION ALL

    SELECT
        'forbidden_security_definer',
        pg_catalog.pg_get_userbyid(f.proowner)::text,
        format('%s.%s(%s)', c.schema_name, f.proname, f.identity_args),
        'EXECUTE',
        format(
            'routine %s.%s(%s) is SECURITY DEFINER; remove it or convert it to SECURITY INVOKER',
            c.schema_name,
            f.proname,
            f.identity_args
        )
      FROM function_obj AS f
     CROSS JOIN context AS c
     WHERE f.prosecdef

    UNION ALL

    SELECT
        'missing_privilege',
        rt.role_name,
        format('%s.%s(%s)', c.schema_name, f.proname, f.identity_args),
        'EXECUTE',
        format(
            'runtime role %s is missing EXECUTE on function %s.%s(%s)',
            rt.role_name,
            c.schema_name,
            f.proname,
            f.identity_args
        )
      FROM function_obj AS f
     CROSS JOIN runtime_role AS rt
     CROSS JOIN context AS c
     WHERE rt.role_oid IS NOT NULL
       AND NOT pg_catalog.has_function_privilege(rt.role_oid, f.oid, 'EXECUTE')

    UNION ALL

    SELECT
        'forbidden_grant_option',
        rt.role_name,
        format('%s.%s(%s)', c.schema_name, f.proname, f.identity_args),
        'EXECUTE',
        format(
            'runtime role %s must not have GRANT OPTION for EXECUTE on function %s.%s(%s)',
            rt.role_name,
            c.schema_name,
            f.proname,
            f.identity_args
        )
      FROM function_obj AS f
     CROSS JOIN runtime_role AS rt
     CROSS JOIN context AS c
     WHERE rt.role_oid IS NOT NULL
       AND EXISTS (
           SELECT 1
             FROM runtime_access_role AS ar
            WHERE ar.role_oid = rt.role_oid
              AND pg_catalog.has_function_privilege(
                  ar.access_role_oid,
                  f.oid,
                  'EXECUTE WITH GRANT OPTION'
              )
       )

    UNION ALL

    SELECT
        'missing_privilege',
        rt.role_name,
        format('%s.%s', c.schema_name, t.typname),
        'USAGE',
        format(
            'runtime role %s is missing USAGE on type %s.%s',
            rt.role_name,
            c.schema_name,
            t.typname
        )
      FROM type_obj AS t
     CROSS JOIN runtime_role AS rt
     CROSS JOIN context AS c
     WHERE rt.role_oid IS NOT NULL
       AND NOT pg_catalog.has_type_privilege(rt.role_oid, t.oid, 'USAGE')

    UNION ALL

    SELECT
        'forbidden_grant_option',
        rt.role_name,
        format('%s.%s', c.schema_name, t.typname),
        'USAGE',
        format(
            'runtime role %s must not have GRANT OPTION for USAGE on type %s.%s',
            rt.role_name,
            c.schema_name,
            t.typname
        )
      FROM type_obj AS t
     CROSS JOIN runtime_role AS rt
     CROSS JOIN context AS c
     WHERE rt.role_oid IS NOT NULL
       AND EXISTS (
           SELECT 1
             FROM runtime_access_role AS ar
            WHERE ar.role_oid = rt.role_oid
              AND pg_catalog.has_type_privilege(
                  ar.access_role_oid,
                  t.oid,
                  'USAGE WITH GRANT OPTION'
              )
       )

    UNION ALL

    SELECT
        'forbidden_privilege',
        'PUBLIC',
        c.schema_name,
        'USAGE',
        format('PUBLIC must not have USAGE on schema %s', c.schema_name)
      FROM context AS c
     WHERE c.schema_oid IS NOT NULL
       AND pg_catalog.has_schema_privilege('public', c.schema_oid, 'USAGE')

    UNION ALL

    SELECT
        'forbidden_privilege',
        'PUBLIC',
        c.schema_name,
        'CREATE',
        format('PUBLIC must not have CREATE on schema %s', c.schema_name)
      FROM context AS c
     WHERE c.schema_oid IS NOT NULL
       AND pg_catalog.has_schema_privilege('public', c.schema_oid, 'CREATE')

    UNION ALL

    SELECT
        'forbidden_privilege',
        'PUBLIC',
        format('%s.%s', rel.schema_name, rel.relname),
        p.privilege,
        format(
            'PUBLIC must not have %s on %s %s.%s',
            p.privilege,
            CASE WHEN rel.relkind IN ('v', 'm') THEN 'view' ELSE 'table' END,
            rel.schema_name,
            rel.relname
        )
      FROM relation AS rel
     CROSS JOIN table_priv AS p
     WHERE rel.relkind IN ('r', 'p', 'f', 'v', 'm')
       AND CASE
           WHEN p.privilege IN ('SELECT', 'INSERT', 'UPDATE', 'REFERENCES')
               THEN pg_catalog.has_any_column_privilege('public', rel.oid, p.privilege)
           ELSE pg_catalog.has_table_privilege('public', rel.oid, p.privilege)
       END

    UNION ALL

    SELECT
        'forbidden_privilege',
        'PUBLIC',
        format('%s.%s', rel.schema_name, rel.relname),
        p.privilege,
        format(
            'PUBLIC must not have %s on sequence %s.%s',
            p.privilege,
            rel.schema_name,
            rel.relname
        )
      FROM relation AS rel
     CROSS JOIN sequence_priv AS p
     WHERE rel.relkind = 'S'
       AND pg_catalog.has_sequence_privilege('public', rel.oid, p.privilege)

    UNION ALL

    SELECT
        'forbidden_privilege',
        'PUBLIC',
        format('%s.%s(%s)', c.schema_name, f.proname, f.identity_args),
        'EXECUTE',
        format(
            'PUBLIC must not have EXECUTE on function %s.%s(%s)',
            c.schema_name,
            f.proname,
            f.identity_args
        )
      FROM function_obj AS f
     CROSS JOIN context AS c
     WHERE pg_catalog.has_function_privilege('public', f.oid, 'EXECUTE')

    UNION ALL

    SELECT
        'forbidden_privilege',
        'PUBLIC',
        format('%s.%s', c.schema_name, t.typname),
        'USAGE',
        format(
            'PUBLIC must not have USAGE on type %s.%s',
            c.schema_name,
            t.typname
        )
      FROM type_obj AS t
     CROSS JOIN context AS c
     WHERE pg_catalog.has_type_privilege('public', t.oid, 'USAGE')

    UNION ALL

    SELECT
        'missing_default_privilege',
        dr.role_name,
        format('%s defaults (%s)', dr.grantor_name, CASE dr.objtype
            WHEN 'r' THEN 'TABLES'
            WHEN 'S' THEN 'SEQUENCES'
            WHEN 'f' THEN 'FUNCTIONS'
            WHEN 'T' THEN 'TYPES'
            ELSE dr.objtype
        END),
        dr.privilege,
        format(
            'runtime role %s is missing default %s on %s in schema %s for grantor role %s',
            dr.role_name,
            dr.privilege,
            CASE dr.objtype
                WHEN 'r' THEN 'TABLES'
                WHEN 'S' THEN 'SEQUENCES'
                WHEN 'f' THEN 'FUNCTIONS'
                WHEN 'T' THEN 'TYPES'
                ELSE dr.objtype
            END,
            dr.schema_name,
            dr.grantor_name
        )
      FROM default_rule AS dr
     WHERE dr.is_required
       AND NOT EXISTS (
           SELECT 1
             FROM default_acl_entry AS e
            WHERE e.grantor_oid = dr.grantor_oid
              AND e.defaclnamespace = dr.schema_oid
              AND e.objtype = dr.objtype
              AND e.grantee_oid = dr.role_oid
              AND e.privilege = dr.privilege
       )

    UNION ALL

    SELECT
        'forbidden_default_grant_option',
        dr.role_name,
        format('%s defaults (%s)', dr.grantor_name, CASE dr.objtype
            WHEN 'r' THEN 'TABLES'
            WHEN 'S' THEN 'SEQUENCES'
            WHEN 'f' THEN 'FUNCTIONS'
            WHEN 'T' THEN 'TYPES'
            ELSE dr.objtype
        END),
        dr.privilege,
        format(
            'runtime role %s must not have GRANT OPTION for default %s on %s in schema %s for grantor role %s%s',
            dr.role_name,
            dr.privilege,
            CASE dr.objtype
                WHEN 'r' THEN 'TABLES'
                WHEN 'S' THEN 'SEQUENCES'
                WHEN 'f' THEN 'FUNCTIONS'
                WHEN 'T' THEN 'TYPES'
                ELSE dr.objtype
            END,
            dr.schema_name,
            dr.grantor_name,
            CASE WHEN dr.defaclnamespace = 0 THEN ' (global default privileges)' ELSE '' END
        )
      FROM forbidden_default_grant_option AS dr

    UNION ALL

    SELECT
        'forbidden_default_privilege',
        dr.role_name,
        format('%s defaults (%s)', dr.grantor_name, CASE dr.objtype
            WHEN 'r' THEN 'TABLES'
            WHEN 'S' THEN 'SEQUENCES'
            WHEN 'f' THEN 'FUNCTIONS'
            WHEN 'T' THEN 'TYPES'
            ELSE dr.objtype
        END),
        dr.privilege,
        format(
            'runtime role %s must not have default %s on %s in schema %s for grantor role %s%s',
            dr.role_name,
            dr.privilege,
            CASE dr.objtype
                WHEN 'r' THEN 'TABLES'
                WHEN 'S' THEN 'SEQUENCES'
                WHEN 'f' THEN 'FUNCTIONS'
                WHEN 'T' THEN 'TYPES'
                ELSE dr.objtype
            END,
            dr.schema_name,
            dr.grantor_name,
            CASE WHEN dr.defaclnamespace = 0 THEN ' (global default privileges)' ELSE '' END
        )
      FROM forbidden_default_acl AS dr

    UNION ALL

    SELECT
        'forbidden_default_privilege',
        'PUBLIC',
        format('%s defaults (%s)', pd.grantor_name, CASE pd.objtype
            WHEN 'r' THEN 'TABLES'
            WHEN 'S' THEN 'SEQUENCES'
            WHEN 'f' THEN 'FUNCTIONS'
            WHEN 'T' THEN 'TYPES'
            ELSE pd.objtype
        END),
        pd.privilege,
        format(
            'PUBLIC must not have default %s on %s in schema %s for grantor role %s%s',
            pd.privilege,
            CASE pd.objtype
                WHEN 'r' THEN 'TABLES'
                WHEN 'S' THEN 'SEQUENCES'
                WHEN 'f' THEN 'FUNCTIONS'
                WHEN 'T' THEN 'TYPES'
                ELSE pd.objtype
            END,
            pd.schema_name,
            pd.grantor_name,
            CASE WHEN pd.defaclnamespace = 0 THEN ' (global default privileges)' ELSE '' END
        )
      FROM public_default_acl AS pd
)
SELECT
    code,
    role_name,
    object_name,
    privilege,
    message
  FROM findings
 ORDER BY code, role_name, object_name, privilege, message;
