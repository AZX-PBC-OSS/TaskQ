-- TaskQ database role baseline (apply).
--
-- Parameters are read from session settings written by `taskq roles apply`
-- and `render_role_baseline_sql` (or set manually with
-- pg_catalog.set_config):
--
--   taskq_roles.schema             schema identifier
--   taskq_roles.owner_role         shared owner role name
--   taskq_roles.migration_roles    JSON array of migration role names
--   taskq_roles.runtime_roles      JSON array of runtime role names
--   taskq_roles.exclude_workflows  boolean
--   taskq_roles.exclude_leader     boolean
--
-- The block is idempotent and safe to re-run. Identifier values are quoted
-- inside SQL with pg_catalog.format('%I', ...); no caller value is ever
-- interpolated as raw SQL text.

DO $taskq_roles$
DECLARE
    v_schema text := NULLIF(pg_catalog.current_setting('taskq_roles.schema', true), '');
    v_owner text := NULLIF(pg_catalog.current_setting('taskq_roles.owner_role', true), '');
    v_migration_roles text[];
    v_runtime_roles text[];
    v_exclude_workflows boolean;
    v_exclude_leader boolean;
    v_owner_oid oid;
    v_schema_oid oid;
    v_schema_owner oid;
    v_prior_lock_timeout text := pg_catalog.current_setting('lock_timeout');
    v_migration text;
    v_runtime text;
    v_grantor text;
    v_rec record;
BEGIN
    -- Ownership changes take ACCESS EXCLUSIVE. Match the migration runner's
    -- bounded DDL wait unless the caller already chose a finite bound. The
    -- prior value is restored before returning: SET LOCAL survives a nested
    -- RELEASE SAVEPOINT, so without the restore an API caller's open
    -- transaction would keep this block's 30s bound after it returns.
    IF v_prior_lock_timeout = '0' THEN
        SET LOCAL lock_timeout = '30s';
    END IF;

    IF v_schema IS NULL THEN
        RAISE EXCEPTION
            'taskq_roles.schema must be set before applying the TaskQ role baseline';
    END IF;
    -- PostgreSQL truncates identifiers longer than NAMEDATALEN - 1, so an
    -- over-long schema would silently address a truncated catalog entry;
    -- direct SQL callers fail closed instead (the Python config layer
    -- already refuses one before any statement reaches the server).
    IF pg_catalog.octet_length(v_schema) > 63 THEN
        RAISE EXCEPTION
            'schema identifier % is longer than the 63-byte PostgreSQL identifier limit',
            v_schema;
    END IF;
    IF v_owner IS NULL THEN
        RAISE EXCEPTION
            'taskq_roles.owner_role must be set before applying the TaskQ role baseline';
    END IF;

    SELECT COALESCE(array_agg(role_name), ARRAY[]::text[])
      INTO v_migration_roles
      FROM jsonb_array_elements_text(
               COALESCE(
                   NULLIF(pg_catalog.current_setting('taskq_roles.migration_roles', true), ''),
                   '[]'
               )::jsonb
           ) AS roles(role_name);

    SELECT COALESCE(array_agg(role_name), ARRAY[]::text[])
      INTO v_runtime_roles
      FROM jsonb_array_elements_text(
               COALESCE(
                   NULLIF(pg_catalog.current_setting('taskq_roles.runtime_roles', true), ''),
                   '[]'
               )::jsonb
           ) AS roles(role_name);

    v_exclude_workflows := COALESCE(
        NULLIF(pg_catalog.current_setting('taskq_roles.exclude_workflows', true), ''),
        'false'
    )::boolean;
    v_exclude_leader := COALESCE(
        NULLIF(pg_catalog.current_setting('taskq_roles.exclude_leader', true), ''),
        'false'
    )::boolean;

    IF v_owner = ANY(v_migration_roles) THEN
        RAISE EXCEPTION
            'owner role % must not also be a migration role', format('%I', v_owner);
    END IF;
    IF v_owner = ANY(v_runtime_roles) THEN
        RAISE EXCEPTION
            'owner role % must not also be a runtime role', format('%I', v_owner);
    END IF;
    FOREACH v_migration IN ARRAY v_migration_roles LOOP
        IF v_migration = ANY(v_runtime_roles) THEN
            RAISE EXCEPTION
                'role % must not be both a migration role and a runtime role',
                format('%I', v_migration);
        END IF;
    END LOOP;

    SELECT r.oid
      INTO v_owner_oid
      FROM pg_catalog.pg_roles AS r
     WHERE r.rolname = v_owner;
    IF v_owner_oid IS NULL THEN
        RAISE EXCEPTION 'owner role % does not exist', format('%I', v_owner)
            USING ERRCODE = '42704';
    END IF;

    FOREACH v_migration IN ARRAY v_migration_roles LOOP
        IF NOT EXISTS (
            SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = v_migration
        ) THEN
            RAISE EXCEPTION 'migration role % does not exist', format('%I', v_migration)
                USING ERRCODE = '42704';
        END IF;
    END LOOP;

    FOREACH v_runtime IN ARRAY v_runtime_roles LOOP
        IF NOT EXISTS (
            SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = v_runtime
        ) THEN
            RAISE EXCEPTION 'runtime role % does not exist', format('%I', v_runtime)
                USING ERRCODE = '42704';
        END IF;
    END LOOP;

    -- ── Schema ownership ────────────────────────────────────────────────

    SELECT n.oid, n.nspowner
      INTO v_schema_oid, v_schema_owner
      FROM pg_catalog.pg_namespace AS n
     WHERE n.nspname = v_schema;

    IF v_schema_oid IS NULL THEN
        EXECUTE format(
            'CREATE SCHEMA IF NOT EXISTS %I AUTHORIZATION %I',
            v_schema,
            v_owner
        );
        SELECT n.oid, n.nspowner
          INTO v_schema_oid, v_schema_owner
          FROM pg_catalog.pg_namespace AS n
         WHERE n.nspname = v_schema;
    END IF;

    SELECT
        p.proname,
        pg_catalog.pg_get_function_identity_arguments(p.oid) AS identity_args
      INTO v_rec
      FROM pg_catalog.pg_proc AS p
     WHERE p.pronamespace = v_schema_oid
       AND p.prosecdef
       AND NOT EXISTS (
           SELECT 1
             FROM pg_catalog.pg_depend AS d
            WHERE d.classid = 'pg_catalog.pg_proc'::regclass
              AND d.objid = p.oid
              AND d.deptype = 'e'
       )
     ORDER BY p.proname, identity_args
     LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION
            'SECURITY DEFINER routine %.%(%) must be removed or converted to SECURITY INVOKER before applying the TaskQ role baseline',
            format('%I', v_schema),
            format('%I', v_rec.proname),
            v_rec.identity_args;
    END IF;

    IF v_schema_owner <> v_owner_oid THEN
        EXECUTE format('ALTER SCHEMA %I OWNER TO %I', v_schema, v_owner);
    END IF;

    -- ── Shared-ownership membership ─────────────────────────────────────

    FOREACH v_migration IN ARRAY v_migration_roles LOOP
        EXECUTE format(
            'GRANT %I TO %I WITH INHERIT TRUE, SET TRUE',
            v_owner,
            v_migration
        );
    END LOOP;

    FOREACH v_runtime IN ARRAY v_runtime_roles LOOP
        -- PostgreSQL 16+ stores one membership row per grantor, and an
        -- unqualified REVOKE defaults to GRANTED BY CURRENT_USER: a direct
        -- membership granted by another role survives it as a WARNING and a
        -- silent no-op. Revoke each recorded grantor's row explicitly. The
        -- server raises InsufficientPrivilege naming the grantor when this
        -- session may not revoke it, so apply never reports success while a
        -- forbidden membership remains.
        FOR v_rec IN
            SELECT
                granted.rolname AS granted_role,
                grantor.rolname AS grantor_name,
                am.grantor AS grantor_oid
              FROM pg_catalog.pg_auth_members AS am
              JOIN pg_catalog.pg_roles AS granted ON granted.oid = am.roleid
              JOIN pg_catalog.pg_roles AS member ON member.oid = am.member
              LEFT JOIN pg_catalog.pg_roles AS grantor ON grantor.oid = am.grantor
             WHERE member.rolname = v_runtime
               AND (
                   granted.rolname = v_owner
                   OR granted.rolname = ANY(v_migration_roles)
               )
             ORDER BY granted.rolname <> v_owner, granted.rolname, grantor.rolname
        LOOP
            -- A dropped grantor leaves no resolvable name; fail loudly rather
            -- than silently skipping its catalog row.
            IF v_rec.grantor_name IS NULL THEN
                RAISE EXCEPTION
                    'cannot revoke role % granted to % by unresolvable grantor OID %',
                    format('%I', v_rec.granted_role),
                    format('%I', v_runtime),
                    v_rec.grantor_oid;
            END IF;
            EXECUTE format(
                'REVOKE %I FROM %I GRANTED BY %I',
                v_rec.granted_role,
                v_runtime,
                v_rec.grantor_name
            );
        END LOOP;
    END LOOP;

    -- ── Existing object ownership normalization ────────────────────────
    -- Only objects owned by another role are altered, so re-runs take no
    -- ACCESS EXCLUSIVE locks on already-normalized tables.

    FOR v_rec IN
        SELECT c.relkind, c.relname
          FROM pg_catalog.pg_class AS c
         WHERE c.relnamespace = v_schema_oid
           AND c.relkind IN ('r', 'p', 'f', 'v', 'm')
           AND c.relowner <> v_owner_oid
           AND NOT EXISTS (
               SELECT 1
                 FROM pg_catalog.pg_depend AS d
                WHERE d.classid = 'pg_catalog.pg_class'::regclass
                  AND d.objid = c.oid
                  AND d.deptype = 'e'
           )
         ORDER BY c.relname
    LOOP
        IF v_rec.relkind IN ('r', 'p') THEN
            EXECUTE format(
                'ALTER TABLE %I.%I OWNER TO %I',
                v_schema,
                v_rec.relname,
                v_owner
            );
        ELSIF v_rec.relkind = 'f' THEN
            EXECUTE format(
                'ALTER FOREIGN TABLE %I.%I OWNER TO %I',
                v_schema,
                v_rec.relname,
                v_owner
            );
        ELSIF v_rec.relkind = 'v' THEN
            EXECUTE format(
                'ALTER VIEW %I.%I OWNER TO %I',
                v_schema,
                v_rec.relname,
                v_owner
            );
        ELSIF v_rec.relkind = 'm' THEN
            EXECUTE format(
                'ALTER MATERIALIZED VIEW %I.%I OWNER TO %I',
                v_schema,
                v_rec.relname,
                v_owner
            );
        END IF;
    END LOOP;

    -- Table ownership changes also move owned sequences and indexes, so
    -- query the sequence owners again after the relation loop.
    FOR v_rec IN
        SELECT c.relname
          FROM pg_catalog.pg_class AS c
         WHERE c.relnamespace = v_schema_oid
           AND c.relkind = 'S'
           AND c.relowner <> v_owner_oid
           AND NOT EXISTS (
               SELECT 1
                 FROM pg_catalog.pg_depend AS d
                WHERE d.classid = 'pg_catalog.pg_class'::regclass
                  AND d.objid = c.oid
                  AND d.deptype = 'e'
           )
         ORDER BY c.relname
    LOOP
        EXECUTE format(
            'ALTER SEQUENCE %I.%I OWNER TO %I',
            v_schema,
            v_rec.relname,
            v_owner
        );
    END LOOP;

    FOR v_rec IN
        SELECT
            p.proname,
            p.prokind,
            pg_catalog.pg_get_function_identity_arguments(p.oid) AS identity_args
          FROM pg_catalog.pg_proc AS p
         WHERE p.pronamespace = v_schema_oid
           AND p.proowner <> v_owner_oid
           AND NOT EXISTS (
               SELECT 1
                 FROM pg_catalog.pg_depend AS d
                WHERE d.classid = 'pg_catalog.pg_proc'::regclass
                  AND d.objid = p.oid
                  AND d.deptype = 'e'
           )
         ORDER BY p.proname, identity_args
    LOOP
        IF v_rec.prokind = 'p' THEN
            EXECUTE format(
                'ALTER PROCEDURE %I.%I(%s) OWNER TO %I',
                v_schema,
                v_rec.proname,
                v_rec.identity_args,
                v_owner
            );
        ELSIF v_rec.prokind = 'a' THEN
            EXECUTE format(
                'ALTER AGGREGATE %I.%I(%s) OWNER TO %I',
                v_schema,
                v_rec.proname,
                v_rec.identity_args,
                v_owner
            );
        ELSE
            EXECUTE format(
                'ALTER FUNCTION %I.%I(%s) OWNER TO %I',
                v_schema,
                v_rec.proname,
                v_rec.identity_args,
                v_owner
            );
        END IF;
    END LOOP;

    FOR v_rec IN
        SELECT t.typtype, t.typname
          FROM pg_catalog.pg_type AS t
         WHERE t.typnamespace = v_schema_oid
           AND t.typowner <> v_owner_oid
           AND (
               t.typtype IN ('e', 'r', 'd')
               OR (
                   t.typtype = 'c'
                   AND EXISTS (
                       SELECT 1
                         FROM pg_catalog.pg_class AS c
                        WHERE c.oid = t.typrelid
                          AND c.relkind = 'c'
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
         ORDER BY t.typname
    LOOP
        IF v_rec.typtype = 'd' THEN
            EXECUTE format(
                'ALTER DOMAIN %I.%I OWNER TO %I',
                v_schema,
                v_rec.typname,
                v_owner
            );
        ELSE
            EXECUTE format(
                'ALTER TYPE %I.%I OWNER TO %I',
                v_schema,
                v_rec.typname,
                v_owner
            );
        END IF;
    END LOOP;

    -- ALTER TABLE ... OWNER TO does not cascade to extended statistics, so
    -- migration-created CREATE STATISTICS objects drift unless they are
    -- normalized like every other object class.
    FOR v_rec IN
        SELECT s.stxname
          FROM pg_catalog.pg_statistic_ext AS s
         WHERE s.stxnamespace = v_schema_oid
           AND s.stxowner <> v_owner_oid
           AND NOT EXISTS (
               SELECT 1
                 FROM pg_catalog.pg_depend AS d
                WHERE d.classid = 'pg_catalog.pg_statistic_ext'::regclass
                  AND d.objid = s.oid
                  AND d.deptype = 'e'
           )
         ORDER BY s.stxname
    LOOP
        EXECUTE format(
            'ALTER STATISTICS %I.%I OWNER TO %I',
            v_schema,
            v_rec.stxname,
            v_owner
        );
    END LOOP;

    -- ── PUBLIC privileges ──────────────────────────────────────────────
    -- PostgreSQL grants PUBLIC EXECUTE on functions and USAGE on types by
    -- default, and a stray GRANT can reach further. No unnamed role may
    -- reach TaskQ objects, so every PUBLIC grant inside the schema is
    -- revoked once; runtime roles receive their explicit grants below.
    -- Extension-owned objects keep the extension's own PUBLIC access.

    EXECUTE format('REVOKE ALL ON SCHEMA %I FROM PUBLIC', v_schema);

    FOR v_rec IN
        SELECT c.relkind, c.relname
          FROM pg_catalog.pg_class AS c
         WHERE c.relnamespace = v_schema_oid
           AND c.relkind IN ('r', 'p', 'f', 'v', 'm')
           AND NOT EXISTS (
               SELECT 1
                 FROM pg_catalog.pg_depend AS d
                WHERE d.classid = 'pg_catalog.pg_class'::regclass
                  AND d.objid = c.oid
                  AND d.deptype = 'e'
           )
         ORDER BY c.relname
    LOOP
        EXECUTE format(
            'REVOKE ALL ON TABLE %I.%I FROM PUBLIC',
            v_schema,
            v_rec.relname
        );
    END LOOP;

    FOR v_rec IN
        SELECT c.relname
          FROM pg_catalog.pg_class AS c
         WHERE c.relnamespace = v_schema_oid
           AND c.relkind = 'S'
           AND NOT EXISTS (
               SELECT 1
                 FROM pg_catalog.pg_depend AS d
                WHERE d.classid = 'pg_catalog.pg_class'::regclass
                  AND d.objid = c.oid
                  AND d.deptype = 'e'
           )
         ORDER BY c.relname
    LOOP
        EXECUTE format(
            'REVOKE ALL ON SEQUENCE %I.%I FROM PUBLIC',
            v_schema,
            v_rec.relname
        );
    END LOOP;

    FOR v_rec IN
        SELECT
            p.proname,
            p.prokind,
            pg_catalog.pg_get_function_identity_arguments(p.oid) AS identity_args
          FROM pg_catalog.pg_proc AS p
         WHERE p.pronamespace = v_schema_oid
           AND NOT EXISTS (
               SELECT 1
                 FROM pg_catalog.pg_depend AS d
                WHERE d.classid = 'pg_catalog.pg_proc'::regclass
                  AND d.objid = p.oid
                  AND d.deptype = 'e'
           )
         ORDER BY p.proname, identity_args
    LOOP
        IF v_rec.prokind = 'p' THEN
            EXECUTE format(
                'REVOKE ALL ON PROCEDURE %I.%I(%s) FROM PUBLIC',
                v_schema,
                v_rec.proname,
                v_rec.identity_args
            );
        ELSE
            EXECUTE format(
                'REVOKE ALL ON FUNCTION %I.%I(%s) FROM PUBLIC',
                v_schema,
                v_rec.proname,
                v_rec.identity_args
            );
        END IF;
    END LOOP;

    -- Relation row types carry PUBLIC USAGE too. Array types cannot be
    -- granted directly; PostgreSQL derives their privileges from the
    -- element type, so covering every row/composite type covers its array.
    FOR v_rec IN
        SELECT t.typname
          FROM pg_catalog.pg_type AS t
         WHERE t.typnamespace = v_schema_oid
           AND (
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
         ORDER BY t.typname
    LOOP
        EXECUTE format(
            'REVOKE ALL ON TYPE %I.%I FROM PUBLIC',
            v_schema,
            v_rec.typname
        );
    END LOOP;

    -- ── Existing object privileges for runtime roles ──────────────────

    FOREACH v_runtime IN ARRAY v_runtime_roles LOOP
        EXECUTE format('REVOKE ALL ON SCHEMA %I FROM %I', v_schema, v_runtime);
        EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I', v_schema, v_runtime);

        FOR v_rec IN
            SELECT c.relkind, c.relname
              FROM pg_catalog.pg_class AS c
             WHERE c.relnamespace = v_schema_oid
               AND c.relkind IN ('r', 'p', 'f', 'v', 'm')
               AND NOT EXISTS (
                   SELECT 1
                     FROM pg_catalog.pg_depend AS d
                    WHERE d.classid = 'pg_catalog.pg_class'::regclass
                      AND d.objid = c.oid
                      AND d.deptype = 'e'
               )
             ORDER BY c.relname
        LOOP
            IF (
                v_exclude_workflows AND left(v_rec.relname, 3) = 'wf_'
            ) OR (
                v_exclude_leader
                AND v_rec.relkind IN ('r', 'p', 'f')
                AND v_rec.relname = 'maintenance_leader'
            ) THEN
                EXECUTE format(
                    'REVOKE ALL ON TABLE %I.%I FROM %I',
                    v_schema,
                    v_rec.relname,
                    v_runtime
                );
            ELSIF (
                v_rec.relkind IN ('v', 'm')
                OR v_rec.relname = 'schema_migrations'
            ) THEN
                EXECUTE format(
                    'REVOKE ALL ON TABLE %I.%I FROM %I',
                    v_schema,
                    v_rec.relname,
                    v_runtime
                );
                EXECUTE format(
                    'GRANT SELECT ON TABLE %I.%I TO %I',
                    v_schema,
                    v_rec.relname,
                    v_runtime
                );
            ELSE
                EXECUTE format(
                    'REVOKE ALL ON TABLE %I.%I FROM %I',
                    v_schema,
                    v_rec.relname,
                    v_runtime
                );
                EXECUTE format(
                    'GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE %I.%I TO %I',
                    v_schema,
                    v_rec.relname,
                    v_runtime
                );
            END IF;
        END LOOP;

        FOR v_rec IN
            SELECT c.relname
              FROM pg_catalog.pg_class AS c
             WHERE c.relnamespace = v_schema_oid
               AND c.relkind = 'S'
               AND NOT EXISTS (
                   SELECT 1
                     FROM pg_catalog.pg_depend AS d
                    WHERE d.classid = 'pg_catalog.pg_class'::regclass
                      AND d.objid = c.oid
                      AND d.deptype = 'e'
               )
             ORDER BY c.relname
        LOOP
            IF v_exclude_workflows AND left(v_rec.relname, 3) = 'wf_' THEN
                EXECUTE format(
                    'REVOKE ALL ON SEQUENCE %I.%I FROM %I',
                    v_schema,
                    v_rec.relname,
                    v_runtime
                );
            ELSE
                EXECUTE format(
                    'REVOKE ALL ON SEQUENCE %I.%I FROM %I',
                    v_schema,
                    v_rec.relname,
                    v_runtime
                );
                EXECUTE format(
                    'GRANT USAGE, SELECT ON SEQUENCE %I.%I TO %I',
                    v_schema,
                    v_rec.relname,
                    v_runtime
                );
            END IF;
        END LOOP;

        FOR v_rec IN
            SELECT
                p.proname,
                p.prokind,
                pg_catalog.pg_get_function_identity_arguments(p.oid) AS identity_args
              FROM pg_catalog.pg_proc AS p
             WHERE p.pronamespace = v_schema_oid
               AND NOT EXISTS (
                   SELECT 1
                     FROM pg_catalog.pg_depend AS d
                    WHERE d.classid = 'pg_catalog.pg_proc'::regclass
                      AND d.objid = p.oid
                      AND d.deptype = 'e'
               )
             ORDER BY p.proname, identity_args
        LOOP
            IF v_rec.prokind = 'p' THEN
                EXECUTE format(
                    'REVOKE ALL ON PROCEDURE %I.%I(%s) FROM %I',
                    v_schema,
                    v_rec.proname,
                    v_rec.identity_args,
                    v_runtime
                );
                EXECUTE format(
                    'GRANT EXECUTE ON PROCEDURE %I.%I(%s) TO %I',
                    v_schema,
                    v_rec.proname,
                    v_rec.identity_args,
                    v_runtime
                );
            ELSE
                EXECUTE format(
                    'REVOKE ALL ON FUNCTION %I.%I(%s) FROM %I',
                    v_schema,
                    v_rec.proname,
                    v_rec.identity_args,
                    v_runtime
                );
                EXECUTE format(
                    'GRANT EXECUTE ON FUNCTION %I.%I(%s) TO %I',
                    v_schema,
                    v_rec.proname,
                    v_rec.identity_args,
                    v_runtime
                );
            END IF;
        END LOOP;

        FOR v_rec IN
            SELECT t.typname
              FROM pg_catalog.pg_type AS t
             WHERE t.typnamespace = v_schema_oid
               AND (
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
             ORDER BY t.typname
        LOOP
            EXECUTE format(
                'REVOKE ALL ON TYPE %I.%I FROM %I',
                v_schema,
                v_rec.typname,
                v_runtime
            );
            EXECUTE format(
                'GRANT USAGE ON TYPE %I.%I TO %I',
                v_schema,
                v_rec.typname,
                v_runtime
            );
        END LOOP;
    END LOOP;

    -- ── Default privileges for future objects ─────────────────────────
    -- PostgreSQL default privileges are class-wide, so excluded runtime
    -- roles suppress the whole TABLES class (and SEQUENCES for
    -- exclude_workflows). Narrowed deployments re-run apply after each
    -- migration before verify and rollout.

    FOR v_grantor IN
        SELECT DISTINCT g.role_name
          FROM unnest(ARRAY[v_owner] || v_migration_roles) AS g(role_name)
    LOOP
        -- Schema-scoped PUBLIC defaults are revoked once per grantor. This
        -- clears only explicitly stored schema-scoped PUBLIC entries:
        -- PostgreSQL merges the built-in global defaults, so functions and
        -- types created after this apply still inherit PUBLIC EXECUTE and
        -- USAGE until the next apply revokes them on the existing objects,
        -- where verification fails closed.
        EXECUTE format(
            'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I '
            'REVOKE ALL ON TABLES FROM PUBLIC',
            v_grantor,
            v_schema
        );
        EXECUTE format(
            'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I '
            'REVOKE ALL ON SEQUENCES FROM PUBLIC',
            v_grantor,
            v_schema
        );
        EXECUTE format(
            'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I '
            'REVOKE ALL ON FUNCTIONS FROM PUBLIC',
            v_grantor,
            v_schema
        );
        EXECUTE format(
            'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I '
            'REVOKE ALL ON TYPES FROM PUBLIC',
            v_grantor,
            v_schema
        );

        FOREACH v_runtime IN ARRAY v_runtime_roles LOOP
            EXECUTE format(
                'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I '
                'REVOKE ALL ON TABLES FROM %I',
                v_grantor,
                v_schema,
                v_runtime
            );
            IF NOT (v_exclude_workflows OR v_exclude_leader) THEN
                EXECUTE format(
                    'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I '
                    'GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO %I',
                    v_grantor,
                    v_schema,
                    v_runtime
                );
            END IF;

            EXECUTE format(
                'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I '
                'REVOKE ALL ON SEQUENCES FROM %I',
                v_grantor,
                v_schema,
                v_runtime
            );
            IF NOT v_exclude_workflows THEN
                EXECUTE format(
                    'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I '
                    'GRANT USAGE, SELECT ON SEQUENCES TO %I',
                    v_grantor,
                    v_schema,
                    v_runtime
                );
            END IF;

            EXECUTE format(
                'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I '
                'REVOKE ALL ON FUNCTIONS FROM %I',
                v_grantor,
                v_schema,
                v_runtime
            );
            EXECUTE format(
                'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I '
                'GRANT EXECUTE ON FUNCTIONS TO %I',
                v_grantor,
                v_schema,
                v_runtime
            );

            EXECUTE format(
                'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I '
                'REVOKE ALL ON TYPES FROM %I',
                v_grantor,
                v_schema,
                v_runtime
            );
            EXECUTE format(
                'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I '
                'GRANT USAGE ON TYPES TO %I',
                v_grantor,
                v_schema,
                v_runtime
            );
        END LOOP;
    END LOOP;

    -- Restore the caller's lock_timeout: SET LOCAL survives a nested
    -- RELEASE SAVEPOINT, so without this an enclosing transaction would
    -- inherit the 30s bound. Exception paths need nothing here — statement
    -- rollback unwinds SET LOCAL on its own.
    PERFORM pg_catalog.set_config('lock_timeout', v_prior_lock_timeout, true);
END
$taskq_roles$;
