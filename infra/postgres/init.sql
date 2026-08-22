-- Service boundaries are real here: every service gets its own database and its
-- own role, and no service has credentials for anyone else's data. Cross-service
-- state is only ever exchanged as messages.
SELECT 'CREATE DATABASE order_db' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'order_db')\gexec
SELECT 'CREATE DATABASE inventory_db' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'inventory_db')\gexec
SELECT 'CREATE DATABASE payment_db' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'payment_db')\gexec
SELECT 'CREATE DATABASE shipping_db' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'shipping_db')\gexec
SELECT 'CREATE DATABASE notification_db' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'notification_db')\gexec

-- Idempotent so the script can be re-applied to an existing cluster (the
-- container entrypoint only runs it on a fresh volume, but CI and local setups
-- re-run it).
DO $$
DECLARE svc TEXT;
BEGIN
  FOREACH svc IN ARRAY ARRAY['order', 'inventory', 'payment', 'shipping', 'notification'] LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = svc || '_svc') THEN
      EXECUTE format('CREATE USER %I WITH PASSWORD %L', svc || '_svc', svc || '_svc');
    END IF;
  END LOOP;
END
$$;

GRANT ALL PRIVILEGES ON DATABASE order_db        TO order_svc;
GRANT ALL PRIVILEGES ON DATABASE inventory_db    TO inventory_svc;
GRANT ALL PRIVILEGES ON DATABASE payment_db      TO payment_svc;
GRANT ALL PRIVILEGES ON DATABASE shipping_db     TO shipping_svc;
GRANT ALL PRIVILEGES ON DATABASE notification_db TO notification_svc;

\connect order_db
ALTER SCHEMA public OWNER TO order_svc;
\connect inventory_db
ALTER SCHEMA public OWNER TO inventory_svc;
\connect payment_db
ALTER SCHEMA public OWNER TO payment_svc;
\connect shipping_db
ALTER SCHEMA public OWNER TO shipping_svc;
\connect notification_db
ALTER SCHEMA public OWNER TO notification_svc;
