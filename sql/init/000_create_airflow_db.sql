-- Create the airflow metadata database in the same Postgres cluster
-- (saves running a second Postgres container just for Airflow).
--
-- docker-entrypoint-initdb.d runs *.sql files through psql, in alphabetical
-- order, only when the data volume is empty. CREATE DATABASE cannot run inside
-- a transaction or a DO block, and Postgres has no CREATE DATABASE IF NOT EXISTS,
-- so we build the statement with SELECT and let psql execute it with \gexec.
-- If 'airflow' already exists the SELECT returns no row and nothing runs.
SELECT 'CREATE DATABASE airflow OWNER campus'
 WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')\gexec
