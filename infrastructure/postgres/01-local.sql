-- The image runs this once on a fresh local volume. Keep migrations out of initdb.
\getenv local_password POSTGRES_PASSWORD
CREATE ROLE fraud_app LOGIN PASSWORD :'local_password';
ALTER DATABASE fraud_detection OWNER TO fraud_app;
-- Reserve local administration for the container's Unix socket.
ALTER ROLE postgres PASSWORD NULL;

CREATE DATABASE fraud_test OWNER fraud_app;
