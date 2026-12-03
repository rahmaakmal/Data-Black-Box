# Bronze consumer database configuration

Required environment variables: DB_HOST, DB_NAME, DB_USER, DB_PASSWORD.
DB_PORT is optional and retains the consumer's existing default of 5433.
Valid ports are 1 through 65535.

KAFKA_SERVER retains its local-development default of localhost:29092.
Configure it explicitly outside that environment.

Set database and Kafka configuration through the process environment or an
approved secret manager before running `python Bronze/bronze_consumer.py`.
Missing database settings fail immediately, before Kafka consumption or
database connection retries. Never commit populated environment files.
