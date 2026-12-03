# Data Quality database configuration

Required environment variables: DB_HOST, DB_NAME, DB_USER, DB_PASSWORD.
DB_PORT is optional and defaults to 5434; valid ports are 1 through 65535.

The Airflow DAG supplies these values explicitly from its project database
configuration. Manual execution must use a protected environment or secret
manager. The connection factory has no default password or database name.

Never commit environment files, credentials, tokens, or generated Airflow
configuration.
