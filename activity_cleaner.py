import os
from pyflink.table import EnvironmentSettings, TableEnvironment

def main():
    # Set up TableEnvironment
    env_settings = EnvironmentSettings.in_streaming_mode()
    table_env = TableEnvironment.create(env_settings)

    # Configure all required JARs: Kafka connector + JDBC connector + PostgreSQL driver
    kafka_jar     = "file:///opt/flink/lib/flink-sql-connector-kafka-3.2.0-1.19.jar"
    jdbc_jar      = "file:///opt/flink/lib/flink-connector-jdbc-3.3.0-1.19.jar"
    postgres_jar  = "file:///opt/flink/lib/postgresql-42.6.0.jar"

    table_env.get_config().get_configuration().set_string(
        "pipeline.jars",
        f"{kafka_jar};{jdbc_jar};{postgres_jar}"
    )

    # Kafka & Postgres config from env (defaults for docker-compose)
    kafka_bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    pg_url  = os.getenv("POSTGRES_URL",      "jdbc:postgresql://postgres:5432/activity_db")
    pg_user = os.getenv("POSTGRES_USER",     "postgres")
    pg_pass = os.getenv("POSTGRES_PASSWORD", "postgrespassword")

    print(f"Configuring Kafka tables with bootstrap servers: {kafka_bootstrap_servers}")
    print(f"Configuring PostgreSQL sink at: {pg_url}")

    # ------------------------------------------------------------------ #
    # SOURCE TABLE — raw Kafka topic
    # ------------------------------------------------------------------ #
    table_env.execute_sql(f"""
        CREATE TABLE kafka_source (
            user_id        STRING,
            activity_type  STRING,
            `timestamp`    STRING,
            ip_address     STRING,
            details        STRING
        ) WITH (
            'connector'                    = 'kafka',
            'topic'                        = 'user_activity_raw',
            'properties.bootstrap.servers' = '{kafka_bootstrap_servers}',
            'properties.group.id'          = 'pyflink-cleaner-group',
            'scan.startup.mode'            = 'latest-offset',
            'format'                       = 'json',
            'json.fail-on-missing-field'   = 'false',
            'json.ignore-parse-errors'     = 'true'
        )
    """)

    # ------------------------------------------------------------------ #
    # SINK TABLE 1 — cleaned Kafka topic
    # ------------------------------------------------------------------ #
    table_env.execute_sql(f"""
        CREATE TABLE kafka_sink (
            user_id              STRING,
            activity_type        STRING,
            activity_timestamp   STRING,
            ip_address           STRING,
            processed_timestamp  TIMESTAMP(3)
        ) WITH (
            'connector'                    = 'kafka',
            'topic'                        = 'user_activity_clean',
            'properties.bootstrap.servers' = '{kafka_bootstrap_servers}',
            'format'                       = 'json'
        )
    """)

    # ------------------------------------------------------------------ #
    # SINK TABLE 2 — PostgreSQL via JDBC connector
    # ------------------------------------------------------------------ #
    table_env.execute_sql(f"""
        CREATE TABLE postgres_sink (
            user_id              STRING,
            activity_type        STRING,
            activity_timestamp   STRING,
            ip_address           STRING,
            processed_timestamp  TIMESTAMP(3)
        ) WITH (
            'connector'  = 'jdbc',
            'url'        = '{pg_url}',
            'table-name' = 'cleaned_activity',
            'username'   = '{pg_user}',
            'password'   = '{pg_pass}',
            'driver'     = 'org.postgresql.Driver'
        )
    """)

    # ------------------------------------------------------------------ #
    # CLEANING QUERY (shared view)
    # ------------------------------------------------------------------ #
    cleaned_view = r"""
        SELECT
            TRIM(user_id)         AS user_id,
            UPPER(TRIM(activity_type)) AS activity_type,
            `timestamp`           AS activity_timestamp,
            CASE
                WHEN SPLIT_INDEX(ip_address, '.', 3) IS NOT NULL
                THEN CONCAT(
                    SPLIT_INDEX(ip_address, '.', 0), '.',
                    SPLIT_INDEX(ip_address, '.', 1), '.',
                    SPLIT_INDEX(ip_address, '.', 2), '.xxx'
                )
                ELSE ip_address
            END AS ip_address,
            CURRENT_TIMESTAMP AS processed_timestamp
        FROM kafka_source
        WHERE user_id IS NOT NULL AND TRIM(user_id) <> ''
          AND activity_type IS NOT NULL AND TRIM(activity_type) <> ''
    """

    print("Submitting PyFlink streaming job: writing to Kafka + PostgreSQL...")

    # ------------------------------------------------------------------ #
    # Use StatementSet to write to BOTH sinks in a single Flink job
    # ------------------------------------------------------------------ #
    stmt_set = table_env.create_statement_set()
    stmt_set.add_insert_sql(f"INSERT INTO kafka_sink {cleaned_view}")
    stmt_set.add_insert_sql(f"INSERT INTO postgres_sink {cleaned_view}")

    table_result = stmt_set.execute()
    print(f"Job submitted successfully. Job ID: {table_result.get_job_client().get_job_id()}")

if __name__ == '__main__':
    main()
