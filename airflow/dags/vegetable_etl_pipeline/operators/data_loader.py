import logging
import os
from io import BytesIO

import pandas as pd
import psycopg2
from common.utils.connections import get_db_connection, get_s3_client

logger = logging.getLogger(__name__)


def get_dwh_connection():
    return psycopg2.connect(
        host=os.getenv("DWH_POSTGRES_HOST"),
        port=os.getenv("DWH_POSTGRES_PORT"),
        database=os.getenv("DWH_POSTGRES_DB"),
        user=os.getenv("DWH_POSTGRES_USER"),
        password=os.getenv("DWH_POSTGRES_PASSWORD"),
    )


def load_parquet_to_postgres(**context):
    ti = context["ti"]
    file_key = ti.xcom_pull(key="parquet_file_key", task_ids="check_new_file_sensor")

    if not file_key:
        raise ValueError("No parquet file key found in XCom")

    logger.info(f"Loading parquet file: {file_key}")

    s3_client = get_s3_client()
    bucket = os.getenv("AWS_S3_BUCKET")

    obj = s3_client.get_object(Bucket=bucket, Key=file_key)
    parquet_content = obj["Body"].read()

    df = pd.read_parquet(BytesIO(parquet_content))
    logger.info(f"Loaded {len(df)} records from parquet file")

    oltp_conn = get_db_connection()
    oltp_cursor = oltp_conn.cursor()

    insert_oltp_query = """
        INSERT INTO growth_records (crop_id, record_date, height_cm, leaf_count, phenological_stage, photo_url)
        VALUES (%s, %s, %s, %s, %s, %s)
    """

    records_inserted = 0
    for _, row in df.iterrows():
        oltp_cursor.execute(
            insert_oltp_query,
            (
                row["crop_id"],
                row["record_date"],
                row["height_cm"],
                row["leaf_count"],
                row["phenological_stage"],
                row.get("photo_url", None),
            ),
        )
        records_inserted += 1

    oltp_conn.commit()
    oltp_cursor.close()
    oltp_conn.close()

    logger.info(
        f"Successfully inserted {records_inserted} records into OLTP growth_records table"
    )

    logger.info("Extracting reference data from OLTP and loading to DWH...")
    dwh_conn = get_dwh_connection()
    dwh_cursor = dwh_conn.cursor()

    oltp_conn = get_db_connection()
    oltp_cursor = oltp_conn.cursor()

    tables_to_replicate = [
        "fields",
        "sections",
        "vegetable_types",
        "crops",
        "growth_records",
        "harvests",
    ]

    for table in tables_to_replicate:
        oltp_cursor.execute(f"SELECT * FROM {table}")
        columns = [desc[0] for desc in oltp_cursor.description]
        rows = oltp_cursor.fetchall()

        col_defs = []
        for col in columns:
            oltp_cursor.execute(
                """
                SELECT data_type, character_maximum_length, is_nullable
                FROM information_schema.columns
                WHERE table_name = %s AND column_name = %s
                """,
                (table, col),
            )
            col_info = oltp_cursor.fetchone()
            if col_info:
                data_type = col_info[0]
                max_length = col_info[1]
                nullable = "NULL" if col_info[2] == "YES" else "NOT NULL"

                if data_type in ("character varying", "varchar") and max_length:
                    col_def = f"{col} VARCHAR({max_length}) {nullable}"
                elif data_type in ("integer", "bigint", "smallint"):
                    col_def = f"{col} {data_type.upper()} {nullable}"
                elif data_type == "numeric":
                    col_def = f"{col} NUMERIC {nullable}"
                elif data_type in ("timestamp without time zone", "timestamp"):
                    col_def = f"{col} TIMESTAMP {nullable}"
                elif data_type == "date":
                    col_def = f"{col} DATE {nullable}"
                else:
                    col_def = f"{col} TEXT {nullable}"
                col_defs.append(col_def)
            else:
                col_defs.append(f"{col} TEXT")

        create_table_sql = f"CREATE TABLE IF NOT EXISTS {table} ({', '.join(col_defs)})"
        try:
            dwh_cursor.execute(create_table_sql)
        except Exception as e:
            logger.warning(f"Table {table} might already exist, continuing: {e}")

        dwh_cursor.execute(f"TRUNCATE TABLE {table} CASCADE")

        if rows:
            placeholders = ",".join(["%s"] * len(columns))
            insert_dwh_query = (
                f"INSERT INTO {table} ({','.join(columns)}) VALUES ({placeholders})"
            )
            dwh_cursor.executemany(insert_dwh_query, rows)

        logger.info(f"Replicated {len(rows)} rows from {table} to DWH")

    dwh_conn.commit()
    dwh_cursor.close()
    dwh_conn.close()
    oltp_cursor.close()
    oltp_conn.close()

    logger.info("Successfully replicated data to DWH")
    return records_inserted
