import logging
import os

from common.utils.connections import get_s3_client

logger = logging.getLogger(__name__)


def check_new_file_in_s3(**context):
    s3_client = get_s3_client()
    bucket = os.getenv("AWS_S3_BUCKET")
    execution_date = context["execution_date"].strftime("%Y-%m-%d")
    prefix = f"growth_records/{execution_date}/"

    try:
        response = s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix)
        if "Contents" in response:
            for obj in response["Contents"]:
                if obj["Key"].endswith(".parquet"):
                    context["ti"].xcom_push(key="parquet_file_key", value=obj["Key"])
                    logger.info(f"Found parquet file: {obj['Key']}")
                    return True
        logger.info(f"No parquet files found in {bucket}/{prefix}")
        return False
    except Exception as e:
        logger.error(f"Error checking S3: {e}")
        return False
