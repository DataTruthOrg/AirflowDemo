import logging
import os
import random
from io import StringIO

import pandas as pd
from common.utils.connections import get_s3_client

logger = logging.getLogger(__name__)


def update_vegetable_prices(variation_percent=0.15, **context):
    s3_client = get_s3_client()
    bucket = os.getenv("AWS_S3_BUCKET")
    file_key = "seeds/vegetable_prices.csv"

    logger.info(f"Fetching current prices from s3://{bucket}/{file_key}")

    try:
        obj = s3_client.get_object(Bucket=bucket, Key=file_key)
        csv_content = obj["Body"].read().decode("utf-8")
        df = pd.read_csv(StringIO(csv_content))

        logger.info(f"Loaded {len(df)} price records")

        df["price_per_kg"] = df["price_per_kg"].apply(
            lambda x: round(
                x * (1 + random.uniform(-variation_percent, variation_percent)), 2
            )
        )

        csv_buffer = StringIO()
        df.to_csv(csv_buffer, index=False)
        csv_buffer.seek(0)

        s3_client.put_object(
            Bucket=bucket,
            Key=file_key,
            Body=csv_buffer.getvalue(),
            ContentType="text/csv",
        )

        logger.info(f"Successfully updated prices in s3://{bucket}/{file_key}")
        logger.info(
            f"Price range: ${df['price_per_kg'].min():.2f} - ${df['price_per_kg'].max():.2f}"
        )

        return len(df)

    except Exception as e:
        logger.error(f"Error updating vegetable prices: {e}")
        raise


def update_harvest_costs(variation_percent=0.10, **context):
    s3_client = get_s3_client()
    bucket = os.getenv("AWS_S3_BUCKET")
    file_key = "seeds/harvest_costs.csv"

    logger.info(f"Fetching current costs from s3://{bucket}/{file_key}")

    try:
        obj = s3_client.get_object(Bucket=bucket, Key=file_key)
        csv_content = obj["Body"].read().decode("utf-8")
        df = pd.read_csv(StringIO(csv_content))

        logger.info(f"Loaded {len(df)} cost records")

        df["cost_per_kg"] = df["cost_per_kg"].apply(
            lambda x: round(
                x * (1 + random.uniform(-variation_percent, variation_percent)), 2
            )
        )

        csv_buffer = StringIO()
        df.to_csv(csv_buffer, index=False)
        csv_buffer.seek(0)

        s3_client.put_object(
            Bucket=bucket,
            Key=file_key,
            Body=csv_buffer.getvalue(),
            ContentType="text/csv",
        )

        logger.info(f"Successfully updated costs in s3://{bucket}/{file_key}")
        logger.info(
            f"Cost range: ${df['cost_per_kg'].min():.2f} - ${df['cost_per_kg'].max():.2f}"
        )

        return len(df)

    except Exception as e:
        logger.error(f"Error updating harvest costs: {e}")
        raise
