import os

import boto3
import psycopg2
from botocore.client import Config


def get_s3_client():
    endpoint_url = os.getenv("AWS_S3_ENDPOINT")

    client_config = {
        "aws_access_key_id": os.getenv("AWS_ACCESS_KEY_ID"),
        "aws_secret_access_key": os.getenv("AWS_SECRET_ACCESS_KEY"),
        "config": Config(signature_version="s3v4"),
        "region_name": os.getenv("AWS_REGION", "us-east-1"),
    }

    if endpoint_url:
        client_config["endpoint_url"] = endpoint_url

    return boto3.client("s3", **client_config)


def get_db_config():
    return {
        "host": os.getenv("POSTGRES_HOST"),
        "port": os.getenv("POSTGRES_PORT"),
        "database": os.getenv("POSTGRES_DB"),
        "user": os.getenv("POSTGRES_USER"),
        "password": os.getenv("POSTGRES_PASSWORD"),
        "schema": os.getenv("POSTGRES_SCHEMA", "public"),
    }


def get_db_connection():
    config = get_db_config()
    return psycopg2.connect(
        host=config["host"],
        port=config["port"],
        database=config["database"],
        user=config["user"],
        password=config["password"],
    )
