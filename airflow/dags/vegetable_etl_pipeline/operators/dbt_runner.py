import logging
import os
import subprocess

from common.utils.connections import get_db_config

logger = logging.getLogger(__name__)


def get_dbt_env():
    db_config = get_db_config()
    return {
        "POSTGRES_HOST": db_config["host"],
        "POSTGRES_PORT": str(db_config["port"]),
        "POSTGRES_USER": db_config["user"],
        "POSTGRES_PASSWORD": db_config["password"],
        "POSTGRES_DB": db_config["database"],
        "POSTGRES_SCHEMA": db_config["schema"],
        "PATH": os.environ.get("PATH", ""),
    }


def run_dbt_command(command, **context):
    dbt_dir = "/opt/dbt/vegetable_analytics"
    env = get_dbt_env()

    full_command = f"cd {dbt_dir} && dbt {command} --profiles-dir ."

    logger.info(f"Running DBT command: {command}")
    logger.info(f"Working directory: {dbt_dir}")

    result = subprocess.run(
        full_command, shell=True, capture_output=True, text=True, env=env
    )

    logger.info("STDOUT:")
    logger.info(result.stdout)

    if result.stderr:
        logger.warning("STDERR:")
        logger.warning(result.stderr)

    if result.returncode != 0:
        raise Exception(f"DBT command failed with return code {result.returncode}")

    logger.info(f"DBT {command} completed successfully")
    return result.stdout
