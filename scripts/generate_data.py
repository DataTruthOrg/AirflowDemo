import os
import random
import sys
from datetime import datetime, timedelta
from io import BytesIO

import pandas as pd

sys.path.insert(0, "/opt/airflow/dags")
from common.utils.connections import get_db_connection, get_s3_client

VEGETABLE_DATA = [
    (1, "Tomato", "Solanum lycopersicum", "Cherry", 65),
    (2, "Lettuce", "Lactuca sativa", "Romaine", 45),
    (3, "Carrot", "Daucus carota", "Nantes", 70),
    (4, "Cucumber", "Cucumis sativus", "English", 55),
    (5, "Bell Pepper", "Capsicum annuum", "California Wonder", 75),
    (6, "Zucchini", "Cucurbita pepo", "Black Beauty", 50),
    (7, "Eggplant", "Solanum melongena", "Black Beauty", 80),
    (8, "Broccoli", "Brassica oleracea", "Calabrese", 60),
    (9, "Cauliflower", "Brassica oleracea", "Snowball", 65),
    (10, "Spinach", "Spinacia oleracea", "Bloomsdale", 40),
]

PHENOLOGICAL_STAGES = [
    "Seedling",
    "Vegetative Growth",
    "Flowering",
    "Fruit Development",
    "Maturation",
]

SOIL_TYPES = ["Loamy", "Sandy", "Clay", "Silty", "Peaty"]


def initialize_base_data():
    conn = get_db_connection()
    cursor = conn.cursor()

    cursor.execute("SELECT COUNT(*) FROM vegetable_types")
    if cursor.fetchone()[0] == 0:
        print("Initializing vegetable types...")
        for veg in VEGETABLE_DATA:
            cursor.execute(
                """
                INSERT INTO vegetable_types (id, common_name, scientific_name, variety, estimated_days_to_harvest)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING
            """,
                veg,
            )

    cursor.execute("SELECT COUNT(*) FROM fields")
    if cursor.fetchone()[0] == 0:
        print("Initializing fields...")
        fields_data = [
            ("North Field", "Northern Region", 10000.00),
            ("South Field", "Southern Region", 8500.00),
            ("East Field", "Eastern Region", 9200.00),
            ("West Field", "Western Region", 7800.00),
        ]
        for field in fields_data:
            cursor.execute(
                """
                INSERT INTO fields (name, location, total_area_sqm)
                VALUES (%s, %s, %s)
            """,
                field,
            )

    cursor.execute("SELECT COUNT(*) FROM sections")
    if cursor.fetchone()[0] == 0:
        print("Initializing sections...")
        cursor.execute("SELECT id FROM fields")
        field_ids = [row[0] for row in cursor.fetchall()]

        for field_id in field_ids:
            for i in range(3):
                cursor.execute(
                    """
                    INSERT INTO sections (field_id, code_name, soil_type, area_sqm)
                    VALUES (%s, %s, %s, %s)
                """,
                    (
                        field_id,
                        f"F{field_id}-S{i+1}",
                        random.choice(SOIL_TYPES),
                        random.uniform(800, 1500),
                    ),
                )

    cursor.execute("SELECT COUNT(*) FROM crops")
    if cursor.fetchone()[0] == 0:
        print("Initializing crops...")
        cursor.execute("SELECT id FROM sections")
        section_ids = [row[0] for row in cursor.fetchall()]

        for section_id in section_ids:
            for veg_id in random.sample(range(1, 11), random.randint(2, 4)):
                planting_date = datetime.now() - timedelta(days=random.randint(30, 90))
                cursor.execute(
                    """
                    INSERT INTO crops (section_id, vegetable_type_id, planting_date, status)
                    VALUES (%s, %s, %s, %s)
                """,
                    (section_id, veg_id, planting_date.date(), "active"),
                )

    cursor.execute("SELECT COUNT(*) FROM harvests")
    if cursor.fetchone()[0] == 0:
        print("Initializing harvests...")
        cursor.execute(
            """
            SELECT c.id, c.planting_date, vt.estimated_days_to_harvest
            FROM crops c
            INNER JOIN vegetable_types vt ON c.vegetable_type_id = vt.id
            WHERE c.status = 'active'
        """
        )
        crops = cursor.fetchall()

        for crop_id, planting_date, est_days in random.sample(
            crops, min(len(crops) // 2, 20)
        ):
            harvest_date = planting_date + timedelta(
                days=est_days + random.randint(-5, 10)
            )
            if harvest_date <= datetime.now().date():
                cursor.execute(
                    """
                    INSERT INTO harvests (crop_id, harvest_date, quantity_kg, quality_rating)
                    VALUES (%s, %s, %s, %s)
                """,
                    (
                        crop_id,
                        harvest_date,
                        random.uniform(5, 50),
                        random.randint(3, 5),
                    ),
                )

    conn.commit()
    cursor.close()
    conn.close()
    print("Base data initialization completed")


def generate_daily_growth_records(execution_date=None):
    if execution_date is None:
        execution_date = datetime.now()

    conn = get_db_connection()
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT c.id, c.planting_date, vt.estimated_days_to_harvest
        FROM crops c
        INNER JOIN vegetable_types vt ON c.vegetable_type_id = vt.id
        WHERE c.status = 'active'
    """
    )
    crops = cursor.fetchall()

    growth_records = []
    for crop_id, planting_date, est_days in crops:
        days_since_planting = (execution_date.date() - planting_date).days

        if days_since_planting < 0:
            continue

        growth_stage_ratio = days_since_planting / est_days
        if growth_stage_ratio < 0.2:
            stage = "Seedling"
            height = random.uniform(2, 8)
            leaves = random.randint(2, 6)
        elif growth_stage_ratio < 0.4:
            stage = "Vegetative Growth"
            height = random.uniform(8, 25)
            leaves = random.randint(6, 15)
        elif growth_stage_ratio < 0.6:
            stage = "Flowering"
            height = random.uniform(25, 50)
            leaves = random.randint(15, 30)
        elif growth_stage_ratio < 0.8:
            stage = "Fruit Development"
            height = random.uniform(50, 80)
            leaves = random.randint(30, 50)
        else:
            stage = "Maturation"
            height = random.uniform(80, 120)
            leaves = random.randint(50, 80)

        growth_records.append(
            {
                "crop_id": crop_id,
                "record_date": execution_date,
                "height_cm": round(height, 2),
                "leaf_count": leaves,
                "phenological_stage": stage,
                "photo_url": f's3://photos/crop_{crop_id}_{execution_date.strftime("%Y%m%d")}.jpg',
            }
        )

    cursor.close()
    conn.close()

    df = pd.DataFrame(growth_records)
    print(f"Generated {len(growth_records)} growth records for {execution_date.date()}")
    return df


def upload_to_s3(df, execution_date=None):
    if execution_date is None:
        execution_date = datetime.now()

    s3_client = get_s3_client()
    bucket = os.getenv("AWS_S3_BUCKET", "vegetable-data")

    parquet_buffer = BytesIO()
    df.to_parquet(parquet_buffer, index=False, engine="pyarrow")
    parquet_buffer.seek(0)

    file_key = f"growth_records/{execution_date.strftime('%Y-%m-%d')}/growth_records_{execution_date.strftime('%Y%m%d_%H%M%S')}.parquet"

    s3_client.put_object(
        Bucket=bucket,
        Key=file_key,
        Body=parquet_buffer.getvalue(),
        ContentType="application/x-parquet",
    )

    print(f"Uploaded parquet file to s3://{bucket}/{file_key}")
    return file_key


def main():
    print("Starting data generation process...")

    print("\n1. Initializing base data in PostgreSQL...")
    initialize_base_data()

    print("\n2. Generating daily growth records...")
    execution_date = datetime.now()
    df = generate_daily_growth_records(execution_date)

    print("\n3. Uploading to MinIO (S3)...")
    file_key = upload_to_s3(df, execution_date)

    print("\n✅ Data generation completed successfully!")
    print(f"   - Growth records: {len(df)}")
    print(f"   - S3 file: {file_key}")
    print(f"   - Date: {execution_date.strftime('%Y-%m-%d')}")


if __name__ == "__main__":
    main()
