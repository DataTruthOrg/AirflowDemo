CREATE TABLE IF NOT EXISTS fields (
    id SERIAL PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    location VARCHAR(255),
    total_area_sqm DECIMAL(10,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS sections (
    id SERIAL PRIMARY KEY,
    field_id INT REFERENCES fields(id),
    code_name VARCHAR(50) NOT NULL,
    soil_type VARCHAR(100),
    area_sqm DECIMAL(10,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS vegetable_types (
    id SERIAL PRIMARY KEY,
    common_name VARCHAR(100) NOT NULL,
    scientific_name VARCHAR(100),
    variety VARCHAR(100),
    estimated_days_to_harvest INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS crops (
    id SERIAL PRIMARY KEY,
    section_id INT REFERENCES sections(id),
    vegetable_type_id INT REFERENCES vegetable_types(id),
    planting_date DATE NOT NULL,
    status VARCHAR(50) DEFAULT 'active',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS growth_records (
    id SERIAL PRIMARY KEY,
    crop_id INT REFERENCES crops(id),
    record_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    height_cm DECIMAL(5,2),
    leaf_count INT,
    phenological_stage VARCHAR(100),
    photo_url VARCHAR(255)
);

CREATE TABLE IF NOT EXISTS harvests (
    id SERIAL PRIMARY KEY,
    crop_id INT REFERENCES crops(id),
    harvest_date DATE NOT NULL,
    quantity_kg DECIMAL(8,2),
    quality_rating INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_growth_records_crop_id ON growth_records(crop_id);
CREATE INDEX IF NOT EXISTS idx_growth_records_record_date ON growth_records(record_date);
CREATE INDEX IF NOT EXISTS idx_harvests_crop_id ON harvests(crop_id);
CREATE INDEX IF NOT EXISTS idx_harvests_harvest_date ON harvests(harvest_date);
CREATE INDEX IF NOT EXISTS idx_crops_section_id ON crops(section_id);
CREATE INDEX IF NOT EXISTS idx_crops_vegetable_type_id ON crops(vegetable_type_id);
CREATE INDEX IF NOT EXISTS idx_sections_field_id ON sections(field_id);
