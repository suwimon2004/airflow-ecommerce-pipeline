-- Create databases
CREATE DATABASE IF NOT EXISTS weather_db;
CREATE DATABASE IF NOT EXISTS air_quality_db;

-- Connect to weather_db and create weather_data table
\c weather_db;

-- Weather Data Table
CREATE TABLE IF NOT EXISTS weather_data (
    id SERIAL PRIMARY KEY,
    province VARCHAR(100) NOT NULL,
    temperature DECIMAL(5, 2),
    humidity DECIMAL(5, 2),
    rainfall DECIMAL(10, 2),
    wind_speed DECIMAL(5, 2),
    wind_direction VARCHAR(50),
    pressure DECIMAL(7, 2),
    weather_condition VARCHAR(100),
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    data_source VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Water Level Data Table
CREATE TABLE IF NOT EXISTS water_level_data (
    id SERIAL PRIMARY KEY,
    station_name VARCHAR(150) NOT NULL,
    station_id VARCHAR(50),
    water_level DECIMAL(10, 3),
    water_level_percentage DECIMAL(5, 2),
    flood_risk_level VARCHAR(50),
    flood_risk_description TEXT,
    previous_level DECIMAL(10, 3),
    level_change DECIMAL(10, 3),
    latitude DECIMAL(10, 8),
    longitude DECIMAL(11, 8),
    province VARCHAR(100),
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    data_source VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Air Quality Data Table
CREATE TABLE IF NOT EXISTS air_quality_data (
    id SERIAL PRIMARY KEY,
    area_name VARCHAR(150) NOT NULL,
    station_id VARCHAR(50),
    pm25 DECIMAL(8, 2),
    pm10 DECIMAL(8, 2),
    aqi_value DECIMAL(6, 2),
    aqi_level VARCHAR(50),
    aqi_description TEXT,
    so2 DECIMAL(8, 2),
    no2 DECIMAL(8, 2),
    o3 DECIMAL(8, 2),
    co DECIMAL(10, 2),
    latitude DECIMAL(10, 8),
    longitude DECIMAL(11, 8),
    province VARCHAR(100),
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    data_source VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes for better query performance
CREATE INDEX IF NOT EXISTS idx_weather_province ON weather_data(province);
CREATE INDEX IF NOT EXISTS idx_weather_timestamp ON weather_data(timestamp);
CREATE INDEX IF NOT EXISTS idx_water_station ON water_level_data(station_name);
CREATE INDEX IF NOT EXISTS idx_water_timestamp ON water_level_data(timestamp);
CREATE INDEX IF NOT EXISTS idx_water_flood_risk ON water_level_data(flood_risk_level);
CREATE INDEX IF NOT EXISTS idx_air_area ON air_quality_data(area_name);
CREATE INDEX IF NOT EXISTS idx_air_timestamp ON air_quality_data(timestamp);
CREATE INDEX IF NOT EXISTS idx_air_aqi_level ON air_quality_data(aqi_level);

-- Create view for weather data summary
CREATE OR REPLACE VIEW weather_summary AS
SELECT 
    province,
    AVG(temperature) as avg_temperature,
    AVG(humidity) as avg_humidity,
    SUM(rainfall) as total_rainfall,
    MAX(wind_speed) as max_wind_speed,
    DATE(timestamp) as data_date
FROM weather_data
GROUP BY province, DATE(timestamp);

-- Create view for water level summary
CREATE OR REPLACE VIEW water_level_summary AS
SELECT 
    station_name,
    flood_risk_level,
    COUNT(*) as measurement_count,
    AVG(water_level) as avg_water_level,
    MAX(water_level) as max_water_level,
    MIN(water_level) as min_water_level,
    DATE(timestamp) as data_date
FROM water_level_data
GROUP BY station_name, flood_risk_level, DATE(timestamp);

-- Create view for air quality summary
CREATE OR REPLACE VIEW air_quality_summary AS
SELECT 
    area_name,
    aqi_level,
    AVG(pm25) as avg_pm25,
    AVG(pm10) as avg_pm10,
    AVG(aqi_value) as avg_aqi,
    COUNT(*) as measurement_count,
    DATE(timestamp) as data_date
FROM air_quality_data
GROUP BY area_name, aqi_level, DATE(timestamp);

-- Create table for data ingestion logs
CREATE TABLE IF NOT EXISTS ingestion_logs (
    id SERIAL PRIMARY KEY,
    job_name VARCHAR(100) NOT NULL,
    status VARCHAR(50),
    source VARCHAR(100),
    records_processed INTEGER,
    records_failed INTEGER,
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    error_message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Grant permissions
GRANT ALL PRIVILEGES ON DATABASE weather_db TO airflow;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO airflow;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO airflow;
