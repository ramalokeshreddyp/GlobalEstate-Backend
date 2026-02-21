-- Create properties table
CREATE TABLE IF NOT EXISTS properties (
    id BIGSERIAL PRIMARY KEY,
    price DECIMAL(12,2) NOT NULL,
    bedrooms INTEGER,
    bathrooms INTEGER,
    region_origin VARCHAR(2) NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Create index for better query performance
CREATE INDEX IF NOT EXISTS idx_properties_region ON properties(region_origin);
CREATE INDEX IF NOT EXISTS idx_properties_updated_at ON properties(updated_at);

-- Create idempotency tracking table
CREATE TABLE IF NOT EXISTS request_ids (
    request_id VARCHAR(255) PRIMARY KEY,
    response_data JSONB NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Create index for cleanup of old request IDs
CREATE INDEX IF NOT EXISTS idx_request_ids_created_at ON request_ids(created_at);
