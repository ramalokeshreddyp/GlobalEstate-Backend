-- Insert sample property data for US region (1000 properties)
-- This simulates a real estate dataset with varying prices, bedrooms, and bathrooms

DO $$
DECLARE
    i INTEGER;
    base_price DECIMAL;
    beds INTEGER;
    baths INTEGER;
BEGIN
    FOR i IN 1..1000 LOOP
        -- Generate varied property characteristics
        beds := 1 + (i % 5);  -- 1-5 bedrooms
        baths := 1 + (i % 4); -- 1-4 bathrooms
        base_price := 100000 + (i * 500) + (RANDOM() * 400000)::INTEGER;
        
        INSERT INTO properties (id, price, bedrooms, bathrooms, region_origin, version, updated_at)
        VALUES (
            i,
            ROUND(base_price::NUMERIC, 2),
            beds,
            baths,
            CASE WHEN i <= 500 THEN 'us' ELSE 'eu' END,
            1,
            NOW() - (RANDOM() * INTERVAL '365 days')
        );
    END LOOP;
END $$;

-- Update sequence to start from 1001
SELECT setval('properties_id_seq', 1001, false);
