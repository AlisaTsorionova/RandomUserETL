CREATE SCHEMA IF NOT EXISTS mart;

CREATE OR REPLACE VIEW mart.user_demographics AS
SELECT
    country,
    gender,
    EXTRACT(YEAR FROM registered_at)::int AS registration_year,
    COUNT(*) AS users_count
FROM ods.users
WHERE registered_at IS NOT NULL
GROUP BY country, gender, registration_year;
