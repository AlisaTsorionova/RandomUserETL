
DO $$
BEGIN

    IF EXISTS (
        SELECT country, gender, registration_year
        FROM mart.user_demographics
        GROUP BY country, gender, registration_year
        HAVING COUNT(*) > 1
    ) OR EXISTS (
        SELECT 1
        FROM mart.user_demographics
        WHERE country IS NULL
           OR gender IS NULL
           OR registration_year IS NULL
    ) THEN
        RAISE EXCEPTION 'Check 1 failed';
    END IF;

    RAISE NOTICE 'Check 1 passed';


    IF (
        SELECT COUNT(*)
        FROM ods.users
        WHERE registered_at IS NOT NULL
    ) <> (
        SELECT COALESCE(SUM(users_count), 0)
        FROM mart.user_demographics
    ) THEN
        RAISE EXCEPTION 'Check 2 failed';
    END IF;

    RAISE NOTICE 'Check 2 passed';
END $$;
