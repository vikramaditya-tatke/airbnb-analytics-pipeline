-- Fails if driver_career_leaderboard has duplicate (season, driver_code) grain rows.
SELECT
    season,
    driver_code,
    count() AS row_count
FROM {{ ref('driver_career_leaderboard') }}
GROUP BY season, driver_code
HAVING row_count > 1
