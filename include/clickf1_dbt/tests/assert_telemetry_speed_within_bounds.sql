-- Fails if any driver_career_leaderboard row exceeds physical F1 speed bounds (400 km/h).
SELECT
    season,
    driver_code,
    peak_speed_kmh
FROM {{ ref('driver_career_leaderboard') }}
WHERE peak_speed_kmh > 400
