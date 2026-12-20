-- Pure ClickHouse 26.11 SQL: ingest 1950-2026 F1 calendar metadata via url()
-- Reads directly from TracingInsights-Archive/Stats JSON over HTTPS.

-- [LOAD_HISTORICAL_EVENTS]
INSERT INTO f1.historical_events (
    season, round_number, event_name, event_slug, country, circuit_name, event_date
)
SELECT
    toUInt16OrZero(JSONExtractString(race, 'season')) AS season,
    toUInt8OrZero(JSONExtractString(race, 'round')) AS round_number,
    JSONExtractString(race, 'raceName') AS event_name,
    lower(replaceRegexpAll(JSONExtractString(race, 'raceName'), '[^a-zA-Z0-9]+', '-')) AS event_slug,
    JSONExtractString(race, 'Circuit', 'Location', 'country') AS country,
    JSONExtractString(race, 'Circuit', 'circuitName') AS circuit_name,
    toDateOrDefault(JSONExtractString(race, 'date'), toDate('1950-01-01')) AS event_date
FROM (
    SELECT arrayJoin(JSONExtractArrayRaw(json, 'MRData', 'RaceTable', 'Races')) AS race
    FROM url({stats_url:String}, 'JSONAsString')
)
WHERE season > 0 AND round_number > 0;
