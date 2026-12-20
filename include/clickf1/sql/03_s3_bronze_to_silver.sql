-- ClickHouse 26.11 Pure-SQL ELT: Monthly Bronze JSONL (.jsonl.zst) -> 4 Hive-Partitioned Silver Parquets
-- Each entity is independent (zero Silver joins); ClickHouse reads ZSTD JSONL natively via s3().
-- Parameters: {bronze_json_url}, {silver_url}, {ak}, {sk}, {st}, {season}, {gp_names}, {gp_rounds}

-- [DRIVERS_BRONZE_TO_SILVER]
INSERT INTO FUNCTION s3(
    {silver_url:String},
    {ak:String},
    {sk:String},
    {st:String},
    'Parquet'
)
SELECT
    toUInt16({season:UInt16}) AS season,
    parts[2] AS grand_prix,
    transform(
        parts[3],
        ['Practice 1','Practice 2','Practice 3','Sprint Qualifying','Sprint Shootout','Sprint','Qualifying','Race','FP1','FP2','FP3','SQ','S','Q','R'],
        ['FP1','FP2','FP3','SQ','SQ','S','Q','R','FP1','FP2','FP3','SQ','S','Q','R'],
        ''
    ) AS session_type,
    upper(drv.driver) AS driver_code,
    toUInt8(coalesce(toInt32OrNull(drv.dn), 0)) AS driver_number,
    coalesce(drv.team, '') AS team_name
FROM (
    SELECT splitByChar('/', _file) AS parts, drivers
    FROM s3(
        {bronze_json_url:String},
        {ak:String},
        {sk:String},
        {st:String},
        'JSONEachRow',
        '_file String, drivers Array(Tuple(driver String, dn Nullable(String), team Nullable(String)))'
    )
    WHERE length(splitByChar('/', _file)) = 4
      AND has({gp_names:Array(String)}, splitByChar('/', _file)[2])
)
ARRAY JOIN drivers AS drv
WHERE session_type != ''
SETTINGS
    s3_truncate_on_insert = 1,
    s3_strict_upload_part_size = 16777216,
    output_format_parquet_compression_method = 'zstd',
    input_format_parallel_parsing = 1,
    max_insert_threads = 4,
    max_execution_time = 1800;

-- [TELEMETRY_BRONZE_TO_SILVER]
INSERT INTO FUNCTION s3(
    {silver_url:String},
    {ak:String},
    {sk:String},
    {st:String},
    'Parquet'
)
SELECT
    toUInt16({season:UInt16}) AS season,
    toUInt8(transform(parts[2], {gp_names:Array(String)}, {gp_rounds:Array(UInt8)}, 0)) AS round_number,
    parts[2] AS grand_prix,
    transform(
        parts[3],
        ['Practice 1','Practice 2','Practice 3','Sprint Qualifying','Sprint Shootout','Sprint','Qualifying','Race','FP1','FP2','FP3','SQ','S','Q','R'],
        ['FP1','FP2','FP3','SQ','SQ','S','Q','R','FP1','FP2','FP3','SQ','S','Q','R'],
        ''
    ) AS session_type,
    upper(parts[4]) AS driver_code,
    toUInt16(splitByChar('_', parts[5])[1]) AS lap_number,
    toUInt32(if(isFinite(toFloat64OrNull(t_time)) AND toFloat64OrZero(t_time) > 0, round(toFloat64OrZero(t_time) * 1000), 0)) AS sample_time_ms,
    toFloat32(coalesce(toFloat32OrNull(t_distance), 0)) AS distance_m,
    toUInt16(coalesce(toFloat64OrNull(t_speed), 0)) AS speed_kmh,
    toUInt16(coalesce(toFloat64OrNull(t_rpm), 0)) AS rpm,
    toInt8(coalesce(toFloat64OrNull(t_gear), 0)) AS gear,
    toUInt8(coalesce(toFloat64OrNull(t_throttle), 0)) AS throttle_pct,
    toUInt8(coalesce(toFloat64OrNull(t_brake), 0) > 0) AS brake,
    toUInt8(coalesce(toFloat64OrNull(t_drs), 0)) AS drs,
    toFloat32(coalesce(toFloat32OrNull(t_x), 0)) AS x,
    toFloat32(coalesce(toFloat32OrNull(t_y), 0)) AS y,
    toFloat32(coalesce(toFloat32OrNull(t_z), 0)) AS z
FROM (
    SELECT splitByChar('/', _file) AS parts, tel
    FROM s3(
        {bronze_json_url:String},
        {ak:String},
        {sk:String},
        {st:String},
        'JSONEachRow',
        '_file String, tel Tuple(time Array(Nullable(String)), distance Array(Nullable(String)), speed Array(Nullable(String)), rpm Array(Nullable(String)), gear Array(Nullable(String)), throttle Array(Nullable(String)), brake Array(Nullable(String)), drs Array(Nullable(String)), x Array(Nullable(String)), y Array(Nullable(String)), z Array(Nullable(String)))'
    )
    WHERE length(splitByChar('/', _file)) = 5
      AND has({gp_names:Array(String)}, splitByChar('/', _file)[2])
)
ARRAY JOIN
    tel.time AS t_time,
    tel.distance AS t_distance,
    tel.speed AS t_speed,
    tel.rpm AS t_rpm,
    tel.gear AS t_gear,
    tel.throttle AS t_throttle,
    tel.brake AS t_brake,
    tel.drs AS t_drs,
    tel.x AS t_x,
    tel.y AS t_y,
    tel.z AS t_z
WHERE session_type != '' AND toFloat64OrNull(t_time) IS NOT NULL
SETTINGS
    s3_truncate_on_insert = 1,
    s3_strict_upload_part_size = 16777216,
    output_format_parquet_compression_method = 'zstd',
    input_format_parallel_parsing = 0,
    max_block_size = 128,
    max_insert_threads = 2,
    max_execution_time = 1800;

-- [LAPS_BRONZE_TO_SILVER]
INSERT INTO FUNCTION s3(
    {silver_url:String},
    {ak:String},
    {sk:String},
    {st:String},
    'Parquet'
)
SELECT
    toUInt16({season:UInt16}) AS season,
    toUInt8(transform(parts[2], {gp_names:Array(String)}, {gp_rounds:Array(UInt8)}, 0)) AS round_number,
    parts[2] AS grand_prix,
    transform(
        parts[3],
        ['Practice 1','Practice 2','Practice 3','Sprint Qualifying','Sprint Shootout','Sprint','Qualifying','Race','FP1','FP2','FP3','SQ','S','Q','R'],
        ['FP1','FP2','FP3','SQ','SQ','S','Q','R','FP1','FP2','FP3','SQ','S','Q','R'],
        ''
    ) AS session_type,
    upper(parts[4]) AS driver_code,
    toUInt8(coalesce(toInt32OrNull(dNum[i]), 0)) AS driver_number,
    coalesce(team[i], '') AS team_name,
    toUInt16(coalesce(toInt32OrNull(lap[i]), 0)) AS lap_number,
    toUInt32(if(isFinite(toFloat64OrNull(time[i])) AND toFloat64OrZero(time[i]) > 0, round(toFloat64OrZero(time[i]) * 1000), 0)) AS lap_time_ms,
    toUInt32(if(isFinite(toFloat64OrNull(s1[i])) AND toFloat64OrZero(s1[i]) > 0, round(toFloat64OrZero(s1[i]) * 1000), 0)) AS sector1_ms,
    toUInt32(if(isFinite(toFloat64OrNull(s2[i])) AND toFloat64OrZero(s2[i]) > 0, round(toFloat64OrZero(s2[i]) * 1000), 0)) AS sector2_ms,
    toUInt32(if(isFinite(toFloat64OrNull(s3[i])) AND toFloat64OrZero(s3[i]) > 0, round(toFloat64OrZero(s3[i]) * 1000), 0)) AS sector3_ms,
    toUInt16(coalesce(toFloat64OrNull(vi1[i]), 0)) AS speed_i1,
    toUInt16(coalesce(toFloat64OrNull(vi2[i]), 0)) AS speed_i2,
    toUInt16(coalesce(toFloat64OrNull(vfl[i]), 0)) AS speed_fl,
    toUInt16(coalesce(toFloat64OrNull(vst[i]), 0)) AS speed_st,
    upper(if(length(coalesce(compound[i], '')) > 0 AND compound[i] != 'None', coalesce(compound[i], ''), 'UNKNOWN')) AS compound,
    toUInt8(coalesce(toFloat64OrNull(life[i]), 0)) AS tyre_life,
    toUInt8(coalesce(toFloat64OrNull(stint[i]), 0)) AS stint,
    toUInt8(coalesce(toFloat64OrNull(pos[i]), 0)) AS position,
    toUInt8(lower(coalesce(iacc[i], 'true')) IN ('true', '1')) AS is_accurate,
    toUInt8(lower(coalesce(pb[i], 'false')) IN ('true', '1')) AS is_personal_best,
    coalesce(status[i], '') AS track_status
FROM (
    SELECT splitByChar('/', _file) AS parts, *
    FROM s3(
        {bronze_json_url:String},
        {ak:String},
        {sk:String},
        {st:String},
        'JSONEachRow',
        '_file String, lap Array(Nullable(String)), time Array(Nullable(String)), s1 Array(Nullable(String)), s2 Array(Nullable(String)), s3 Array(Nullable(String)), vi1 Array(Nullable(String)), vi2 Array(Nullable(String)), vfl Array(Nullable(String)), vst Array(Nullable(String)), compound Array(Nullable(String)), life Array(Nullable(String)), stint Array(Nullable(String)), pos Array(Nullable(String)), iacc Array(Nullable(String)), pb Array(Nullable(String)), status Array(Nullable(String)), dNum Array(Nullable(String)), team Array(Nullable(String))'
    )
    WHERE length(splitByChar('/', _file)) = 5
      AND has({gp_names:Array(String)}, splitByChar('/', _file)[2])
)
ARRAY JOIN arrayEnumerate(lap) AS i
WHERE session_type != '' AND coalesce(toInt32OrNull(lap[i]), 0) > 0
SETTINGS
    s3_truncate_on_insert = 1,
    s3_strict_upload_part_size = 16777216,
    output_format_parquet_compression_method = 'zstd',
    input_format_parallel_parsing = 1,
    max_insert_threads = 4,
    max_execution_time = 1800;

-- [RACE_CONTROL_BRONZE_TO_SILVER]
INSERT INTO FUNCTION s3(
    {silver_url:String},
    {ak:String},
    {sk:String},
    {st:String},
    'Parquet'
)
SELECT
    toUInt16({season:UInt16}) AS season,
    toUInt8(transform(parts[2], {gp_names:Array(String)}, {gp_rounds:Array(UInt8)}, 0)) AS round_number,
    parts[2] AS grand_prix,
    transform(
        parts[3],
        ['Practice 1','Practice 2','Practice 3','Sprint Qualifying','Sprint Shootout','Sprint','Qualifying','Race','FP1','FP2','FP3','SQ','S','Q','R'],
        ['FP1','FP2','FP3','SQ','SQ','S','Q','R','FP1','FP2','FP3','SQ','S','Q','R'],
        ''
    ) AS session_type,
    toUnixTimestamp64Milli(parseDateTime64BestEffortOrZero(coalesce(time[i], ''), 3, 'UTC')) AS event_time_ms,
    cityHash64(season, round_number, session_type, event_time_ms, i, coalesce(msg[i], '')) AS event_hash,
    toJSONString(
        CAST(
            tuple(
                coalesce(cat[i], 'Other'),
                coalesce(flag[i], 'None'),
                coalesce(scope[i], 'None'),
                coalesce(status[i], 'None'),
                toInt32(coalesce(toFloat64OrNull(sector[i]), 0)),
                coalesce(dNum[i], ''),
                toInt32(coalesce(toFloat64OrNull(lap[i]), 0)),
                coalesce(msg[i], '')
            ),
            'Tuple(category String, flag String, scope String, status String, sector Int32, racing_number String, lap Int32, message String)'
        )
    ) AS payload_json
FROM (
    SELECT splitByChar('/', _file) AS parts, *
    FROM s3(
        {bronze_json_url:String},
        {ak:String},
        {sk:String},
        {st:String},
        'JSONEachRow',
        '_file String, msg Array(Nullable(String)), time Array(Nullable(String)), cat Array(Nullable(String)), status Array(Nullable(String)), flag Array(Nullable(String)), scope Array(Nullable(String)), sector Array(Nullable(String)), dNum Array(Nullable(String)), lap Array(Nullable(String))'
    )
    WHERE length(splitByChar('/', _file)) = 4
      AND has({gp_names:Array(String)}, splitByChar('/', _file)[2])
)
ARRAY JOIN arrayEnumerate(msg) AS i
WHERE session_type != '' AND msg[i] IS NOT NULL
SETTINGS
    s3_truncate_on_insert = 1,
    s3_strict_upload_part_size = 16777216,
    output_format_parquet_compression_method = 'zstd',
    input_format_parallel_parsing = 1,
    max_insert_threads = 4,
    max_execution_time = 1800;
