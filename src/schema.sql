CREATE SEQUENCE IF NOT EXISTS log_ids;

CREATE TABLE IF NOT EXISTS logs (
    id INTEGER,
    path VARCHAR,
    dir VARCHAR,
    file VARCHAR,
    event VARCHAR,
    match_type VARCHAR,
    match_number INTEGER,
    match VARCHAR,
    fms BOOLEAN,
    start DOUBLE,
    stop DOUBLE,
    git_sha VARCHAR,
    size BIGINT,
    mtime BIGINT
);

CREATE TABLE IF NOT EXISTS entries (
    log INTEGER,
    name VARCHAR,
    type VARCHAR,
    metadata JSON,
    count BIGINT,
    first DOUBLE,
    last DOUBLE
);

CREATE TABLE IF NOT EXISTS records (
    log INTEGER,
    t DOUBLE,
    name VARCHAR,
    num DOUBLE,
    str VARCHAR,
    json JSON
);

CREATE OR REPLACE VIEW periods AS
WITH state AS (
    SELECT DISTINCT
        log,
        t,
        last_value(CASE WHEN name IN ('/DriverStation/Enabled', 'DS:enabled') THEN num END IGNORE NULLS)
            OVER (PARTITION BY log ORDER BY t) AS enabled,
        last_value(CASE WHEN name IN ('/DriverStation/Autonomous', 'DS:autonomous') THEN num END IGNORE NULLS)
            OVER (PARTITION BY log ORDER BY t) AS auto
    FROM records
    WHERE name IN ('/DriverStation/Enabled', 'DS:enabled', '/DriverStation/Autonomous', 'DS:autonomous')
),
modes AS (
    SELECT
        log,
        t,
        CASE WHEN enabled = 1 AND auto = 1 THEN 'auto' WHEN enabled = 1 THEN 'teleop' ELSE 'disabled' END AS mode
    FROM state
),
changes AS (
    SELECT *, mode IS DISTINCT FROM lag(mode) OVER (PARTITION BY log ORDER BY t) AS changed
    FROM modes
),
starts AS (
    SELECT log, mode, t AS start FROM changes WHERE changed
)
SELECT
    s.log,
    s.mode,
    s.start,
    coalesce(lead(s.start) OVER (PARTITION BY s.log ORDER BY s.start), l.stop) AS stop
FROM starts s
JOIN logs l ON l.id = s.log;
