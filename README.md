# wpilogdb

Query many WPILib `.wpilog` files at once with SQL. `wpilogdb` loads logs into a [DuckDB](https://duckdb.org/) database, and `wpilogdb sql` prints the results as JSON Lines. It is built for AI agents (and people) who need to ask questions across a whole event, like "peak shooter current in every match" or "every brownout and what was running".

It is one self-contained executable. DuckDB and the [wpilog2json](https://github.com/tervay/wpilog2json) decoder are built in.

## Install

On macOS or Linux:

```sh
curl -fsSL https://raw.githubusercontent.com/tervay/wpilogdb/main/install.sh | sh
```

On Windows, in PowerShell:

```powershell
irm https://raw.githubusercontent.com/tervay/wpilogdb/main/install.ps1 | iex
```

The script downloads the latest release to `~/.local/bin/wpilogdb` (on Windows, `%LOCALAPPDATA%\Programs\wpilogdb\wpilogdb.exe`) and adds that folder to your PATH. To update, run `wpilogdb update`.

## Usage

```sh
wpilogdb ingest PATH|URL... [--db FILE] [-e GLOB ...] [-x GLOB ...] [--redownload]
wpilogdb sql QUERY [--db FILE]
wpilogdb update
```

`ingest` loads `.wpilog` and XZ-compressed `.wpilogxz` files. A folder is searched recursively. The database defaults to `./wpilogdb.duckdb`. A log whose path, size and modification time are unchanged is skipped, and a changed log is loaded again, so you can re-run `ingest` after copying new logs in. `-e` and `-x` work like they do in wpilog2json: they keep or skip entries by name, for example `-x '*/Vision/*'` to keep the database small.

`ingest` also takes http(s) URLs of logs. Each one is downloaded to the temp folder, gunzipped if needed, loaded, and then deleted, so a big batch doesn't fill the disk. This also deletes a copy that `wpilog2json` had cached for the same URL. A URL that's already in the database is skipped without a download, because a log's URL never changes. So a rerun makes no network requests. Pass `--redownload` to load known URLs again. For a URL-loaded log, `path` is the URL. `dir` and `file` are the URL's last two `/` segments, which for the Logs site are the event folder and file name. `event` and `match`, read from the log itself, are more reliable for grouping.

`ingest` also accepts SSH URLs for files and directories. It uses OpenSSH on your PATH with your SSH config and requires noninteractive authentication. Each directory scan recursively discovers `.wpilog`, `.wpilog.gz`, and `.wpilogxz` files. Known SSH URLs are skipped unless you pass `--redownload`. Downloads use temporary files and `logs.path` stores each full SSH URL. Quote paths with spaces or shell punctuation and write them literally.

```sh
wpilogdb ingest 'ssh://nas/mnt/user/frc/'
wpilogdb ingest 'ssh://nas/mnt/user/frc/match.wpilog'
```

`sql` runs one DuckDB query and prints one JSON object per row.

```sh
wpilogdb ingest ~/logs/necmp ~/logs/wcmp
wpilogdb sql "SELECT event, match, stop - start AS seconds FROM logs ORDER BY path"
```

To load every log from the 6324 Logs site (this assumes each key is safe to put in a URL as is):

```sh
curl -s https://logs.frc6324.com/api/logs | jq -r '.logs[].key | "https://logs.frc6324.com/api/logs/download?key=" + .' | xargs wpilogdb ingest
```

As a rough guide, 67 AdvantageKit match logs (95M records) load in about 17 seconds and make a 1.5 GB database. Most queries take well under a second.

## Tables

| Table | Columns | |
|---|---|---|
| `logs` | `id, path, dir, file, event, match_type, match_number, match, fms, start, stop, git_sha, size, mtime` | One row per log. `dir` is the parent folder's name. For a URL, `path` is the URL and `mtime` is null. `match` is like `Q98` or `E15`. Event and match info come from the DriverStation (or `NT:/FMSInfo`) signals in the log. |
| `entries` | `log, name, type, metadata, count, first, last` | One row per signal per log, as in `wpilog2json info`. |
| `records` | `log, t, name, num, str, json` | One row per logged value. `t` is in seconds. `num` holds numbers, and booleans as 1/0. `str` holds strings. `json` holds arrays, structs and JSON values. |
| `periods` | `log, mode, start, stop` | Spans of `auto`, `teleop` and `disabled`, built from the Enabled and Autonomous signals. |

Join `logs` to the other tables on `logs.id = records.log`. Match signal names with `GLOB` or `ILIKE`. JSON values can be read with DuckDB's JSON functions, for example `json::DOUBLE[]` or `json->>'$.translation.x'`.

## Examples

Peak shooter current in every WCMP match, including `double[]` signals:

```sql
SELECT l.event, l.match, r.name, max(coalesce(r.num, list_max(r.json::DOUBLE[]))) AS peak
FROM records r JOIN logs l ON l.id = r.log
WHERE l.dir = 'wcmp_logfiles' AND r.name GLOB '/Shooter/*Current*'
GROUP BY ALL ORDER BY peak DESC
```

Every brownout, and the latest value of each command output at that moment:

```sql
WITH b AS (
  SELECT log, t FROM (
    SELECT log, t, num, lag(num) OVER (PARTITION BY log ORDER BY t) AS prev
    FROM records WHERE name = '/SystemStats/BrownedOut')
  WHERE num = 1 AND prev IS DISTINCT FROM 1)
SELECT l.event, l.match, b.t, r.name, arg_max(coalesce(r.str, r.num::VARCHAR, r.json::VARCHAR), r.t) AS value
FROM b JOIN logs l ON l.id = b.log
JOIN records r ON r.log = b.log AND r.t <= b.t AND r.name GLOB '/RealOutputs/Commands/*'
GROUP BY ALL ORDER BY l.event, l.match, b.t, r.name
```

Lowest battery voltage during enabled teleop, per match:

```sql
SELECT l.match, min(r.num) AS volts
FROM records r JOIN periods p ON p.log = r.log AND r.t >= p.start AND r.t < p.stop
JOIN logs l ON l.id = r.log
WHERE p.mode = 'teleop' AND r.name = '/SystemStats/BatteryVoltage'
GROUP BY ALL ORDER BY volts
```

Battery voltage at each shooter current sample. To line up two signals in time, use DuckDB's `ASOF JOIN` rather than writing your own window functions. Put each signal in its own CTE: `ASOF JOIN ... ON` accepts only equality conditions plus one inequality, so a name filter can't go in the `ON` clause.

```sql
WITH c AS (SELECT log, t, name, num FROM records WHERE name GLOB '/Shooter/*Current'),
v AS (SELECT log, t, num FROM records WHERE name = '/SystemStats/BatteryVoltage')
SELECT l.match, c.t, c.name, c.num AS amps, v.num AS volts
FROM c ASOF JOIN v ON v.log = c.log AND v.t <= c.t
JOIN logs l ON l.id = c.log
ORDER BY amps DESC LIMIT 10
```

A wide table of chosen signals, one row per cycle, with `PIVOT`. Filter the names first. This lines up only for signals logged on the same cycle, which is true of AdvantageKit outputs. A NULL means the signal wasn't logged on that cycle, often because its value hadn't changed. NT and DataLog signals have their own timestamps, so use the `ASOF JOIN` above for those.

```sql
PIVOT (SELECT log, t, name, num FROM records
  WHERE name IN ('/SystemStats/BatteryVoltage', '/SystemStats/BatteryCurrent'))
ON name USING first(num) GROUP BY log, t ORDER BY log, t
```

The database is an ordinary DuckDB file, so the `duckdb` CLI and DuckDB libraries can open it too.

## Development

```sh
cargo test
cargo build --release
```

The first build compiles DuckDB and takes a few minutes. Push a tag such as `v0.1.0` to build binaries for Linux (x86_64 and arm64), Windows, and macOS (arm64 and x86_64) and attach them to a GitHub release.

## License

[MIT](LICENSE)
