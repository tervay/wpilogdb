use std::collections::HashMap;
use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::thread;
use std::time::{Instant, UNIX_EPOCH};

use duckdb::arrow::array::{ArrayRef, Float64Array, Int32Array, StringArray};
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::{AccessMode, Config, Connection, params};
use wpilog2json::Datum;

const SCHEMA: &str = include_str!("schema.sql");
const INGEST_WORKERS: usize = 12;

const HELP: &str = r#"Query many WPILib .wpilog files at once with SQL (DuckDB).

Usage: wpilogdb <COMMAND> [OPTIONS]

Commands:
  ingest PATH...  Load .wpilog files, folders of them (searched recursively), or http(s) URLs of logs
  sql QUERY       Run a DuckDB SQL query and print one JSON object per row
  update          Replace this executable with the latest release

Options:
  --db FILE        Database file [default: wpilogdb.duckdb]
  -e, --entry GLOB    ingest: only load entries matching GLOB (repeatable)
  -x, --exclude GLOB  ingest: skip entries matching GLOB (repeatable)
  --redownload     ingest: load URLs again even if they are already in the database
  -h, --help       Show this help
  -V, --version    Show the version

Ingest skips logs whose path, size and mtime are unchanged, and reloads changed ones.
A URL already in the database is skipped without downloading it; --redownload loads it again.
URLs are downloaded to the temp folder (gunzipped if needed) and the copy is deleted once loaded.

Tables:
  logs     id, path, dir, file, event, match_type, match_number, match, fms,
           start, stop, git_sha, size, mtime
           dir is the parent folder name (e.g. 'wcmp_logfiles'), match is like 'Q98' or 'E15',
           for URLs path is the URL and dir/file are its last two '/' segments (use event instead)
           match_type is Practice|Qualification|Elimination|None, fms is true if FMS was attached
  entries  log, name, type, metadata, count, first, last
           one row per signal per log; use it to find signal names and types
  records  log, t, name, num, str, json
           one row per logged value, t in seconds; exactly one value column is set:
           num: int64/float/double, and booleans as 1/0
           str: strings (and raw bytes as hex)
           json: arrays, structs and json (e.g. json::DOUBLE[], json->>'$.translation.x')
  periods  log, mode, start, stop
           mode is auto|teleop|disabled, from the DriverStation Enabled/Autonomous signals

Join logs with records on logs.id = records.log. Match names with GLOB ('*' and '?') or ILIKE.

Examples:
  Find signals:
    SELECT name, type, count(*) AS logs FROM entries WHERE name ILIKE '%current%' GROUP BY ALL ORDER BY name

  Peak shooter current in every WCMP match, including double[] signals:
    SELECT l.event, l.match, r.name, max(coalesce(r.num, list_max(r.json::DOUBLE[]))) AS peak
    FROM records r JOIN logs l ON l.id = r.log
    WHERE l.dir = 'wcmp_logfiles' AND r.name GLOB '/Shooter/*Current*'
    GROUP BY ALL ORDER BY peak DESC

  Every brownout and the latest value of each command output at that moment:
    WITH b AS (
      SELECT log, t FROM (
        SELECT log, t, num, lag(num) OVER (PARTITION BY log ORDER BY t) AS prev
        FROM records WHERE name = '/SystemStats/BrownedOut')
      WHERE num = 1 AND prev IS DISTINCT FROM 1)
    SELECT l.event, l.match, b.t, r.name, arg_max(coalesce(r.str, r.num::VARCHAR, r.json::VARCHAR), r.t) AS value
    FROM b JOIN logs l ON l.id = b.log
    JOIN records r ON r.log = b.log AND r.t <= b.t AND r.name GLOB '/RealOutputs/Commands/*'
    GROUP BY ALL ORDER BY l.event, l.match, b.t, r.name

  Lowest battery voltage during enabled teleop, per match:
    SELECT l.match, min(r.num) AS volts
    FROM records r JOIN periods p ON p.log = r.log AND r.t >= p.start AND r.t < p.stop
    JOIN logs l ON l.id = r.log
    WHERE p.mode = 'teleop' AND r.name = '/SystemStats/BatteryVoltage'
    GROUP BY ALL ORDER BY volts

  Battery voltage at each shooter current sample, aligned in time with ASOF JOIN
  (one CTE per signal; ON takes equalities plus one inequality, so filter names in the CTEs):
    WITH c AS (SELECT log, t, name, num FROM records WHERE name GLOB '/Shooter/*Current'),
    v AS (SELECT log, t, num FROM records WHERE name = '/SystemStats/BatteryVoltage')
    SELECT l.match, c.t, c.name, c.num AS amps, v.num AS volts
    FROM c ASOF JOIN v ON v.log = c.log AND v.t <= c.t
    JOIN logs l ON l.id = c.log
    ORDER BY amps DESC LIMIT 10

  A wide table of chosen signals, one row per AdvantageKit cycle, with PIVOT
  (lines up only for signals logged on the same cycle, like AdvantageKit outputs; NULL means
  not logged that cycle, often because it was unchanged; NT and DataLog signals need ASOF JOIN):
    PIVOT (SELECT log, t, name, num FROM records
      WHERE name IN ('/SystemStats/BatteryVoltage', '/SystemStats/BatteryCurrent'))
    ON name USING first(num) GROUP BY log, t ORDER BY log, t
"#;

const VERSION: &str = concat!("wpilogdb ", env!("CARGO_PKG_VERSION"), "\n");

const LOAD_ENTRIES: &str = "
INSERT INTO entries
SELECT ?, e.name, e.type, e.metadata, e.count, e.first, e.last
FROM (SELECT unnest(entries) AS e FROM read_json({file}, columns = {
    entries: 'STRUCT(name VARCHAR, type VARCHAR, metadata JSON, count BIGINT, first DOUBLE, last DOUBLE)[]'}))";

const LOAD_LOG: &str = "
INSERT INTO logs
SELECT ?1, ?2, ?3, ?4, event, match_type, match_number,
    CASE WHEN match_type <> 'None' AND match_number IS NOT NULL THEN left(match_type, 1) || match_number END,
    fms, i.start, i.end, git_sha, ?5, ?6
FROM (
    SELECT
        arg_max(str, t) FILTER (name IN ('/DriverStation/EventName', 'NT:/FMSInfo/EventName') AND str <> '') AS event,
        CASE arg_max(num, t) FILTER (name IN ('/DriverStation/MatchType', 'NT:/FMSInfo/MatchType') AND num > 0)
            WHEN 1 THEN 'Practice' WHEN 2 THEN 'Qualification' WHEN 3 THEN 'Elimination' ELSE 'None' END AS match_type,
        arg_max(num, t) FILTER (name IN ('/DriverStation/MatchNumber', 'NT:/FMSInfo/MatchNumber') AND num > 0)::INTEGER AS match_number,
        coalesce(max(num) FILTER (name = '/DriverStation/FMSAttached'), 0) = 1 AS fms,
        arg_max(str, t) FILTER (name = '/RealMetadata/GitSHA') AS git_sha
    FROM records WHERE log = ?1
), read_json({file}, columns = {start: 'DOUBLE', \"end\": 'DOUBLE'}) i";

enum Cmd {
    Help,
    Version,
    Ingest(Vec<PathBuf>, Vec<String>, bool),
    Sql(String),
    Update,
}

fn parse(args: impl IntoIterator<Item = OsString>) -> Result<(Cmd, PathBuf), lexopt::Error> {
    use lexopt::prelude::*;
    let mut p = lexopt::Parser::from_args(args);
    let (mut cmd, mut db) = (None, PathBuf::from("wpilogdb.duckdb"));
    let (mut paths, mut filters, mut query) = (Vec::new(), Vec::new(), None);
    let mut redownload = false;
    while let Some(arg) = p.next()? {
        match arg {
            Short('h') | Long("help") => return Ok((Cmd::Help, db)),
            Short('V') | Long("version") => return Ok((Cmd::Version, db)),
            Long("db") => db = p.value()?.into(),
            Short('e') | Long("entry") if cmd == Some("ingest") => {
                filters.extend(["-e".into(), p.value()?.string()?])
            }
            Short('x') | Long("exclude") if cmd == Some("ingest") => {
                filters.extend(["-x".into(), p.value()?.string()?])
            }
            Long("redownload") if cmd == Some("ingest") => redownload = true,
            Value(v) if cmd.is_none() => {
                cmd = Some(match v.to_str() {
                    Some("ingest") => "ingest",
                    Some("sql") => "sql",
                    Some("update") => "update",
                    _ => return Err(format!("unknown command '{}'", v.display()).into()),
                })
            }
            Value(v) if cmd == Some("ingest") => paths.push(PathBuf::from(v)),
            Value(v) if cmd == Some("sql") && query.is_none() => query = Some(v.string()?),
            _ => return Err(arg.unexpected()),
        }
    }
    let cmd = match cmd {
        Some("ingest") if paths.is_empty() => return Err("missing PATH".into()),
        Some("ingest") => Cmd::Ingest(paths, filters, redownload),
        Some("sql") => Cmd::Sql(query.ok_or("missing QUERY")?),
        Some(_) => Cmd::Update,
        None => return Err("missing command".into()),
    };
    Ok((cmd, db))
}

fn url(path: &Path) -> Option<&str> {
    path.to_str().filter(|p| wpilog2json::remote::is_url(p))
}

fn find(path: &Path, out: &mut Vec<PathBuf>) -> io::Result<()> {
    if url(path).is_some() {
        // Two workers loading the same URL would share one cache file and delete it under each other.
        if !out.iter().any(|p| p == path) {
            out.push(path.to_path_buf());
        }
        return Ok(());
    }
    if !path.is_dir() {
        out.push(path.to_path_buf());
        return Ok(());
    }
    let mut children: Vec<PathBuf> = fs::read_dir(path)?
        .map(|e| e.map(|e| e.path()))
        .collect::<io::Result<_>>()?;
    children.sort();
    for child in children {
        let wpilog = child
            .extension()
            .is_some_and(|e| e.eq_ignore_ascii_case("wpilog"));
        if child.is_dir() || wpilog {
            find(&child, out)?;
        }
    }
    Ok(())
}

fn quoted(path: &Path) -> String {
    format!("'{}'", path.display().to_string().replace('\'', "''"))
}

fn decode(
    cmd: &str,
    log: &Path,
    filters: &[String],
    out: &mut (impl Write + Send),
) -> Result<(), String> {
    let args = [cmd.into(), log.as_os_str().to_owned()]
        .into_iter()
        .chain(filters.iter().map(OsString::from));
    wpilog2json::run(args, out)
        .map_err(|(wpilog2json::Error::Fatal(m) | wpilog2json::Error::Usage(_, m))| m)
}

enum Cell {
    Null,
    Num(f64),
    Str(Range<usize>),
    Json(Range<usize>),
}

#[derive(Default)]
struct Records {
    groups: Vec<(String, Vec<(f64, Cell)>)>,
    text: String,
}

impl Records {
    fn decode(log: &Path, filters: &[String]) -> Result<Records, String> {
        let globs = |flag: &str| {
            filters
                .chunks(2)
                .filter(|c| c[0] == flag)
                .map(|c| c[1].clone())
                .collect::<Vec<_>>()
        };
        let mut out = Records::default();
        let (mut slots, mut by_name) = (Vec::new(), HashMap::new());
        wpilog2json::records(log, &globs("-e"), &globs("-x"), |r| {
            if r.index == slots.len() {
                slots.push(*by_name.entry(r.name.to_string()).or_insert_with(|| {
                    out.groups.push((r.name.to_string(), Vec::new()));
                    out.groups.len() - 1
                }));
            }
            let mut push = |s: &str| {
                out.text.push_str(s);
                out.text.len() - s.len()..out.text.len()
            };
            let cell = match r.value {
                Datum::Num(n) if n.is_finite() => Cell::Num(n),
                Datum::Null | Datum::Num(_) => Cell::Null,
                Datum::Str(s) => Cell::Str(push(s)),
                Datum::Json(s) => Cell::Json(push(s)),
            };
            out.groups[slots[r.index]].1.push((r.t as f64 / 1e6, cell));
        })?;
        out.groups.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    fn append(&self, db: &Connection, id: i32) -> duckdb::Result<usize> {
        let mut app = db.appender("records")?;
        for (name, rows) in &self.groups {
            for batch in rows.chunks(1 << 16) {
                let text = |json: bool| -> ArrayRef {
                    Arc::new(StringArray::from_iter(batch.iter().map(|(_, c)| match c {
                        Cell::Str(r) if !json => Some(&self.text[r.clone()]),
                        Cell::Json(r) if json => Some(&self.text[r.clone()]),
                        _ => None,
                    })))
                };
                let num = batch.iter().map(|(_, c)| match c {
                    Cell::Num(n) => Some(*n),
                    _ => None,
                });
                let (t, n) = (batch.iter().map(|(t, _)| *t), batch.len());
                let batch = RecordBatch::try_from_iter([
                    ("log", Arc::new(Int32Array::from(vec![id; n])) as ArrayRef),
                    ("t", Arc::new(Float64Array::from_iter_values(t))),
                    ("name", Arc::new(StringArray::from(vec![name.as_str(); n]))),
                    ("num", Arc::new(Float64Array::from_iter(num))),
                    ("str", text(false)),
                    ("json", text(true)),
                ])
                .map_err(|e| duckdb::Error::ToSqlConversionFailure(e.into()))?;
                app.append_record_batch(batch)?;
            }
        }
        app.flush()?;
        Ok(self.groups.iter().map(|(_, rows)| rows.len()).sum())
    }
}

fn load(
    db: &Connection,
    log: &Path,
    filters: &[String],
    tmp: &Path,
    redownload: bool,
) -> Result<Option<usize>, String> {
    let Some(url) = url(log) else {
        let path = std::path::absolute(log).map_err(|e| format!("{}: {e}", log.display()))?;
        let meta = fs::metadata(&path).map_err(|e| e.to_string())?;
        let mtime = meta
            .modified()
            .ok()
            .and_then(|m| m.duration_since(UNIX_EPOCH).ok())
            .map_or(0, |d| d.as_micros() as i64);
        let shown = path.display().to_string();
        return load_file(
            db,
            &path,
            shown,
            meta.len() as i64,
            Some(mtime),
            filters,
            tmp,
        );
    };
    // A log's URL names one log that never changes, so a known URL is skipped without a request.
    let known = db
        .query_row("SELECT 1 FROM logs WHERE path = ?", [url], |_| Ok(()))
        .is_ok();
    if known && !redownload {
        return Ok(None);
    }
    let file = wpilog2json::remote::fetch(url, redownload)?;
    let size = fs::metadata(&file).map_err(|e| e.to_string())?.len() as i64;
    let result = load_file(db, &file, url.to_string(), size, None, filters, tmp);
    // Each download is a whole decompressed log, so keeping them would fill the temp folder.
    let _ = fs::remove_file(&file);
    result
}

/// Loads the log at `path` under the name `shown`, replacing an older row with that name
/// unless its size and mtime match.
fn load_file(
    db: &Connection,
    path: &Path,
    shown: String,
    size: i64,
    mtime: Option<i64>,
    filters: &[String],
    tmp: &Path,
) -> Result<Option<usize>, String> {
    let old: Option<(i32, i64, Option<i64>)> = db
        .query_row(
            "SELECT id, size, mtime FROM logs WHERE path = ?",
            [&shown],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .ok();
    if mtime.is_some() && old.is_some_and(|(_, s, m)| s == size && m == mtime) {
        return Ok(None);
    }
    let info = tmp.join("info.json");
    decode(
        "info",
        path,
        filters,
        &mut BufWriter::new(File::create(&info).map_err(|e| e.to_string())?),
    )?;
    let records = Records::decode(path, filters)?;
    let sql = |e: duckdb::Error| e.to_string();
    db.execute_batch("BEGIN").map_err(sql)?;
    let result = (|| {
        if let Some((id, ..)) = old {
            for table in ["records", "entries"] {
                db.execute(&format!("DELETE FROM {table} WHERE log = ?"), [id])?;
            }
            db.execute("DELETE FROM logs WHERE id = ?", [id])?;
        }
        let id: i32 = db.query_row("SELECT nextval('log_ids')", [], |r| r.get(0))?;
        let count = records.append(db, id)?;
        db.execute(&LOAD_ENTRIES.replace("{file}", &quoted(&info)), [id])?;
        let name = |p: Option<&Path>| {
            p.map(|p| {
                p.file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .into_owned()
            })
        };
        db.execute(
            &LOAD_LOG.replace("{file}", &quoted(&info)),
            params![
                id,
                shown,
                name(Path::new(&shown).parent()),
                name(Some(Path::new(&shown))),
                size,
                mtime
            ],
        )?;
        Ok(count)
    })();
    let _ = fs::remove_file(&info);
    match result {
        Ok(count) => db.execute_batch("COMMIT").map(|_| Some(count)).map_err(sql),
        Err(e) => {
            let _ = db.execute_batch("ROLLBACK");
            Err(sql(e))
        }
    }
}

fn ingest(
    db: &Path,
    paths: &[PathBuf],
    filters: &[String],
    redownload: bool,
) -> Result<bool, String> {
    let mut logs = Vec::new();
    for path in paths {
        find(path, &mut logs).map_err(|e| format!("{}: {e}", path.display()))?;
    }
    let conn = Connection::open(db).map_err(|e| e.to_string())?;
    conn.execute_batch(SCHEMA).map_err(|e| e.to_string())?;
    let conns = (0..INGEST_WORKERS)
        .map(|_| conn.try_clone())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    let tmp = std::env::temp_dir().join(format!("wpilogdb-{}", std::process::id()));
    let (logs, next) = (&logs, &AtomicUsize::new(0));
    let results: Vec<_> = thread::scope(|s| {
        let workers: Vec<_> = conns
            .into_iter()
            .enumerate()
            .map(|(i, conn)| {
                let tmp = tmp.join(i.to_string());
                s.spawn(move || work(&conn, logs, next, filters, &tmp, redownload))
            })
            .collect();
        workers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    let _ = fs::remove_dir_all(&tmp);
    results.into_iter().try_fold(true, |ok, r| Ok(r? && ok))
}

fn work(
    conn: &Connection,
    logs: &[PathBuf],
    next: &AtomicUsize,
    filters: &[String],
    tmp: &Path,
    redownload: bool,
) -> Result<bool, String> {
    fs::create_dir_all(tmp).map_err(|e| e.to_string())?;
    let mut ok = true;
    while let Some(log) = logs.get(next.fetch_add(1, Relaxed)) {
        let started = Instant::now();
        match load(conn, log, filters, tmp, redownload) {
            Ok(Some(n)) => eprintln!(
                "loaded {} ({n} records, {:.1}s)",
                log.display(),
                started.elapsed().as_secs_f64()
            ),
            Ok(None) => eprintln!("unchanged {}", log.display()),
            Err(e) => {
                ok = false;
                eprintln!("error: {}: {e}", log.display());
            }
        }
    }
    Ok(ok)
}

fn sql(db: &Path, query: &str) -> Result<(), String> {
    if !db.is_file() {
        return Err(format!(
            "{} not found; run 'wpilogdb ingest' first",
            db.display()
        ));
    }
    let config = Config::default()
        .access_mode(AccessMode::ReadOnly)
        .map_err(|e| e.to_string())?;
    let conn = Connection::open_with_flags(db, config).map_err(|e| e.to_string())?;
    let query = query.trim().trim_end_matches(';');
    let mut stmt = conn
        .prepare(&format!("SELECT to_json(q)::VARCHAR FROM ({query}) q"))
        .map_err(|e| e.to_string())?;
    let mut rows = stmt.query([]).map_err(|e| e.to_string())?;
    let mut out = BufWriter::new(io::stdout().lock());
    while let Some(row) = rows.next().map_err(|e| e.to_string())? {
        let line: String = row.get(0).map_err(|e| e.to_string())?;
        if writeln!(out, "{line}").is_err() {
            return Ok(());
        }
    }
    let _ = out.flush();
    Ok(())
}

fn main() -> ExitCode {
    let (cmd, db) = match parse(std::env::args_os().skip(1)) {
        Ok(parsed) => parsed,
        Err(e) => {
            eprintln!(
                "error: {e}\n\nUsage: wpilogdb <COMMAND> [OPTIONS]\n\nFor more information, try '--help'."
            );
            return ExitCode::from(2);
        }
    };
    let result = match cmd {
        Cmd::Help => {
            print!("{HELP}");
            Ok(true)
        }
        Cmd::Version => {
            print!("{VERSION}");
            Ok(true)
        }
        Cmd::Ingest(paths, filters, redownload) => ingest(&db, &paths, &filters, redownload),
        Cmd::Sql(query) => sql(&db, &query).map(|_| true),
        Cmd::Update => {
            wpilog2json::update::update("tervay/wpilogdb", "wpilogdb", env!("CARGO_PKG_VERSION"))
                .map(|m| println!("{m}"))
                .map(|_| true)
        }
    };
    match result {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
