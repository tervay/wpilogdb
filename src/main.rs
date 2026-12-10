use std::collections::HashMap;
use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::thread;
use std::time::{Instant, UNIX_EPOCH};

use duckdb::{AccessMode, Config, Connection, params};
use memchr::{memchr, memchr_iter, memmem};

const SCHEMA: &str = include_str!("schema.sql");
const INGEST_WORKERS: usize = 6;

const HELP: &str = r#"Query many WPILib .wpilog files at once with SQL (DuckDB).

Usage: wpilogdb <COMMAND> [OPTIONS]

Commands:
  ingest PATH...  Load .wpilog files, or folders of them (searched recursively)
  sql QUERY       Run a DuckDB SQL query and print one JSON object per row
  update          Replace this executable with the latest release

Options:
  --db FILE        Database file [default: wpilogdb.duckdb]
  -e, --entry GLOB    ingest: only load entries matching GLOB (repeatable)
  -x, --exclude GLOB  ingest: skip entries matching GLOB (repeatable)
  -h, --help       Show this help
  -V, --version    Show the version

Ingest skips logs whose path, size and mtime are unchanged, and reloads changed ones.

Tables:
  logs     id, path, dir, file, event, match_type, match_number, match, fms,
           start, stop, git_sha, size, mtime
           dir is the parent folder name (e.g. 'wcmp_logfiles'), match is like 'Q98' or 'E15',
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
"#;

const VERSION: &str = concat!("wpilogdb ", env!("CARGO_PKG_VERSION"), "\n");

const LOAD_RECORDS: &str = "
INSERT INTO records
SELECT ?, t, name,
    CASE json_type(value) WHEN 'BOOLEAN' THEN value::BOOLEAN::DOUBLE
        WHEN 'BIGINT' THEN value::DOUBLE WHEN 'UBIGINT' THEN value::DOUBLE WHEN 'DOUBLE' THEN value::DOUBLE END,
    CASE json_type(value) WHEN 'VARCHAR' THEN value->>'$' END,
    CASE WHEN json_type(value) IN ('ARRAY', 'OBJECT') THEN value END
FROM read_json({file}, format = 'newline_delimited',
    columns = {t: 'DOUBLE', name: 'VARCHAR', value: 'JSON'})";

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
    Ingest(Vec<PathBuf>, Vec<String>),
    Sql(String),
    Update,
}

fn parse(args: impl IntoIterator<Item = OsString>) -> Result<(Cmd, PathBuf), lexopt::Error> {
    use lexopt::prelude::*;
    let mut p = lexopt::Parser::from_args(args);
    let (mut cmd, mut db) = (None, PathBuf::from("wpilogdb.duckdb"));
    let (mut paths, mut filters, mut query) = (Vec::new(), Vec::new(), None);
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
        Some("ingest") => Cmd::Ingest(paths, filters),
        Some("sql") => Cmd::Sql(query.ok_or("missing QUERY")?),
        Some(_) => Cmd::Update,
        None => return Err("missing command".into()),
    };
    Ok((cmd, db))
}

fn find(path: &Path, out: &mut Vec<PathBuf>) -> io::Result<()> {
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

fn group_by_name(json: &[u8], dest: &Path) -> io::Result<()> {
    let mut groups: HashMap<&[u8], Vec<&[u8]>> = HashMap::new();
    let value = memmem::Finder::new(b",\"value\":");
    let mut start = 0;
    for end in memchr_iter(b'\n', json) {
        let line = &json[start..=end];
        start = end + 1;
        let from = memchr(b',', line).unwrap_or(0);
        let to = value.find(&line[from..]).map_or(line.len(), |i| from + i);
        groups.entry(&line[from..to]).or_default().push(line);
    }
    let mut groups: Vec<_> = groups.into_iter().collect();
    groups.sort_unstable_by_key(|(name, _)| *name);
    let mut out = BufWriter::with_capacity(1 << 20, File::create(dest)?);
    for line in groups.into_iter().flat_map(|(_, lines)| lines) {
        out.write_all(line)?;
    }
    out.flush()
}

fn load(
    db: &Connection,
    log: &Path,
    filters: &[String],
    tmp: &Path,
) -> Result<Option<usize>, String> {
    let path = std::path::absolute(log).map_err(|e| format!("{}: {e}", log.display()))?;
    let meta = fs::metadata(&path).map_err(|e| e.to_string())?;
    let size = meta.len() as i64;
    let mtime = meta
        .modified()
        .ok()
        .and_then(|m| m.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_micros() as i64);
    let shown = path.display().to_string();
    let old: Option<(i32, i64, i64)> = db
        .query_row(
            "SELECT id, size, mtime FROM logs WHERE path = ?",
            [&shown],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .ok();
    if old.is_some_and(|(_, s, m)| s == size && m == mtime) {
        return Ok(None);
    }
    let (info, read) = (tmp.join("info.json"), tmp.join("read.json"));
    let io = |e: io::Error| e.to_string();
    decode(
        "info",
        &path,
        filters,
        &mut BufWriter::new(File::create(&info).map_err(io)?),
    )?;
    let mut json = Vec::new();
    decode("read", &path, filters, &mut json)?;
    group_by_name(&json, &read).map_err(io)?;
    drop(json);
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
        let count = db.execute(&LOAD_RECORDS.replace("{file}", &quoted(&read)), [id])?;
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
                name(path.parent()),
                name(Some(&path)),
                size,
                mtime
            ],
        )?;
        Ok(count)
    })();
    let _ = fs::remove_file(&info);
    let _ = fs::remove_file(&read);
    match result {
        Ok(count) => db.execute_batch("COMMIT").map(|_| Some(count)).map_err(sql),
        Err(e) => {
            let _ = db.execute_batch("ROLLBACK");
            Err(sql(e))
        }
    }
}

fn ingest(db: &Path, paths: &[PathBuf], filters: &[String]) -> Result<bool, String> {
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
                s.spawn(move || work(&conn, logs, next, filters, &tmp))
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
) -> Result<bool, String> {
    fs::create_dir_all(tmp).map_err(|e| e.to_string())?;
    let mut ok = true;
    while let Some(log) = logs.get(next.fetch_add(1, Relaxed)) {
        let started = Instant::now();
        match load(conn, log, filters, tmp) {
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
        Cmd::Ingest(paths, filters) => ingest(&db, &paths, &filters),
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
