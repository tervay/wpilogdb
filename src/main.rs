use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Instant, UNIX_EPOCH};

use arrow::array::{ArrayRef, Float64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use duckdb::{AccessMode, Config, Connection, params};
use indicatif::{ProgressBar, ProgressStyle};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use wpilog2json::Datum;

const SCHEMA: &str = include_str!("schema.sql");
const INGEST_WORKERS: usize = 12;

const HELP: &str = r#"Query many WPILib logs at once with SQL (DuckDB).

Usage: wpilogdb <COMMAND> [OPTIONS]

Commands:
  ingest PATH...  Load local or SSH files and folders, or HTTP URLs of logs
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
Folder searches include .wpilog and .wpilogxz files.
SSH folders (ssh://HOST/absolute/path) also include .wpilog.gz files.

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
    fms, ?7, ?8, git_sha, ?5, ?6
FROM (
    SELECT
        arg_max(str, t) FILTER (name IN ('/DriverStation/EventName', 'NT:/FMSInfo/EventName') AND str <> '') AS event,
        CASE arg_max(num, t) FILTER (name IN ('/DriverStation/MatchType', 'NT:/FMSInfo/MatchType') AND num > 0)
            WHEN 1 THEN 'Practice' WHEN 2 THEN 'Qualification' WHEN 3 THEN 'Elimination' ELSE 'None' END AS match_type,
        arg_max(num, t) FILTER (name IN ('/DriverStation/MatchNumber', 'NT:/FMSInfo/MatchNumber') AND num > 0)::INTEGER AS match_number,
        coalesce(max(num) FILTER (name = '/DriverStation/FMSAttached'), 0) = 1 AS fms,
        arg_max(str, t) FILTER (name = '/RealMetadata/GitSHA') AS git_sha
    FROM records WHERE log = ?1
)";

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
    if !path.is_dir() {
        out.push(path.to_path_buf());
        return Ok(());
    }
    let mut children: Vec<PathBuf> = fs::read_dir(path)?
        .map(|e| e.map(|e| e.path()))
        .collect::<io::Result<_>>()?;
    children.sort();
    for child in children {
        let wpilog = child.extension().is_some_and(|e| {
            e.eq_ignore_ascii_case("wpilog") || e.eq_ignore_ascii_case("wpilogxz")
        });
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

struct Group {
    name: String,
    rows: Vec<(f64, Cell)>,
}

#[derive(Default)]
struct Records {
    groups: Vec<Group>,
    text: String,
}

/// Decoded log ready for a single writer to bulk-load via read_parquet.
struct Staged {
    parquet: PathBuf,
    /// `wpilog2json info` output, the only source of entry metadata.
    info: PathBuf,
    shown: String,
    size: i64,
    mtime: Option<i64>,
    old_id: Option<i32>,
    start: Option<f64>,
    end: Option<f64>,
    count: usize,
    started: Instant,
}

enum StageResult {
    Staged(Staged),
    Unchanged(String),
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
                    out.groups.push(Group {
                        name: r.name.to_string(),
                        rows: Vec::new(),
                    });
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
            out.groups[slots[r.index]]
                .rows
                .push((r.t as f64 / 1e6, cell));
        })?;
        out.groups.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }

    fn start_end(&self) -> (Option<f64>, Option<f64>) {
        let mut start = None;
        let mut end = None;
        for g in &self.groups {
            if let (Some((first, _)), Some((last, _))) = (g.rows.first(), g.rows.last()) {
                start = Some(start.map_or(*first, |s: f64| s.min(*first)));
                end = Some(end.map_or(*last, |e: f64| e.max(*last)));
            }
        }
        (start, end)
    }

    fn write_parquet(&self, path: &Path) -> Result<usize, String> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("t", DataType::Float64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("num", DataType::Float64, true),
            Field::new("str", DataType::Utf8, true),
            Field::new("json", DataType::Utf8, true),
        ]));
        // Temp sidecars: skip compression so workers spend CPU on decode, not snappy.
        let props = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .build();
        let file = File::create(path).map_err(|e| e.to_string())?;
        let mut writer = ArrowWriter::try_new(file, schema, Some(props))
            .map_err(|e| format!("parquet: {e}"))?;
        let mut t = Vec::new();
        let mut names: Vec<&str> = Vec::new();
        let mut num = Vec::new();
        let mut strs: Vec<Option<&str>> = Vec::new();
        let mut json: Vec<Option<&str>> = Vec::new();
        let mut total = 0;
        let flush = |writer: &mut ArrowWriter<File>,
                     t: &mut Vec<f64>,
                     names: &mut Vec<&str>,
                     num: &mut Vec<Option<f64>>,
                     strs: &mut Vec<Option<&str>>,
                     json: &mut Vec<Option<&str>>|
         -> Result<(), String> {
            if t.is_empty() {
                return Ok(());
            }
            let batch = RecordBatch::try_from_iter([
                ("t", Arc::new(Float64Array::from_iter_values(t.drain(..))) as ArrayRef),
                ("name", Arc::new(StringArray::from(std::mem::take(names))) as ArrayRef),
                ("num", Arc::new(Float64Array::from(std::mem::take(num))) as ArrayRef),
                ("str", Arc::new(StringArray::from(std::mem::take(strs))) as ArrayRef),
                ("json", Arc::new(StringArray::from(std::mem::take(json))) as ArrayRef),
            ])
            .map_err(|e| format!("arrow batch: {e}"))?;
            writer
                .write(&batch)
                .map_err(|e| format!("parquet write: {e}"))
        };
        for g in &self.groups {
            for &(ts, ref cell) in &g.rows {
                t.push(ts);
                names.push(g.name.as_str());
                match cell {
                    Cell::Num(n) => {
                        num.push(Some(*n));
                        strs.push(None);
                        json.push(None);
                    }
                    Cell::Str(r) => {
                        num.push(None);
                        strs.push(Some(&self.text[r.clone()]));
                        json.push(None);
                    }
                    Cell::Json(r) => {
                        num.push(None);
                        strs.push(None);
                        json.push(Some(&self.text[r.clone()]));
                    }
                    Cell::Null => {
                        num.push(None);
                        strs.push(None);
                        json.push(None);
                    }
                }
                total += 1;
                if t.len() == 1 << 16 {
                    flush(
                        &mut writer, &mut t, &mut names, &mut num, &mut strs, &mut json,
                    )?;
                }
            }
        }
        flush(
            &mut writer, &mut t, &mut names, &mut num, &mut strs, &mut json,
        )?;
        writer.close().map_err(|e| format!("parquet close: {e}"))?;
        Ok(total)
    }
}

fn known_url(db: &Connection, url: &str) -> bool {
    db.query_row("SELECT 1 FROM logs WHERE path = ?", [url], |_| Ok(()))
        .is_ok()
}

fn stage(
    db: &Connection,
    log: &Path,
    filters: &[String],
    tmp: &Path,
    seq: usize,
    redownload: bool,
) -> Result<Option<Staged>, String> {
    let started = Instant::now();
    let Some(url) = url(log) else {
        let path = std::path::absolute(log).map_err(|e| format!("{}: {e}", log.display()))?;
        let meta = fs::metadata(&path).map_err(|e| e.to_string())?;
        let mtime = meta
            .modified()
            .ok()
            .and_then(|m| m.duration_since(UNIX_EPOCH).ok())
            .map_or(0, |d| d.as_micros() as i64);
        let shown = path.display().to_string();
        return stage_file(
            db,
            &path,
            shown,
            meta.len() as i64,
            Some(mtime),
            filters,
            tmp,
            seq,
            started,
        );
    };
    if !redownload && known_url(db, url) {
        return Ok(None);
    }
    let file = if url.starts_with("ssh://") {
        let file = tmp.join(format!("{seq}.wpilog"));
        wpilog2json::remote::download_ssh(url, &file)?;
        file
    } else {
        wpilog2json::remote::fetch(url, redownload)?
    };
    let result = (|| {
        let size = fs::metadata(&file).map_err(|e| e.to_string())?.len() as i64;
        stage_file(
            db,
            &file,
            url.to_string(),
            size,
            None,
            filters,
            tmp,
            seq,
            started,
        )
    })();
    // Each download is a whole decompressed log, so keeping them would fill the temp folder.
    let _ = fs::remove_file(&file);
    result
}

/// Decodes the log at `path` under the name `shown` into a Parquet sidecar, unless an older
/// row with that name already has the same size and mtime.
fn stage_file(
    db: &Connection,
    path: &Path,
    shown: String,
    size: i64,
    mtime: Option<i64>,
    filters: &[String],
    tmp: &Path,
    seq: usize,
    started: Instant,
) -> Result<Option<Staged>, String> {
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
    let info = tmp.join(format!("{seq}.json"));
    decode(
        "info",
        path,
        filters,
        &mut BufWriter::new(File::create(&info).map_err(|e| e.to_string())?),
    )?;
    let records = Records::decode(path, filters)?;
    let (start, end) = records.start_end();
    let parquet = tmp.join(format!("{seq}.parquet"));
    let count = records.write_parquet(&parquet)?;
    Ok(Some(Staged {
        parquet,
        info,
        shown,
        size,
        mtime,
        old_id: old.map(|(id, ..)| id),
        start,
        end,
        count,
        started,
    }))
}

fn import(db: &Connection, staged: Staged) -> Result<usize, String> {
    let sql = |e: duckdb::Error| e.to_string();
    db.execute_batch("BEGIN").map_err(sql)?;
    let result = (|| {
        if let Some(id) = staged.old_id {
            for table in ["records", "entries"] {
                db.execute(&format!("DELETE FROM {table} WHERE log = ?"), [id])?;
            }
            db.execute("DELETE FROM logs WHERE id = ?", [id])?;
        }
        let id: i32 = db.query_row("SELECT nextval('log_ids')", [], |r| r.get(0))?;
        db.execute(
            &format!(
                "INSERT INTO records SELECT ?, t, name, num, str, json FROM read_parquet({})",
                quoted(&staged.parquet)
            ),
            [id],
        )?;
        db.execute(&LOAD_ENTRIES.replace("{file}", &quoted(&staged.info)), [id])?;
        let name = |p: Option<&Path>| {
            p.map(|p| {
                p.file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .into_owned()
            })
        };
        let (dir, file) = if let Some(ssh) = staged.shown.strip_prefix("ssh://") {
            let mut segments = ssh.split_once('/').map_or("", |(_, path)| path).rsplit('/');
            let file = segments.next().map(str::to_owned);
            let dir = segments.next().map(str::to_owned);
            (dir, file)
        } else {
            let path = Path::new(&staged.shown);
            (name(path.parent()), name(Some(path)))
        };
        db.execute(
            LOAD_LOG,
            params![
                id,
                staged.shown,
                dir,
                file,
                staged.size,
                staged.mtime,
                staged.start,
                staged.end,
            ],
        )?;
        Ok(staged.count)
    })();
    let _ = fs::remove_file(&staged.parquet);
    let _ = fs::remove_file(&staged.info);
    match result {
        Ok(count) => db.execute_batch("COMMIT").map(|_| count).map_err(sql),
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
    let conn = Connection::open(db).map_err(|e| e.to_string())?;
    conn.execute_batch(SCHEMA).map_err(|e| e.to_string())?;
    let mut logs = Vec::new();
    let mut discovery_ok = true;
    for path in paths {
        match url(path) {
            Some(url)
                if url.starts_with("ssh://")
                    && (redownload || url.ends_with('/') || !known_url(&conn, url)) =>
            {
                match wpilog2json::remote::ssh_logs(url) {
                    Ok(found) => logs.extend(found.into_iter().map(PathBuf::from)),
                    Err(e) => {
                        eprintln!("error: {e}");
                        discovery_ok = false;
                    }
                }
            }
            Some(_) => logs.push(path.to_path_buf()),
            None => find(path, &mut logs).map_err(|e| format!("{}: {e}", path.display()))?,
        }
    }
    let mut seen = HashSet::new();
    logs.retain(|path| url(path).is_none() || seen.insert(path.clone()));
    // Bulk load does not need row order; skipping it speeds up INSERT FROM read_parquet.
    conn.execute_batch("SET preserve_insertion_order=false; SET threads TO 8")
        .map_err(|e| e.to_string())?;
    let readers = (0..INGEST_WORKERS)
        .map(|_| conn.try_clone())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    remove_dead_staging();
    let tmp = std::env::temp_dir().join(format!("wpilogdb-{}", std::process::id()));
    fs::create_dir_all(&tmp).map_err(|e| format!("{}: {e}", tmp.display()))?;
    // Held until the end of ingest; the OS drops it if the process dies, which marks the folder as
    // safe for a later ingest to delete.
    let lock = File::create(tmp.join("lock")).map_err(|e| e.to_string())?;
    lock.lock().map_err(|e| e.to_string())?;
    let bar = ProgressBar::new(logs.len() as u64);
    bar.set_style(
        ProgressStyle::with_template("{bar:40} {pos}/{len} [{elapsed_precise}] {msg}")
            .unwrap()
            .progress_chars("=>-"),
    );
    // Bounded so workers wait instead of piling staged files into the temp folder (often RAM) faster
    // than the one writer imports them.
    let (tx, rx) = mpsc::sync_channel::<Result<StageResult, String>>(1);
    let (logs_ref, next) = (&logs, &AtomicUsize::new(0));
    let ok = thread::scope(|s| {
        for (i, reader) in readers.into_iter().enumerate() {
            let tmp = tmp.join(i.to_string());
            let tx = tx.clone();
            let bar = bar.clone();
            s.spawn(move || {
                if let Err(e) = fs::create_dir_all(&tmp) {
                    let _ = tx.send(Err(e.to_string()));
                    return;
                }
                loop {
                    // Index is unique across workers; reuse it so Parquet sidecars never collide.
                    let seq = next.fetch_add(1, Relaxed);
                    let Some(log) = logs_ref.get(seq) else { break };
                    bar.set_message(log.display().to_string());
                    let msg = match stage(&reader, log, filters, &tmp, seq, redownload) {
                        Ok(Some(staged)) => Ok(StageResult::Staged(staged)),
                        Ok(None) => Ok(StageResult::Unchanged(log.display().to_string())),
                        Err(e) => Err(format!("{}: {e}", log.display())),
                    };
                    if tx.send(msg).is_err() {
                        return;
                    }
                }
            });
        }
        drop(tx);
        // One writer: DuckDB can fatal on concurrent appender/optimistic writes.
        let mut ok = discovery_ok;
        for msg in rx {
            match msg {
                Ok(StageResult::Staged(staged)) => {
                    let shown = staged.shown.clone();
                    let started = staged.started;
                    match import(&conn, staged) {
                        Ok(n) => bar.suspend(|| {
                            eprintln!(
                                "loaded {shown} ({n} records, {:.1}s)",
                                started.elapsed().as_secs_f64()
                            )
                        }),
                        Err(e) => {
                            ok = false;
                            bar.suspend(|| eprintln!("error: {shown}: {e}"));
                        }
                    }
                }
                Ok(StageResult::Unchanged(shown)) => {
                    bar.suspend(|| eprintln!("unchanged {shown}"))
                }
                Err(e) => {
                    ok = false;
                    bar.suspend(|| eprintln!("error: {e}"));
                }
            }
            bar.inc(1);
        }
        ok
    });
    bar.finish_and_clear();
    drop(lock);
    let _ = fs::remove_dir_all(&tmp);
    Ok(ok)
}

/// Deletes staging folders that ingests killed mid-run left in the temp folder. A folder whose
/// lock file is not locked has no live owner; one without a lock file may belong to a running
/// ingest from before the lock existed, so it is kept.
fn remove_dead_staging() {
    let Ok(dir) = fs::read_dir(std::env::temp_dir()) else {
        return;
    };
    for entry in dir.flatten() {
        if !entry.file_name().to_string_lossy().starts_with("wpilogdb-") {
            continue;
        }
        let path = entry.path();
        let Ok(lock) = File::open(path.join("lock")) else {
            continue;
        };
        if lock.try_lock().is_ok() {
            drop(lock);
            let _ = fs::remove_dir_all(&path);
        }
    }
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
