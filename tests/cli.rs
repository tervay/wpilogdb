use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};

const S: u64 = 1_000_000;

struct Writer {
    buf: Vec<u8>,
    next: u32,
}

impl Writer {
    fn new() -> Writer {
        let mut buf = b"WPILOG\x00\x01".to_vec();
        buf.extend(lp(b"AdvantageKit"));
        Writer { buf, next: 1 }
    }

    fn append(&mut self, entry: u32, micros: u64, data: &[u8]) {
        self.buf.push(0x7f);
        self.buf.extend(entry.to_le_bytes());
        self.buf.extend((data.len() as u32).to_le_bytes());
        self.buf.extend(micros.to_le_bytes());
        self.buf.extend(data);
    }

    fn start(&mut self, name: &str, ty: &str, metadata: &str) -> u32 {
        let id = self.next;
        self.next += 1;
        let mut d = vec![0];
        d.extend(id.to_le_bytes());
        [name, ty, metadata]
            .iter()
            .for_each(|s| d.extend(lp(s.as_bytes())));
        self.append(0, 0, &d);
        id
    }

    fn series(&mut self, name: &str, ty: &str, points: &[(u64, Vec<u8>)]) {
        let id = self.start(name, ty, "");
        points.iter().for_each(|(t, d)| self.append(id, *t, d));
    }
}

fn lp(s: &[u8]) -> Vec<u8> {
    [&(s.len() as u32).to_le_bytes()[..], s].concat()
}

fn b(v: bool) -> Vec<u8> {
    vec![v as u8]
}

fn i(v: i64) -> Vec<u8> {
    v.to_le_bytes().to_vec()
}

fn d(values: &[f64]) -> Vec<u8> {
    values.iter().flat_map(|v| v.to_le_bytes()).collect()
}

fn match_log(extra: bool) -> Vec<u8> {
    let mut w = Writer::new();
    w.series(
        "/DriverStation/EventName",
        "string",
        &[(S, b"".to_vec()), (2 * S, b"TEST".to_vec())],
    );
    w.series(
        "/DriverStation/MatchType",
        "int64",
        &[(S, i(0)), (2 * S, i(2))],
    );
    w.series(
        "/DriverStation/MatchNumber",
        "int64",
        &[(S, i(0)), (2 * S, i(5))],
    );
    w.series(
        "/DriverStation/FMSAttached",
        "boolean",
        &[(S, b(false)), (2 * S, b(true))],
    );
    w.series("/RealMetadata/GitSHA", "string", &[(S, b"abc123".to_vec())]);
    w.series(
        "/DriverStation/Enabled",
        "boolean",
        &[
            (S, b(false)),
            (10 * S, b(true)),
            (25 * S, b(false)),
            (28 * S, b(true)),
            (100 * S, b(false)),
        ],
    );
    w.series(
        "/DriverStation/Autonomous",
        "boolean",
        &[(S, b(false)), (10 * S, b(true)), (28 * S, b(false))],
    );
    w.series(
        "/SystemStats/BrownedOut",
        "boolean",
        &[
            (S, b(false)),
            (50 * S, b(true)),
            (51 * S, b(false)),
            (70 * S, b(true)),
        ],
    );
    w.series(
        "/Shooter/Current",
        "double",
        &[(20 * S, d(&[30.0])), (40 * S, d(&[55.5]))],
    );
    w.series(
        "/Shooter/Currents",
        "double[]",
        &[(45 * S, d(&[10.0, 80.25]))],
    );
    w.series(
        "/RealOutputs/Commands/Phase",
        "string",
        &[(30 * S, b"Spinup".to_vec()), (60 * S, b"Shoot".to_vec())],
    );
    if extra {
        w.series("/Extra", "double", &[(120 * S, d(&[1.0]))]);
    } else {
        w.series("/Extra", "double", &[]);
    }
    w.buf
}

fn practice_log() -> Vec<u8> {
    let mut w = Writer::new();
    w.series("/Shooter/Current", "double", &[(5 * S, d(&[12.0]))]);
    w.buf
}

fn workspace(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(dir.join("logs/event")).unwrap();
    fs::create_dir_all(dir.join("logs/shop")).unwrap();
    fs::write(dir.join("logs/event/q5.wpilog"), match_log(false)).unwrap();
    fs::write(dir.join("logs/shop/practice.wpilog"), practice_log()).unwrap();
    fs::write(dir.join("logs/shop/notes.txt"), "skip me").unwrap();
    dir
}

fn run(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_wpilogdb"))
        .current_dir(dir)
        .env("TMPDIR", dir)
        // Windows reads its temp folder from TMP/TEMP, not TMPDIR.
        .env("TMP", dir)
        .env("TEMP", dir)
        .args(args)
        .output()
        .unwrap()
}

fn ok(dir: &Path, args: &[&str]) -> (String, String) {
    let out = run(dir, args);
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(out.status.success(), "{stderr}");
    (String::from_utf8(out.stdout).unwrap(), stderr)
}

fn sql(dir: &Path, query: &str) -> Vec<Value> {
    ok(dir, &["sql", query])
        .0
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

#[test]
fn ingest_fills_logs_entries_and_records() {
    let dir = workspace("ingest");
    let (_, stderr) = ok(&dir, &["ingest", "logs"]);
    assert_eq!(stderr.matches("loaded ").count(), 2, "{stderr}");
    assert!(!stderr.contains("notes.txt"));
    let logs = sql(
        &dir,
        "SELECT dir, file, event, match_type, match_number, match, fms, start, git_sha FROM logs ORDER BY file",
    );
    assert_eq!(
        logs,
        [
            json!({"dir": "shop", "file": "practice.wpilog", "event": null, "match_type": "None", "match_number": null, "match": null, "fms": false, "start": 5.0, "git_sha": null}),
            json!({"dir": "event", "file": "q5.wpilog", "event": "TEST", "match_type": "Qualification", "match_number": 5, "match": "Q5", "fms": true, "start": 1.0, "git_sha": "abc123"}),
        ]
    );
    let values = sql(
        &dir,
        "SELECT r.name, r.t, r.num, r.str, r.json FROM records r JOIN logs l ON l.id = r.log
         WHERE l.file = 'q5.wpilog' AND r.name IN ('/Shooter/Currents', '/RealOutputs/Commands/Phase', '/DriverStation/FMSAttached')
         ORDER BY r.name, r.t",
    );
    assert_eq!(
        values,
        [
            json!({"name": "/DriverStation/FMSAttached", "t": 1.0, "num": 0.0, "str": null, "json": null}),
            json!({"name": "/DriverStation/FMSAttached", "t": 2.0, "num": 1.0, "str": null, "json": null}),
            json!({"name": "/RealOutputs/Commands/Phase", "t": 30.0, "num": null, "str": "Spinup", "json": null}),
            json!({"name": "/RealOutputs/Commands/Phase", "t": 60.0, "num": null, "str": "Shoot", "json": null}),
            json!({"name": "/Shooter/Currents", "t": 45.0, "num": null, "str": null, "json": [10.0, 80.25]}),
        ]
    );
    let entries = sql(
        &dir,
        "SELECT e.name, e.type, e.count FROM entries e JOIN logs l ON l.id = e.log
         WHERE e.name GLOB '/Shooter/*' ORDER BY l.path, e.name",
    );
    assert_eq!(
        entries,
        [
            json!({"name": "/Shooter/Current", "type": "double", "count": 2}),
            json!({"name": "/Shooter/Currents", "type": "double[]", "count": 1}),
            json!({"name": "/Shooter/Current", "type": "double", "count": 1}),
        ]
    );
}

#[test]
fn ingest_skips_unchanged_and_reloads_changed() {
    let dir = workspace("reingest");
    ok(&dir, &["ingest", "logs"]);
    let (_, stderr) = ok(&dir, &["ingest", "logs"]);
    assert_eq!(stderr.matches("unchanged ").count(), 2, "{stderr}");
    fs::write(dir.join("logs/event/q5.wpilog"), match_log(true)).unwrap();
    let (_, stderr) = ok(&dir, &["ingest", "logs"]);
    assert_eq!(stderr.matches("loaded ").count(), 1, "{stderr}");
    assert_eq!(
        sql(&dir, "SELECT count(*) AS n FROM logs"),
        [json!({"n": 2})]
    );
    assert_eq!(
        sql(
            &dir,
            "SELECT count(*) AS n FROM records WHERE name = '/Extra'"
        ),
        [json!({"n": 1})]
    );
    assert_eq!(
        sql(
            &dir,
            "SELECT count(*) AS n FROM entries WHERE name = '/Shooter/Currents'"
        ),
        [json!({"n": 1})]
    );
}

#[test]
fn filters_pass_through() {
    let dir = workspace("filters");
    ok(&dir, &["ingest", "logs", "-x", "/Shooter/*"]);
    assert_eq!(
        sql(
            &dir,
            "SELECT count(*) AS n FROM records WHERE name GLOB '/Shooter/*'"
        ),
        [json!({"n": 0})]
    );
    assert_eq!(
        sql(&dir, "SELECT count(*) AS n FROM logs"),
        [json!({"n": 2})]
    );
}

#[test]
fn periods() {
    let dir = workspace("periods");
    ok(&dir, &["ingest", "logs/event/q5.wpilog"]);
    assert_eq!(
        sql(&dir, "SELECT mode, start, stop FROM periods ORDER BY start"),
        [
            json!({"mode": "disabled", "start": 1.0, "stop": 10.0}),
            json!({"mode": "auto", "start": 10.0, "stop": 25.0}),
            json!({"mode": "disabled", "start": 25.0, "stop": 28.0}),
            json!({"mode": "teleop", "start": 28.0, "stop": 100.0}),
            json!({"mode": "disabled", "start": 100.0, "stop": 100.0}),
        ]
    );
}

fn recipe(name: &str) -> String {
    let help = ok(Path::new("."), &["--help"]).0;
    let start = help.find(name).unwrap() + name.len();
    help[start..]
        .lines()
        .skip(1)
        .take_while(|l| l.starts_with("    "))
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn help_recipes_run() {
    let dir = workspace("recipes");
    ok(&dir, &["ingest", "logs"]);
    let peak = recipe("Peak shooter current").replace("'wcmp_logfiles'", "'event'");
    assert_eq!(
        sql(&dir, &peak),
        [
            json!({"event": "TEST", "match": "Q5", "name": "/Shooter/Currents", "peak": 80.25}),
            json!({"event": "TEST", "match": "Q5", "name": "/Shooter/Current", "peak": 55.5}),
        ]
    );
    assert_eq!(
        sql(&dir, &recipe("Every brownout")),
        [
            json!({"event": "TEST", "match": "Q5", "t": 50.0, "name": "/RealOutputs/Commands/Phase", "value": "Spinup"}),
            json!({"event": "TEST", "match": "Q5", "t": 70.0, "name": "/RealOutputs/Commands/Phase", "value": "Shoot"}),
        ]
    );
    assert_eq!(sql(&dir, &recipe("Find signals")).len(), 2);
}

#[test]
fn sql_errors() {
    let dir = workspace("errors");
    let out = run(&dir, &["sql", "SELECT 1"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("run 'wpilogdb ingest' first"));
    ok(&dir, &["ingest", "logs"]);
    let out = run(&dir, &["sql", "SELECT * FROM nope"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("nope"));
}

#[test]
fn bad_log_is_reported_and_others_load() {
    let dir = workspace("bad");
    fs::write(dir.join("logs/event/broken.wpilog"), b"not a log").unwrap();
    let out = run(&dir, &["ingest", "logs"]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success());
    assert!(
        stderr.contains("broken.wpilog") && stderr.contains("not a valid wpilog"),
        "{stderr}"
    );
    assert_eq!(
        sql(&dir, "SELECT count(*) AS n FROM logs"),
        [json!({"n": 2})]
    );
}

/// Many logs at once so parallel workers write together; catches DB poisoning from
/// concurrent DuckDB appends (fatal "Partially optimistically written data").
#[test]
fn ingest_many_logs_without_poisoning_db() {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("many");
    let _ = fs::remove_dir_all(&dir);
    let logs = dir.join("logs");
    fs::create_dir_all(&logs).unwrap();
    let n = 24;
    for i in 0..n {
        fs::write(logs.join(format!("{i}.wpilog")), practice_log()).unwrap();
    }
    let (_, stderr) = ok(&dir, &["ingest", "logs"]);
    assert!(
        !stderr.contains("invalidated") && !stderr.contains("Partially optimistically"),
        "{stderr}"
    );
    assert_eq!(stderr.matches("loaded ").count(), n, "{stderr}");
    assert_eq!(
        sql(&dir, "SELECT count(*) AS n FROM logs"),
        [json!({"n": n})]
    );
}

#[test]
fn ingest_keeps_entry_metadata() {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("metadata");
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let mut w = Writer::new();
    let id = w.start("/Shooter/Current", "double", r#"{"source":"AdvantageKit"}"#);
    w.append(id, 5 * S, &d(&[12.0]));
    fs::write(dir.join("m.wpilog"), w.buf).unwrap();
    ok(&dir, &["ingest", "m.wpilog"]);
    assert_eq!(
        sql(&dir, "SELECT metadata FROM entries"),
        [json!({"metadata": {"source": "AdvantageKit"}})]
    );
}

/// A killed ingest leaves its staging folder behind; the next ingest removes it, but never
/// the folder of an ingest that is still running (which holds its lock file).
#[test]
fn ingest_removes_staging_left_by_killed_run() {
    let dir = workspace("stale-staging");
    let dead = dir.join("wpilogdb-dead");
    fs::create_dir_all(dead.join("0")).unwrap();
    fs::write(dead.join("lock"), "").unwrap();
    fs::write(dead.join("0/7.parquet"), "staged").unwrap();
    let live = dir.join("wpilogdb-live");
    fs::create_dir_all(&live).unwrap();
    let lock = fs::File::create(live.join("lock")).unwrap();
    lock.lock().unwrap();
    ok(&dir, &["ingest", "logs"]);
    assert!(!dead.exists());
    assert!(live.join("lock").exists());
    let left: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with("wpilogdb-"))
        .collect();
    assert_eq!(left, ["wpilogdb-live"]);
}

#[test]
fn usage() {
    let dir = workspace("usage");
    assert!(ok(&dir, &["--help"]).0.contains("Tables:"));
    assert!(ok(&dir, &["--version"]).0.starts_with("wpilogdb "));
    for args in [
        &[][..],
        &["ingest"],
        &["sql"],
        &["bogus"],
        &["sql", "-e", "x"],
    ] {
        assert_eq!(run(&dir, args).status.code(), Some(2), "{args:?}");
    }
}

/// Serves `body` to every request on a local port, like the Logs Worker does; returns the base URL
/// and a request counter.
fn serve(status: &str, headers: &str, body: Vec<u8>) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let hits = Arc::new(AtomicUsize::new(0));
    let (status, headers, counter) = (status.to_string(), headers.to_string(), hits.clone());
    std::thread::spawn(move || {
        for mut conn in listener.incoming().flatten() {
            let mut request = Vec::new();
            let mut byte = [0];
            while !request.ends_with(b"\r\n\r\n") && conn.read(&mut byte).unwrap_or(0) == 1 {
                request.push(byte[0]);
            }
            counter.fetch_add(1, Ordering::SeqCst);
            let head = format!(
                "HTTP/1.1 {status}\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = conn.write_all(head.as_bytes());
            let _ = conn.write_all(&body);
        }
    });
    (url, hits)
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    e.write_all(bytes).unwrap();
    e.finish().unwrap()
}

fn log_url(base: &str) -> String {
    format!("{base}/api/logs/download?key=event/2026test/q5.wpilog.gz")
}

fn cached_downloads(dir: &Path) -> usize {
    fs::read_dir(dir.join("wpilog2json"))
        .into_iter()
        .flatten()
        .count()
}

#[test]
fn ingest_url_loads_plain_and_gzipped() {
    let gz = "Content-Encoding: gzip\r\n";
    for (name, headers, body) in [
        ("url-plain", "", match_log(false)),
        ("url-gz", "", gzip(&match_log(false))),
        ("url-gz-header", gz, gzip(&match_log(false))),
    ] {
        let dir = workspace(name);
        let (base, _) = serve("200 OK", headers, body);
        let url = log_url(&base);
        let (_, stderr) = ok(&dir, &["ingest", &url]);
        assert!(
            stderr.contains(&format!("loaded {url}")),
            "{name}: {stderr}"
        );
        assert_eq!(
            sql(
                &dir,
                "SELECT path, dir, file, event, match, mtime FROM logs"
            ),
            [
                json!({"path": url, "dir": "2026test", "file": "q5.wpilog.gz", "event": "TEST", "match": "Q5", "mtime": null})
            ],
            "{name}"
        );
        assert_eq!(
            sql(
                &dir,
                "SELECT count(*) AS n FROM records WHERE name = '/Shooter/Current'"
            ),
            [json!({"n": 2})],
            "{name}"
        );
        assert_eq!(cached_downloads(&dir), 0, "{name}: cached copy left behind");
    }
}

#[test]
fn ingest_url_skips_known_without_request() {
    let dir = workspace("url-rerun");
    let (base, hits) = serve("200 OK", "", gzip(&match_log(false)));
    let url = log_url(&base);
    ok(&dir, &["ingest", &url]);
    let (_, stderr) = ok(&dir, &["ingest", &url]);
    assert!(stderr.contains(&format!("unchanged {url}")), "{stderr}");
    assert!(!stderr.contains("downloading"), "{stderr}");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    let (_, stderr) = ok(&dir, &["ingest", &url, "--redownload"]);
    assert!(stderr.contains(&format!("loaded {url}")), "{stderr}");
    assert_eq!(hits.load(Ordering::SeqCst), 2);
    assert_eq!(
        sql(&dir, "SELECT count(*) AS n FROM logs"),
        [json!({"n": 1})]
    );
    assert_eq!(
        sql(
            &dir,
            "SELECT count(*) AS n FROM records WHERE name = '/Shooter/Current'"
        ),
        [json!({"n": 2})]
    );
}

#[cfg(unix)]
#[test]
fn ingest_ssh_discovers_new_logs_and_refreshes_known_logs() {
    use std::os::unix::fs::PermissionsExt;

    let dir = workspace("ssh-ingest");
    let remote = dir.join("remote logs");
    let event = remote.join("event's logs");
    fs::create_dir_all(&event).unwrap();
    let existing = event.join("q5.wpilog");
    let added = event.join("practice.wpilog.gz");
    let compressed = event.join("sample.wpilogxz");
    fs::write(&existing, match_log(false)).unwrap();
    fs::write(event.join("notes.txt"), "skip me").unwrap();
    let ssh = dir.join("ssh");
    fs::write(
        &ssh,
        r#"#!/bin/sh
[ "$FAIL_SSH" != 1 ] || exit 255
while [ "$#" -gt 0 ] && [ "$1" != nas ]; do shift; done
[ "$#" -gt 0 ] || exit 2
shift
exec sh -c "$*"
"#,
    )
    .unwrap();
    fs::set_permissions(&ssh, fs::Permissions::from_mode(0o755)).unwrap();
    let path = std::env::join_paths(
        std::iter::once(dir.clone())
            .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap())),
    )
    .unwrap();
    let ingest = |sources: &[&str], fail_ssh: bool| {
        let out = Command::new(env!("CARGO_BIN_EXE_wpilogdb"))
            .current_dir(&dir)
            .env("TMPDIR", &dir)
            .env("PATH", &path)
            .env("FAIL_SSH", if fail_ssh { "1" } else { "0" })
            .arg("ingest")
            .args(sources)
            .output()
            .unwrap();
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(out.status.success(), "{stderr}");
        stderr
    };
    let folder = format!("ssh://nas{}/", remote.display());
    let existing = format!("ssh://nas{}", existing.display());
    let added_source = format!("ssh://nas{}", added.display());
    let compressed_source = format!("ssh://nas{}", compressed.display());
    assert!(ingest(&[&folder], false).contains(&format!("loaded {existing}")));
    assert!(ingest(&[&existing], true).contains(&format!("unchanged {existing}")));

    fs::write(event.join("q5.wpilog"), match_log(true)).unwrap();
    fs::write(&added, gzip(&practice_log())).unwrap();
    fs::write(&compressed, include_bytes!("fixtures/sample.wpilogxz")).unwrap();
    let stderr = ingest(&[&folder, &existing], false);
    assert!(stderr.contains(&format!("unchanged {existing}")));
    assert!(stderr.contains(&format!("loaded {added_source}")));
    assert!(stderr.contains(&format!("loaded {compressed_source}")));
    assert_eq!(
        sql(
            &dir,
            "SELECT count(*) AS n FROM records WHERE name = '/Extra'"
        ),
        [json!({"n": 0})],
    );

    assert!(ingest(&[&existing, "--redownload"], false).contains(&format!("loaded {existing}")));
    assert_eq!(
        sql(&dir, "SELECT path, dir, file FROM logs ORDER BY file"),
        [
            json!({"path": added_source, "dir": "event's logs", "file": "practice.wpilog.gz"}),
            json!({"path": existing, "dir": "event's logs", "file": "q5.wpilog"}),
            json!({"path": compressed_source, "dir": "event's logs", "file": "sample.wpilogxz"}),
        ],
    );
    assert_eq!(
        sql(
            &dir,
            "SELECT count(*) AS n FROM records WHERE name = '/Extra'"
        ),
        [json!({"n": 1})],
    );
    assert_eq!(
        sql(
            &dir,
            "SELECT num FROM records WHERE name = '/speed' ORDER BY t"
        ),
        [json!({"num": 1.25}), json!({"num": 3.5})],
    );
}

#[test]
fn ingest_local_folder_discovers_wpilogxz() {
    let dir = workspace("xz-ingest");
    fs::write(
        dir.join("logs/event/sample.WPILOGXZ"),
        include_bytes!("fixtures/sample.wpilogxz"),
    )
    .unwrap();
    ok(&dir, &["ingest", "logs"]);
    assert_eq!(
        sql(
            &dir,
            "SELECT file, num FROM records JOIN logs ON records.log = logs.id WHERE name = '/speed' ORDER BY t",
        ),
        [
            json!({"file": "sample.WPILOGXZ", "num": 1.25}),
            json!({"file": "sample.WPILOGXZ", "num": 3.5}),
        ],
    );
}

#[test]
fn ingest_url_404_reported_others_load() {
    let dir = workspace("url-404");
    let (missing, _) = serve("404 Not Found", "", b"nope".to_vec());
    let missing = format!("{missing}/api/logs/download?key=gone.wpilog");
    let (base, _) = serve("200 OK", "", match_log(false));
    let url = log_url(&base);
    let out = run(&dir, &["ingest", "logs", &missing, &url]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{stderr}");
    assert!(stderr.contains(&format!("error: {missing}")), "{stderr}");
    assert!(stderr.contains(&format!("loaded {url}")), "{stderr}");
    assert_eq!(
        sql(&dir, "SELECT count(*) AS n FROM logs"),
        [json!({"n": 3})]
    );
    assert_eq!(cached_downloads(&dir), 0);
}
