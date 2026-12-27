//! What `benches/cost_per_million.rs` measures with: the graph, the three
//! workloads and their right answers, a load generator, and the rules for when
//! a dollar figure may be quoted (COST-02, #1714). `tests/cost_per_million.rs`
//! runs all of it, small, against a real server.

use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};

use samyama::graph::{EdgeType, GraphStore, Label, PropertyValue};

// ------------------------------------------------------------------- price

/// What an hour of the host costs, and where that came from.
///
/// All four go together. A price with no source cannot be checked, and one
/// with no date is wrong as soon as the provider changes it.
#[derive(Debug, Clone, PartialEq)]
pub struct Price {
    pub instance: String,
    pub dollars_per_hour: f64,
    pub source: String,
    pub date: String,
}

impl Price {
    /// The price from its four options: none of them, or all of them.
    pub fn from_options(
        instance: Option<&str>,
        dollars_per_hour: Option<&str>,
        source: Option<&str>,
        date: Option<&str>,
    ) -> Result<Option<Price>, String> {
        let given = [instance, dollars_per_hour, source, date];
        if given.iter().all(Option::is_none) {
            return Ok(None);
        }
        let [Some(instance), Some(dollars), Some(source), Some(date)] = given else {
            return Err("--instance, --price-per-hour, --price-source and --price-date go together".into());
        };
        let dollars_per_hour = dollars
            .parse::<f64>()
            .ok()
            .filter(|d| d.is_finite() && *d > 0.0)
            .ok_or(format!("--price-per-hour: `{dollars}` is not a positive number"))?;
        if !source.starts_with("https://") {
            return Err(format!("--price-source: `{source}` is not an https:// link to the price"));
        }
        if chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").is_err() {
            return Err(format!("--price-date: `{date}` is not a date as YYYY-MM-DD"));
        }
        Ok(Some(Price { instance: instance.into(), dollars_per_hour, source: source.into(), date: date.into() }))
    }
}

/// An error when the host says it is a different EC2 instance than the one
/// priced. `vendor` and `product` are the machine's own DMI strings; on EC2
/// the product name is the instance type. Any other host cannot be checked.
pub fn check_instance(price: &Price, vendor: &str, product: &str) -> Result<(), String> {
    if vendor.trim() == "Amazon EC2" && !price.instance.split_whitespace().any(|w| w == product.trim()) {
        return Err(format!("--instance says `{}`, but this host is a {}", price.instance, product.trim()));
    }
    Ok(())
}

/// Dollars of host time to answer a million queries at `qps`.
pub fn dollars_per_million(qps: f64, dollars_per_hour: f64) -> f64 {
    if qps > 0.0 {
        1e6 / qps / 3600.0 * dollars_per_hour
    } else {
        f64::INFINITY
    }
}

// ------------------------------------------------------------------- graph

const CITIES: [&str; 12] = [
    "Hyderabad", "Khammam", "Nalgonda", "Warangal", "Chennai", "Pune", "Delhi", "Mumbai", "Kochi", "Jaipur",
    "Bhopal", "Surat",
];

/// People and who they know, as plain arrays: the source of both the graph the
/// server holds and the answers it is checked against, so neither comes from
/// the engine being measured.
pub struct People {
    pub ages: Vec<i64>,
    pub cities: Vec<usize>,
    /// Distinct, and never the person themselves.
    pub knows: Vec<Vec<usize>>,
}

/// SplitMix64: the same graph for the same size, on any machine.
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

impl People {
    /// `n` people who each know 1 to 19 others, 10 on average. Half of the
    /// people known are drawn towards the low numbers, so some are known by
    /// very many.
    pub fn new(n: usize) -> People {
        let mut rng = Rng(1714);
        let mut people = People { ages: Vec::new(), cities: Vec::new(), knows: Vec::new() };
        for person in 0..n {
            people.ages.push(18 + rng.below(70) as i64);
            people.cities.push(rng.below(CITIES.len()));
            let mut knows = Vec::new();
            for _ in 0..1 + rng.below(19) {
                let to = if rng.below(2) == 0 { rng.below(n) } else { rng.below(n) * rng.below(n) / n };
                if to != person && !knows.contains(&to) {
                    knows.push(to);
                }
            }
            people.knows.push(knows);
        }
        people
    }

    pub fn len(&self) -> usize {
        self.ages.len()
    }

    pub fn edges(&self) -> usize {
        self.knows.iter().map(Vec::len).sum()
    }

    /// The graph as a snapshot a server can import.
    pub fn snapshot(&self) -> Result<Vec<u8>, String> {
        let mut store = GraphStore::new();
        let ids: Vec<_> = (0..self.len()).map(|_| store.create_node_with_labels([Label::new("Person")])).collect();
        for (i, &id) in ids.iter().enumerate() {
            for (key, value) in [
                ("uid", PropertyValue::Integer(i as i64)),
                ("name", PropertyValue::String(name(i))),
                ("age", PropertyValue::Integer(self.ages[i])),
                ("city", PropertyValue::String(CITIES[self.cities[i]].into())),
            ] {
                store.set_node_property("default", id, key, value).map_err(|e| e.to_string())?;
            }
        }
        for (from, knows) in self.knows.iter().enumerate() {
            for &to in knows {
                store.create_edge(ids[from], ids[to], EdgeType::new("KNOWS")).map_err(|e| e.to_string())?;
            }
        }
        let mut out = Vec::new();
        samyama::snapshot::export_tenant(&store, &mut out).map_err(|e| e.to_string())?;
        Ok(out)
    }

    /// The people three KNOWS from `a`, no single KNOWS used twice.
    fn three_hops(&self, a: usize) -> HashSet<usize> {
        let mut found: HashSet<usize> = HashSet::new();
        for &b in &self.knows[a] {
            for &c in &self.knows[b] {
                // From `a` again, its KNOWS to `b` is spent.
                found.extend(self.knows[c].iter().copied().filter(|&d| !(c == a && d == b)));
            }
        }
        found
    }

    /// [`Profile::Aggregation`]'s answer, over only the people three KNOWS from `a`.
    pub fn cities_three_hops_away(&self, a: usize) -> Vec<Vec<Value>> {
        self.city_rows(self.three_hops(a).into_iter())
    }

    /// People and their average age for each city, over the people given.
    fn city_rows(&self, who: impl Iterator<Item = usize>) -> Vec<Vec<Value>> {
        let mut by_city: BTreeMap<&str, (i64, i64)> = BTreeMap::new();
        for person in who {
            let row = by_city.entry(CITIES[self.cities[person]]).or_default();
            *row = (row.0 + 1, row.1 + self.ages[person]);
        }
        by_city.into_iter().map(|(c, (n, sum))| vec![json!(c), json!(n), json!(sum as f64 / n as f64)]).collect()
    }
}

fn name(i: usize) -> String {
    format!("Person {i}")
}

// --------------------------------------------------------------- workloads

/// The three workloads COST-02 names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Profile {
    PointRead,
    ThreeHop,
    Aggregation,
}

impl Profile {
    pub const ALL: [Profile; 3] = [Profile::PointRead, Profile::ThreeHop, Profile::Aggregation];

    pub fn name(self) -> &'static str {
        match self {
            Profile::PointRead => "point read",
            Profile::ThreeHop => "3-hop traversal",
            Profile::Aggregation => "analytical aggregation",
        }
    }

    pub fn cypher(self) -> &'static str {
        match self {
            Profile::PointRead => "MATCH (p:Person {uid: $uid}) RETURN p.name AS name, p.age AS age, p.city AS city",
            Profile::ThreeHop => {
                "MATCH (p:Person {uid: $uid})-[:KNOWS]->()-[:KNOWS]->()-[:KNOWS]->(f) RETURN count(DISTINCT f) AS people"
            }
            Profile::Aggregation => {
                "MATCH (p:Person) RETURN p.city AS city, count(*) AS people, avg(p.age) AS age ORDER BY city"
            }
        }
    }

    /// The rows the server has to return, worked out without it.
    pub fn answer(self, people: &People, uid: usize) -> Vec<Vec<Value>> {
        match self {
            Profile::PointRead => {
                vec![vec![json!(name(uid)), json!(people.ages[uid]), json!(CITIES[people.cities[uid]])]]
            }
            Profile::ThreeHop => vec![vec![json!(people.three_hops(uid).len())]],
            Profile::Aggregation => people.city_rows(0..people.len()),
        }
    }
}

/// One request, ready to send, and how the reply to it must begin.
pub struct Request {
    http: Vec<u8>,
    /// Everything before `stats`, the last field, which holds the time the
    /// statement took and so is never the same twice. The rows, the plan and
    /// whether the result cache answered all come before it.
    reply: Vec<u8>,
}

/// Where the part of a reply that changes from one run to the next begins.
const STATS: &[u8] = b",\"stats\":{";

/// `count` requests of `profile` for people spread over the graph, each sent
/// once and its rows checked against the right answer. The reply to a repeat
/// must then begin with the same bytes, which costs the load generator next to nothing
/// to check.
pub fn prepare(server: &Server, people: &People, profile: Profile, count: usize) -> Result<Vec<Request>, String> {
    let mut rng = Rng(7);
    let mut connection = Connection::open(server.http_port)?;
    let mut requests = Vec::new();
    for _ in 0..if profile == Profile::Aggregation { 1 } else { count } {
        let uid = rng.below(people.len());
        let asked = (profile != Profile::Aggregation).then_some(uid);
        let request = check(&mut connection, profile.cypher(), asked, &profile.answer(people, uid));
        requests.push(request.map_err(|e| format!("{} for uid {uid}: {e}", profile.name()))?);
    }
    Ok(requests)
}

/// Send `cypher` once and check that it returns the rows `want`.
pub fn check(
    connection: &mut Connection,
    cypher: &str,
    uid: Option<usize>,
    want: &[Vec<Value>],
) -> Result<Request, String> {
    // `cache: false`: a cached reply would price the cache, not the engine.
    let mut body = json!({ "query": cypher, "cache": false });
    if let Some(uid) = uid {
        body["params"] = json!({ "uid": uid });
    }
    let http = post("/api/query", "application/json", body.to_string().as_bytes());
    let (status, reply) = connection.send(&http)?;
    let text = String::from_utf8_lossy(&reply);
    let parsed: Value = serde_json::from_slice(&reply).map_err(|_| format!("HTTP {status}: {text}"))?;
    if status != 200 || !same_rows(&parsed["records"], want) {
        return Err(format!("HTTP {status}, wanted {want:?}, got {text}"));
    }
    if parsed["cached"] != json!(false) {
        return Err("the reply came from the result cache".into());
    }
    let fixed = reply.windows(STATS.len()).rposition(|w| w == STATS).ok_or("a reply without `stats`")?;
    Ok(Request { http, reply: reply[..fixed].to_vec() })
}

/// Equal rows, numbers to within rounding: an average may be summed in any order.
fn same_rows(got: &Value, want: &[Vec<Value>]) -> bool {
    let same = |g: &Value, w: &Value| match (g.as_f64(), w.as_f64()) {
        (Some(g), Some(w)) => (g - w).abs() <= 1e-9 * w.abs().max(1.0),
        _ => g == w,
    };
    got.as_array().is_some_and(|rows| {
        rows.len() == want.len()
            && rows.iter().zip(want).all(|(row, w)| {
                row.as_array().is_some_and(|r| r.len() == w.len() && r.iter().zip(w).all(|(a, b)| same(a, b)))
            })
    })
}

// -------------------------------------------------------------------- load

/// What a stretch of load did.
#[derive(Debug, Clone, PartialEq)]
pub struct Load {
    pub clients: usize,
    pub seconds: f64,
    pub answered: usize,
    /// Replies that were not the right one, and connections that broke.
    pub failed: usize,
    /// Answers in each equal slice of the run, in order.
    pub slices: Vec<usize>,
    /// Milliseconds, slowest of each worker's sample merged and sorted.
    pub latencies_ms: Vec<f64>,
}

impl Request {
    /// Send it again: whether the right reply came back, or the connection's error.
    pub fn repeat(&self, connection: &mut Connection) -> Result<bool, String> {
        let (status, reply) = connection.send(&self.http)?;
        Ok(status == 200 && reply.starts_with(&self.reply))
    }
}

impl Load {
    pub fn qps(&self) -> f64 {
        self.answered as f64 / self.seconds
    }

    /// The `q`-quantile of the latencies, nearest rank.
    pub fn latency(&self, q: f64) -> Option<f64> {
        let rank = (q * self.latencies_ms.len() as f64).ceil() as usize;
        self.latencies_ms.get(rank.max(1) - 1).copied()
    }

    /// Throughput in the last third of the run over that in the first. Well
    /// below 1 means the server was slowing down, and the average is a rate it
    /// could not have kept.
    pub fn held(&self) -> f64 {
        let third = self.slices.len() / 3;
        let sum = |s: &[usize]| s.iter().sum::<usize>() as f64;
        if third == 0 || sum(&self.slices[..third]) == 0.0 {
            return 0.0;
        }
        sum(&self.slices[self.slices.len() - third..]) / sum(&self.slices[..third])
    }

    /// Why this load is not a sustained rate, if it is not.
    pub fn problem(&self) -> Option<String> {
        if self.failed > 0 {
            Some(format!("{} wrong or missing replies", self.failed))
        } else if self.answered == 0 {
            Some("nothing was answered".into())
        } else if self.held() < SUSTAINED {
            Some(format!("the last third ran at {:.0}% of the first", 100.0 * self.held()))
        } else {
            None
        }
    }
}

/// The least [`Load::held`] of a run that kept its pace.
pub const SUSTAINED: f64 = 0.9;

/// Slices a run is cut into, to see whether it slowed down.
const SLICES: usize = 30;

/// `clients` connections, each sending its next request once it has the reply
/// to the last, for `duration`.
pub fn drive(server: &Server, requests: &[Request], clients: usize, duration: Duration) -> Load {
    let next = AtomicUsize::new(0);
    let stop = AtomicBool::new(false);
    let started = Instant::now();
    let slice = duration / SLICES as u32;
    let workers: Vec<(usize, Vec<usize>, Vec<f64>)> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..clients)
            .map(|_| {
                scope.spawn(|| {
                    let (mut failed, mut slices, mut latencies) = (0, vec![0usize; SLICES], Vec::new());
                    let Ok(mut connection) = Connection::open(server.http_port) else {
                        return (1, slices, latencies);
                    };
                    while !stop.load(Relaxed) {
                        let request = &requests[next.fetch_add(1, Relaxed) % requests.len()];
                        let sent = Instant::now();
                        let right = match request.repeat(&mut connection) {
                            Ok(right) => right,
                            Err(_) => {
                                failed += 1;
                                break;
                            }
                        };
                        let done = started.elapsed();
                        if done >= duration {
                            // Finished after the clock: not counted, or the
                            // rate would be of a longer run than reported.
                            stop.store(true, Relaxed);
                        } else if right {
                            slices[((done.as_secs_f64() / slice.as_secs_f64()) as usize).min(SLICES - 1)] += 1;
                            latencies.push(sent.elapsed().as_secs_f64() * 1e3);
                        } else {
                            failed += 1;
                        }
                    }
                    (failed, slices, latencies)
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap_or((1, vec![0; SLICES], Vec::new()))).collect()
    });
    let mut load = Load {
        clients,
        seconds: duration.as_secs_f64(),
        answered: 0,
        failed: 0,
        slices: vec![0; SLICES],
        latencies_ms: Vec::new(),
    };
    for (failed, slices, latencies) in workers {
        load.failed += failed;
        load.answered += latencies.len();
        load.latencies_ms.extend(latencies);
        for (total, s) in load.slices.iter_mut().zip(slices) {
            *total += s;
        }
    }
    load.latencies_ms.sort_unstable_by(f64::total_cmp);
    load
}

/// How near the best rate counts as reaching it.
const NEAR_BEST: f64 = 0.95;

/// The fewest clients that got within 5% of the most the server gave. More
/// would only queue: past that point doubling them doubles the wait.
pub fn busiest(loads: &[Load]) -> Option<usize> {
    let clean = || loads.iter().filter(|l| l.failed == 0 && l.answered > 0);
    let best = clean().map(Load::qps).fold(0.0, f64::max);
    clean().filter(|l| l.qps() >= NEAR_BEST * best).map(|l| l.clients).min()
}

// ------------------------------------------------------------------ server

/// A `samyama` server on this machine, stopped when dropped.
pub struct Server {
    child: Child,
    pub http_port: u16,
    log: std::path::PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> Result<u16, String> {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .map(|a| a.port())
        .map_err(|e| format!("no free port: {e}"))
}

impl Server {
    /// Start `binary` in `dir` with nothing persisted, import `snapshot`, and
    /// index the key the queries look people up by.
    pub fn start(binary: &Path, dir: &Path, snapshot: &[u8]) -> Result<Server, String> {
        let mut server = Server::launch(binary, dir, &["--ephemeral"])?;
        server.ready(Duration::from_secs(120))?;
        server.import(snapshot)?;
        server.query("CREATE INDEX ON :Person(uid)")?;
        Ok(server)
    }

    /// Start `binary` in `dir` on free ports, without waiting for it.
    pub fn launch(binary: &Path, dir: &Path, options: &[&str]) -> Result<Server, String> {
        let http_port = free_port()?;
        let log = dir.join("server.log");
        let out = std::fs::File::create(&log).map_err(|e| format!("{}: {e}", log.display()))?;
        let mut command = Command::new(binary);
        command
            .args(options)
            .args(["--port", &free_port()?.to_string(), "--http-port", &http_port.to_string()])
            .current_dir(dir)
            .stdin(Stdio::null())
            .stdout(out.try_clone().map_err(|e| e.to_string())?)
            .stderr(out);
        // The host's own settings must not reach the server being measured.
        for (key, _) in std::env::vars_os() {
            let k = key.to_string_lossy();
            if ["SAMYAMA_", "EMBED_", "NLQ_", "OTEL_"].iter().any(|p| k.starts_with(p)) {
                command.env_remove(&key);
            }
        }
        let child = command.spawn().map_err(|e| format!("{}: {e}", binary.display()))?;
        Ok(Server { child, http_port, log })
    }

    /// Wait until it answers.
    pub fn ready(&mut self, limit: Duration) -> Result<(), String> {
        let deadline = Instant::now() + limit;
        while !matches!(self.once(b"GET /api/status HTTP/1.1\r\nHost: localhost\r\n\r\n"), Ok((200, _))) {
            if Instant::now() > deadline || self.exited().is_some() {
                let log = std::fs::read_to_string(&self.log).unwrap_or_default();
                return Err(format!("the server did not start:\n{log}"));
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        Ok(())
    }

    /// How the process ended, if it has.
    pub fn exited(&mut self) -> Option<std::process::ExitStatus> {
        self.child.try_wait().ok().flatten()
    }

    /// Ask it to finish what it is doing and exit, as an operator would.
    /// Windows has no such request, so there it is stopped outright.
    pub fn stop(mut self) -> Result<(), String> {
        if !cfg!(unix) {
            return Ok(());
        }
        let asked = Command::new("kill").args(["-TERM", &self.pid().to_string()]).status();
        if !asked.map_err(|e| e.to_string())?.success() {
            return Err("the server could not be asked to stop".into());
        }
        let deadline = Instant::now() + Duration::from_secs(300);
        while self.exited().is_none() {
            if Instant::now() > deadline {
                return Err("the server did not stop in 5 minutes".into());
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        Ok(())
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub fn import(&self, snapshot: &[u8]) -> Result<(), String> {
        let boundary = "samyama-cost-per-million";
        let mut form = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"people.sgsnap\"\r\n\
             Content-Type: application/octet-stream\r\n\r\n"
        )
        .into_bytes();
        form.extend_from_slice(snapshot);
        form.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        self.expect_ok(&post("/api/snapshot/import", &format!("multipart/form-data; boundary={boundary}"), &form))?;
        Ok(())
    }

    /// Run one statement and return its rows.
    pub fn query(&self, cypher: &str) -> Result<Value, String> {
        let body = json!({ "query": cypher, "cache": false }).to_string();
        let reply = self.expect_ok(&post("/api/query", "application/json", body.as_bytes()))?;
        let mut reply: Value = serde_json::from_slice(&reply).map_err(|e| e.to_string())?;
        Ok(reply["records"].take())
    }

    fn once(&self, request: &[u8]) -> Result<(u16, Vec<u8>), String> {
        Connection::open(self.http_port)?.send(request)
    }

    fn expect_ok(&self, request: &[u8]) -> Result<Vec<u8>, String> {
        match self.once(request)? {
            (200, body) => Ok(body),
            (status, body) => Err(format!("HTTP {status}: {}", String::from_utf8_lossy(&body))),
        }
    }
}

fn post(path: &str, content_type: &str, body: &[u8]) -> Vec<u8> {
    let mut request = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(body);
    request
}

/// One kept-alive HTTP connection. Written out rather than taken from a client
/// library because it shares the host with the server: every cycle it spends
/// is one the server is billed for.
pub struct Connection(BufReader<TcpStream>);

impl Connection {
    pub fn open(port: u16) -> Result<Connection, String> {
        let stream = TcpStream::connect(("127.0.0.1", port)).map_err(|e| e.to_string())?;
        stream.set_nodelay(true).map_err(|e| e.to_string())?;
        stream.set_read_timeout(Some(Duration::from_secs(300))).map_err(|e| e.to_string())?;
        Ok(Connection(BufReader::new(stream)))
    }

    fn send(&mut self, request: &[u8]) -> Result<(u16, Vec<u8>), String> {
        self.0.get_mut().write_all(request).map_err(|e| e.to_string())?;
        let mut line = String::new();
        let (mut status, mut length) = (None, None);
        loop {
            line.clear();
            if self.0.read_line(&mut line).map_err(|e| e.to_string())? == 0 {
                return Err("the server closed the connection".into());
            }
            let text = line.trim_end();
            if text.is_empty() {
                break;
            } else if status.is_none() {
                status = Some(text.split(' ').nth(1).and_then(|s| s.parse().ok()).ok_or("no status line")?);
            } else if let Some((key, value)) = text.split_once(':') {
                if key.eq_ignore_ascii_case("content-length") {
                    length = value.trim().parse().ok();
                }
            }
        }
        let mut body = vec![0; length.ok_or("a reply without Content-Length")?];
        self.0.read_exact(&mut body).map_err(|e| e.to_string())?;
        Ok((status.ok_or("no status line")?, body))
    }
}
