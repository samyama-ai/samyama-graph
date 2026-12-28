//! What `benches/minimum_deployment.rs` measures with: the query mix and its
//! right answers, a load generator that keeps to a timetable, and the rules for
//! which instance is the smallest that will do (COST-05, #1789).
//! `tests/minimum_deployment.rs` runs all of it, small, against a real server.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};

use crate::cost_common::*;

/// The size COST-05 names.
pub const EDGES: usize = 10_000_000;
/// And its latency: each kind of query has to have a p95 below this.
pub const P95_MS: f64 = 50.0;
/// The shortest run that counts.
pub const MEASURED_SECONDS: u64 = 300;
/// AWS's own convention, and COST-01's.
const HOURS_PER_MONTH: f64 = 730.0;
/// How long a server may take to load the graph before that is a failure.
const LOAD_LIMIT: Duration = Duration::from_secs(1800);

// ---------------------------------------------------------------- workload

/// The three kinds of query in the mix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    PointRead,
    ThreeHop,
    Aggregation,
}

impl Kind {
    pub const ALL: [Kind; 3] = [Kind::PointRead, Kind::ThreeHop, Kind::Aggregation];

    /// Out of 100 queries. The mix the cost figures are specified for: 60%
    /// point reads, 30% multi-hop traversal, 10% analytical aggregation.
    pub fn share(self) -> usize {
        match self {
            Kind::PointRead => 60,
            Kind::ThreeHop => 30,
            Kind::Aggregation => 10,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Kind::PointRead => "point read",
            Kind::ThreeHop => "3-hop traversal",
            Kind::Aggregation => "aggregation",
        }
    }

    pub fn cypher(self) -> &'static str {
        match self {
            Kind::PointRead => Profile::PointRead.cypher(),
            Kind::ThreeHop => Profile::ThreeHop.cypher(),
            // Over the people around one person, not the whole graph as in
            // COST-02: that is a report, and no small machine reads a million
            // people in 50 ms.
            Kind::Aggregation => {
                "MATCH (p:Person {uid: $uid})-[:KNOWS]->()-[:KNOWS]->()-[:KNOWS]->(f) WITH DISTINCT f \
                 RETURN f.city AS city, count(*) AS people, avg(f.age) AS age ORDER BY city"
            }
        }
    }

    fn answer(self, people: &People, uid: usize) -> Vec<Vec<Value>> {
        match self {
            Kind::PointRead => Profile::PointRead.answer(people, uid),
            Kind::ThreeHop => Profile::ThreeHop.answer(people, uid),
            Kind::Aggregation => people.cities_three_hops_away(uid),
        }
    }
}

/// A query to send and the rows it has to return.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Question {
    pub kind: Kind,
    pub uid: usize,
    pub rows: Vec<Vec<Value>>,
}

/// The graph's size and what to ask of it: all a small machine needs, so it
/// never has to hold the graph a second time to work the answers out.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Workload {
    pub people: usize,
    pub knows: usize,
    pub questions: Vec<Question>,
}

impl Workload {
    /// `hundreds` x 100 questions, the mix exact in each hundred and shuffled.
    pub fn new(people: &People, hundreds: usize) -> Workload {
        let mut rng = Rng(1789);
        let mut questions = Vec::new();
        for _ in 0..hundreds {
            let mut kinds: Vec<Kind> = Kind::ALL.iter().flat_map(|k| vec![*k; k.share()]).collect();
            for i in (1..kinds.len()).rev() {
                kinds.swap(i, rng.below(i + 1));
            }
            for kind in kinds {
                let uid = rng.below(people.len());
                questions.push(Question { kind, uid, rows: kind.answer(people, uid) });
            }
        }
        Workload { people: people.len(), knows: people.edges(), questions }
    }

    /// The server holds this graph and answers every question rightly.
    pub fn check(&self, server: &Server) -> Result<Vec<(Kind, Request)>, String> {
        for (what, cypher, want) in [
            ("people", "MATCH (p:Person) RETURN count(p) AS n", self.people),
            ("KNOWS", "MATCH ()-[k:KNOWS]->() RETURN count(k) AS n", self.knows),
        ] {
            let got = server.query(cypher)?;
            if got[0][0].as_u64() != Some(want as u64) {
                return Err(format!("the server holds {} {what}, not {want}", got[0][0]));
            }
        }
        let mut connection = Connection::open(server.http_port)?;
        let ask = |q: &Question| {
            check(&mut connection, q.kind.cypher(), Some(q.uid), &q.rows)
                .map(|request| (q.kind, request))
                .map_err(|e| format!("{} for uid {}: {e}", q.kind.name(), q.uid))
        };
        self.questions.iter().map(ask).collect()
    }
}

// -------------------------------------------------------------------- load

/// The latencies of one kind of query under load, in milliseconds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Latency {
    pub answered: usize,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
}

impl Latency {
    /// Nearest rank.
    pub fn of(mut ms: Vec<f64>) -> Option<Latency> {
        ms.sort_unstable_by(f64::total_cmp);
        let at = |q: f64| ms.get(((q * ms.len() as f64).ceil() as usize).max(1) - 1).copied();
        Some(Latency { answered: ms.len(), p50_ms: at(0.5)?, p95_ms: at(0.95)?, p99_ms: at(0.99)? })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Served {
    pub by_kind: BTreeMap<Kind, Latency>,
    /// Wrong replies, and requests that got none.
    pub failed: usize,
}

/// Connections the load is spread over: more than a server that keeps up needs.
const CONNECTIONS: usize = 64;

/// Send `rate` requests a second for `seconds`, each at its appointed time
/// whether or not earlier ones have been answered, as separate users would.
/// A latency runs from the appointed time, so a request that had to wait for
/// the server to catch up is charged for the wait.
pub fn serve(server: &Server, requests: &[(Kind, Request)], rate: usize, seconds: u64) -> Served {
    let total = rate * seconds as usize;
    let next = AtomicUsize::new(0);
    let started = Instant::now();
    let worker = || {
        let (mut taken, mut failed) = (Vec::new(), 0);
        let mut connection = None;
        loop {
            let i = next.fetch_add(1, Relaxed);
            if i >= total {
                return (taken, failed);
            }
            let due = started + Duration::from_secs_f64(i as f64 / rate as f64);
            let early = due.saturating_duration_since(Instant::now());
            std::thread::sleep(early);
            // An operating system that wakes this thread late is not the
            // server's delay; every connection still being busy is.
            let asked = if early.is_zero() { due } else { Instant::now() };
            let (kind, request) = &requests[i % requests.len()];
            if connection.is_none() {
                connection = Connection::open(server.http_port).ok();
            }
            match connection.as_mut().map(|c| request.repeat(c)) {
                Some(Ok(true)) => taken.push((*kind, asked.elapsed().as_secs_f64() * 1e3)),
                Some(Ok(false)) => failed += 1,
                _ => {
                    failed += 1;
                    connection = None;
                }
            }
        }
    };
    let mut by_kind: BTreeMap<Kind, Vec<f64>> = BTreeMap::new();
    let mut failed = 0;
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..CONNECTIONS).map(|_| scope.spawn(worker)).collect();
        for w in workers {
            let (taken, f) = w.join().expect("a load worker panicked");
            failed += f;
            for (kind, ms) in taken {
                by_kind.entry(kind).or_default().push(ms);
            }
        }
    });
    Served { by_kind: by_kind.into_iter().filter_map(|(k, ms)| Some((k, Latency::of(ms)?))).collect(), failed }
}

// -------------------------------------------------------------------- host

/// Bytes a process has resident now and at its highest. The second is the
/// kernel's own record, which only Linux keeps where it can be read.
pub fn memory(pid: u32) -> (Option<u64>, Option<u64>) {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    let line = |key: &str| {
        let value = status.lines().find_map(|l| l.strip_prefix(key))?;
        Some(value.trim().trim_end_matches("kB").trim().parse::<u64>().ok()? * 1024)
    };
    let ps = || {
        let out = std::process::Command::new("ps").args(["-o", "rss=", "-p", &pid.to_string()]).output().ok()?;
        Some(String::from_utf8(out.stdout).ok()?.trim().parse::<u64>().ok()? * 1024)
    };
    (line("VmRSS:").or_else(ps), line("VmHWM:"))
}

/// Busy and total CPU time of the whole host since it started, from the text
/// of Linux's `/proc/stat`.
pub fn cpu_time(stat: &str) -> Option<(u64, u64)> {
    let fields = stat.lines().next()?.strip_prefix("cpu ")?;
    // user nice system idle iowait irq softirq steal; guest time is in user.
    let t: Vec<u64> = fields.split_whitespace().take(8).map_while(|f| f.parse().ok()).collect();
    let total: u64 = t.iter().sum();
    Some((total - t.get(3)? - t.get(4)?, total))
}

/// The percentage of its CPU the host used between two readings.
pub fn cpu_percent(from: (u64, u64), to: (u64, u64)) -> Option<f64> {
    (to.1 > from.1).then(|| 100.0 * to.0.saturating_sub(from.0) as f64 / (to.1 - from.1) as f64)
}

// ------------------------------------------------------------------ report

/// What the host costs to keep for a month.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Monthly {
    pub instance: String,
    pub dollars_per_hour: f64,
    pub disk_dollars_per_month: f64,
    pub source: String,
    pub date: String,
    /// For an instance that earns CPU credits, the percentage of its CPU it
    /// may use all month without spending any.
    pub baseline_cpu_percent: Option<f64>,
}

impl Monthly {
    pub fn new(price: Price, disk: Option<&str>, baseline: Option<&str>) -> Result<Monthly, String> {
        let number = |option: &str, text: &str| {
            text.parse::<f64>().ok().filter(|n| n.is_finite() && *n >= 0.0).ok_or(format!("{option}: `{text}` is not a number"))
        };
        let disk = disk.ok_or("--disk-per-month goes with the price: a server needs a disk (0 if the price includes it)")?;
        let baseline_cpu_percent = baseline.map(|b| number("--baseline-cpu", b)).transpose()?;
        // t2, t3, t3a, t4g: five minutes on saved-up credits says nothing
        // about the rest of the month.
        let burstable = |word: &str| {
            let mut c = word.chars();
            c.next() == Some('t') && c.next().is_some_and(|d| d.is_ascii_digit()) && word.contains('.')
        };
        if baseline_cpu_percent.is_none() && price.instance.split_whitespace().any(burstable) {
            return Err(format!(
                "`{}` runs on CPU credits: give --baseline-cpu, the percentage it may use without spending them",
                price.instance
            ));
        }
        Ok(Monthly {
            dollars_per_hour: price.dollars_per_hour,
            disk_dollars_per_month: number("--disk-per-month", disk)?,
            baseline_cpu_percent,
            instance: price.instance,
            source: price.source,
            date: price.date,
        })
    }

    pub fn dollars(&self) -> f64 {
        self.dollars_per_hour * HOURS_PER_MONTH + self.disk_dollars_per_month
    }
}

/// One host's run, as `measure` writes it and `pick` reads it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Report {
    pub price: Option<Monthly>,
    pub engine_version: String,
    pub arch: String,
    pub cores: usize,
    pub host_memory_bytes: Option<u64>,
    pub people: usize,
    pub knows: usize,
    pub queries_per_second: usize,
    pub seconds: u64,
    /// From starting the server to its first answer.
    pub load_seconds: Option<f64>,
    pub resident_bytes: Option<u64>,
    pub peak_bytes: Option<u64>,
    pub host_cpu_percent: Option<f64>,
    pub served: Option<Served>,
    /// Why the graph could not be served at all.
    pub died: Option<String>,
}

impl Report {
    /// Everything that keeps this host from being good enough.
    pub fn problems(&self) -> Vec<String> {
        let mut problems: Vec<String> = self.died.iter().cloned().collect();
        let Some(served) = &self.served else { return problems };
        if served.failed > 0 {
            problems.push(format!("{} wrong or missing replies", served.failed));
        }
        for kind in Kind::ALL {
            match served.by_kind.get(&kind) {
                Some(l) if l.p95_ms < P95_MS => {}
                Some(l) => problems.push(format!("{} p95 {:.1} ms", kind.name(), l.p95_ms)),
                None => problems.push(format!("no {} was answered", kind.name())),
            }
        }
        if let Some(baseline) = self.price.as_ref().and_then(|p| p.baseline_cpu_percent) {
            match self.host_cpu_percent {
                Some(used) if used <= baseline => {}
                Some(used) => problems.push(format!("used {used:.0}% of its CPU, {baseline}% is what it can keep up")),
                None => problems.push("its CPU use could not be read".into()),
            }
        }
        problems
    }

    pub fn passed(&self) -> bool {
        self.served.is_some() && self.problems().is_empty()
    }

    /// Why a run says nothing about COST-05, whether or not it passed.
    pub fn not_evidence(&self) -> Option<String> {
        if self.price.is_none() {
            Some("it has no price".into())
        } else if self.knows < EDGES {
            Some(format!("its graph has {} relationships, not {EDGES}", self.knows))
        } else if self.served.is_some() && self.seconds < MEASURED_SECONDS {
            Some(format!("it ran for {} s, not {MEASURED_SECONDS}", self.seconds))
        } else {
            None
        }
    }
}

/// Start the server in `dir` on the graph `prepare` left there and serve
/// `rate` queries a second from it. A host too small for the graph is a result,
/// not an error; an error is a run that shows nothing about the host.
pub fn measure(
    binary: &Path,
    dir: &Path,
    workload: &Workload,
    price: Option<Monthly>,
    rate: usize,
    seconds: u64,
) -> Result<Report, String> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let mut report = Report {
        price,
        engine_version: env!("CARGO_PKG_VERSION").into(),
        arch: std::env::consts::ARCH.into(),
        cores: std::thread::available_parallelism().map_or(1, usize::from),
        host_memory_bytes: meminfo
            .strip_prefix("MemTotal:")
            .and_then(|l| l.split_whitespace().next()?.parse::<u64>().ok())
            .map(|kb| kb * 1024),
        people: workload.people,
        knows: workload.knows,
        queries_per_second: rate,
        seconds,
        load_seconds: None,
        resident_bytes: None,
        peak_bytes: None,
        host_cpu_percent: None,
        served: None,
        died: None,
    };
    let started = Instant::now();
    let mut server = Server::launch(binary, dir, &DATA)?;
    let ready = server.ready(LOAD_LIMIT);
    if let Err(e) = ready {
        report.died = Some(why_it_died(&mut server, started).ok_or(e)?);
        return Ok(report);
    }
    report.load_seconds = Some(started.elapsed().as_secs_f64());

    let requests = match workload.check(&server) {
        Ok(requests) => requests,
        Err(e) => {
            report.died = Some(why_it_died(&mut server, started).ok_or(e)?);
            return Ok(report);
        }
    };
    let cpu = || cpu_time(&std::fs::read_to_string("/proc/stat").ok()?);
    let before = cpu();
    let served = serve(&server, &requests, rate, seconds);
    report.host_cpu_percent = before.zip(cpu()).and_then(|(from, to)| cpu_percent(from, to));
    (report.resident_bytes, report.peak_bytes) = memory(server.pid());
    report.died = why_it_died(&mut server, started);
    report.served = Some(served);
    Ok(report)
}

/// Import `snapshot` into a data folder in `dir`, index it, and stop the server
/// in the ordinary way.
pub fn load(binary: &Path, dir: &Path, snapshot: &[u8]) -> Result<(), String> {
    let mut server = Server::launch(binary, dir, &DATA)?;
    server.ready(Duration::from_secs(120))?;
    server.import(snapshot)?;
    server.query("CREATE INDEX ON :Person(uid)")?;
    server.stop()
}

/// The server's options for the data folder, with its limit on the number of
/// relationships, 10 million unless set, out of the way.
pub const DATA: [&str; 6] = ["--data-path", "data", "--max-nodes", "unlimited", "--max-edges", "unlimited"];

/// Why the server is gone, when that is the host's doing: killed, which is
/// what Linux does when memory runs out, or still loading after half an hour.
/// `None` for one that is running, or that stopped by itself.
fn why_it_died(server: &mut Server, started: Instant) -> Option<String> {
    // The connection breaks a moment before the process can be waited for.
    std::thread::sleep(Duration::from_millis(200));
    match server.exited() {
        Some(status) => killed(status).then(|| "the server was killed, as it is when memory runs out".into()),
        None if started.elapsed() > LOAD_LIMIT && server.ready(Duration::ZERO).is_err() => {
            Some(format!("not serving after {} minutes", LOAD_LIMIT.as_secs() / 60))
        }
        None => None,
    }
}

#[cfg(unix)]
fn killed(status: std::process::ExitStatus) -> bool {
    std::os::unix::process::ExitStatusExt::signal(&status) == Some(9)
}

#[cfg(not(unix))]
fn killed(_: std::process::ExitStatus) -> bool {
    false
}

// -------------------------------------------------------------------- pick

/// What a set of runs says about COST-05.
#[derive(Debug, PartialEq)]
pub struct Choice<'a> {
    /// Cheapest first.
    pub ranked: Vec<&'a Report>,
    /// The cheapest that passed.
    pub smallest: Option<&'a Report>,
    /// Something cheaper was tried and was not enough. Without that, the
    /// cheapest that passed is only the cheapest that was tried.
    pub bounded: bool,
}

/// Rank runs of the same workload by what the host costs a month.
pub fn pick(reports: &[Report]) -> Result<Choice<'_>, String> {
    let first = reports.first().ok_or("no reports")?;
    let mut ranked = Vec::new();
    for report in reports {
        let name = report.price.as_ref().map_or("a run", |p| p.instance.as_str());
        if let Some(why) = report.not_evidence() {
            return Err(format!("{name} cannot be compared: {why}"));
        }
        let same = |r: &Report| (r.people, r.knows, r.queries_per_second, r.engine_version.clone());
        if same(report) != same(first) {
            return Err(format!("{name} ran a different graph, rate or version from the first"));
        }
        ranked.push(report);
    }
    let dollars = |r: &Report| r.price.as_ref().map_or(f64::INFINITY, Monthly::dollars);
    ranked.sort_by(|a, b| dollars(a).total_cmp(&dollars(b)));
    let smallest = ranked.iter().copied().find(|r| r.passed());
    let bounded = smallest.is_some_and(|s| dollars(ranked[0]) < dollars(s));
    Ok(Choice { ranked, smallest, bounded })
}
