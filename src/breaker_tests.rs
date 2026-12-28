//! The circuit-breaker, on a clock the tests move, and against real sockets.

use super::*;
use crate::nlq::test_http::{dead_base_url, MockHttp};

fn breaker() -> Arc<Breaker> {
    Arc::new(Breaker::new("svc"))
}

fn fail(b: &Arc<Breaker>, now: Instant) {
    b.failed_at("down".into(), false, now);
}

fn opened(now: Instant) -> Arc<Breaker> {
    let b = breaker();
    for _ in 0..FAILURES_TO_OPEN {
        fail(&b, now);
    }
    b
}

#[test]
fn it_opens_after_failures_in_a_row_and_not_before() {
    let (b, t) = (breaker(), Instant::now());
    for _ in 1..FAILURES_TO_OPEN {
        fail(&b, t);
        assert!(b.admit_at(t).is_ok());
    }
    b.succeeded();
    for _ in 1..FAILURES_TO_OPEN {
        fail(&b, t);
    }
    assert!(b.admit_at(t).is_ok(), "a success starts the count again");
    fail(&b, t);
    let refused = b.admit_at(t).unwrap_err();
    assert_eq!(refused, Unavailable { backend: "svc".into(), reason: "down".into(), retry_after: FIRST_WAIT });
    assert_eq!(refused.to_json(), json!({"backend": "svc", "alive": false, "reason": "down", "retry_after_ms": 5000}));
    assert_eq!(refused.to_string(), "svc is not answering (down); try again in 5000 ms");
}

#[test]
fn when_the_wait_is_over_one_call_tries_and_the_rest_still_wait() {
    let t = Instant::now();
    let b = opened(t);
    assert!(b.admit_at(t + FIRST_WAIT - Duration::from_millis(1)).is_err());
    let later = t + FIRST_WAIT;
    let probe = b.admit_at(later).expect("one call goes to see");
    assert_eq!(b.admit_at(later).unwrap_err().retry_after, WAIT_FOR_PROBE, "and only one");
    probe.succeeded();
    assert!(b.admit_at(later).is_ok() && b.unavailable_at(later).is_none());
}

#[test]
fn each_failed_try_doubles_the_wait_up_to_the_limit() {
    let mut now = Instant::now();
    let b = opened(now);
    let mut waits = vec![];
    for _ in 0..6 {
        now += b.unavailable_at(now).unwrap().retry_after;
        assert!(b.lock().open.as_ref().is_some_and(|o| !o.probing));
        let probe = b.admit_at(now).unwrap();
        probe.reported.store(true, Ordering::Relaxed);
        b.failed_at("still down".into(), true, now);
        waits.push(b.unavailable_at(now).unwrap().retry_after.as_secs());
    }
    assert_eq!(waits, [10, 20, 40, 60, 60, 60]);
    // Calls that were already out do not push it further.
    fail(&b, now + Duration::from_secs(1));
    assert_eq!(b.unavailable_at(now).unwrap().retry_after, MAX_WAIT);
}

#[test]
fn a_try_whose_caller_went_away_lets_another_try() {
    let t = Instant::now();
    let b = opened(t);
    drop(b.admit_at(t + FIRST_WAIT).unwrap());
    assert!(b.admit_at(t + FIRST_WAIT).is_ok());
}

#[test]
fn background_work_is_never_refused_and_still_reports() {
    let t = Instant::now();
    let b = opened(t);
    assert!(b.admit_at(t).is_err());
    b.admit_background().succeeded();
    assert!(b.admit_at(t).is_ok(), "it found the service back");
}

#[test]
fn retry_after_is_rounded_up_to_a_second() {
    let u = |ms| Unavailable { backend: String::new(), reason: String::new(), retry_after: Duration::from_millis(ms) };
    assert_eq!([0, 1, 1000, 1001].map(|ms| u(ms).retry_after_secs()), [0, 1, 1, 2]);
}

#[test]
fn callers_of_one_address_share_a_breaker_and_others_do_not() {
    let a = for_backend("embedding (T)", "http://a.test");
    assert!(Arc::ptr_eq(&a, &for_backend("embedding (T)", "http://a.test")));
    assert!(!Arc::ptr_eq(&a, &for_backend("embedding (T)", "http://b.test")));
    assert!(!Arc::ptr_eq(&a, &for_backend("language model (T)", "http://a.test")));
}

/// Built once per test: building one reads the system's certificates, which
/// can take longer than the calls being timed.
fn client(timeout: Duration) -> reqwest::Client {
    reqwest::Client::builder().timeout(timeout).build().unwrap()
}

/// Long enough for a loopback connection to be refused, which takes Windows
/// about two seconds.
const PATIENT: Duration = Duration::from_secs(20);

async fn send(client: &reqwest::Client, b: &Arc<Breaker>, url: &str) -> Result<Answer, String> {
    b.admit().map_err(|u| u.to_string())?.send(client.get(url)).await
}

#[tokio::test]
async fn a_4xx_is_an_answer_and_a_5xx_is_not() {
    let status = |s: u16| (s, "{}".to_string());
    let srv = MockHttp::serve(vec![status(500), status(503), status(429), status(500), status(502), status(500)]);
    let (b, client) = (breaker(), client(PATIENT));
    for expect_down in [false, false, false, false, false, true] {
        let answer = send(&client, &b, &srv.base_url).await.unwrap();
        assert!(answer.status.as_u16() >= 429);
        assert_eq!(b.unavailable().is_some(), expect_down, "after {}", answer.status);
    }
    assert!(b.unavailable().unwrap().reason.contains("500"));
}

/// The stall #2220 describes: a service that accepts and never answers.
#[tokio::test]
async fn a_service_that_stalls_costs_three_timeouts_and_then_nothing() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/?key=s3cret", listener.local_addr().unwrap());
    let (b, client) = (breaker(), client(Duration::from_millis(300)));
    for _ in 0..FAILURES_TO_OPEN {
        assert_eq!(send(&client, &b, &url).await.unwrap_err(), "no answer in time");
    }
    let at = Instant::now();
    for _ in 0..100 {
        let e = send(&client, &b, &url).await.unwrap_err();
        assert!(e.starts_with("svc is not answering (no answer in time)"), "{e}");
    }
    assert!(at.elapsed() < Duration::from_millis(300), "100 refusals took {:?}", at.elapsed());
}

#[tokio::test]
async fn an_error_says_why_and_leaves_the_address_out() {
    let base = dead_base_url();
    let e = send(&client(PATIENT), &breaker(), &format!("{base}/x?key=s3cret")).await.unwrap_err();
    assert!(!e.contains("s3cret") && !e.contains(&base), "{e}");
    assert!(e.to_lowercase().contains("refused"), "the cause is kept: {e}");
}
