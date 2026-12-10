//! Integration tests for the LLM proxy against a relay that holds requests in a
//! fair line (the SoC relay in claude-proxy).
//!
//! Stands up a stub upstream (a real in-process axum server) and calls the
//! `/v1/*` handlers directly with an `AppState` whose roster points every test
//! model at that ONE stub URL — the live shape, where four SoC models share
//! `claude-proxy-soc:8081`. The stub picks its behaviour from the `model`:
//!
//! - `slow`  — waits before sending response headers (a request held in line)
//! - `busy`  — the relay's refusal: 503 + `Retry-After` + "LLM busy: …" JSON
//! - `sick`  — an ordinary 503 (backend overload, breaker-counted)
//! - `boom`  — 500
//! - `fast`  — answers at once
//!
//! No Postgres: the LLM path never touches the (lazy) DB pool.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{Json, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;
use futures_util::StreamExt;
use serde_json::{json, Value};

use lumid_platform::config::Settings;
use lumid_platform::federation::{Federation, ShadowCache};
use lumid_platform::handlers::llm;
use lumid_platform::state::AppState;

const SLOW_MS: u64 = 1500;
const BUSY_WORDS: &str = "LLM busy: #3 in line, about 40 s";

async fn upstream(Json(body): Json<Value>) -> Response {
    let model = body["model"].as_str().unwrap_or("").to_string();
    let stream = body["stream"].as_bool().unwrap_or(false);
    let ok = || {
        if stream {
            Response::builder()
                .status(200)
                .header(header::CONTENT_TYPE, "text/event-stream")
                .body(Body::from("data: {\"ok\":1}\n\ndata: [DONE]\n\n"))
                .unwrap()
        } else {
            Json(json!({ "ok": true, "model": model })).into_response()
        }
    };
    match model.as_str() {
        "slow" => {
            tokio::time::sleep(Duration::from_millis(SLOW_MS)).await;
            ok()
        }
        "busy" => (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, "40")],
            Json(json!({
                "error": BUSY_WORDS,
                "line": { "capacity": 144, "busy": 144, "waiting": 7 }
            })),
        )
            .into_response(),
        "sick" => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "upstream overloaded" })),
        )
            .into_response(),
        "boom" => (StatusCode::INTERNAL_SERVER_ERROR, "engine crashed").into_response(),
        _ => ok(),
    }
}

async fn spawn_upstream() -> String {
    let app = Router::new()
        .route("/v1/chat/completions", post(upstream))
        .route("/v1/messages", post(upstream));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

/// An `AppState` whose LLM roster sends every test model to `base`.
fn app_state(base: &str) -> AppState {
    let mut settings = Settings::from_env();
    // Deterministic — don't inherit the test host's env.
    settings.lumid_enabled = false;
    settings.redis_url = String::new();
    settings.ch_url = String::new();
    settings.peers = Vec::new();
    settings.read_federate = None;
    settings.llm_federate = None;
    settings.llm_backend_url = String::new();
    settings.llm_default_model = String::new();
    settings.llm_backends = ["slow", "busy", "sick", "boom", "fast"]
        .iter()
        .map(|m| (m.to_string(), vec![format!("{base}#max_concurrency=8")]))
        .collect();
    settings.llm_backend_max_concurrency = 16;
    settings.llm_backend_queue_roof = 0;
    settings.llm_short_prompt_tokens = 0;
    settings.llm_hedge_after_s = 0;
    settings.llm_openrouter_url = String::new();
    settings.llm_openrouter_key = String::new();
    settings.llm_openrouter_model_map = HashMap::new();
    settings.llm_api_key = String::new();
    let settings = Arc::new(settings);

    let pool = lumid_platform::db::build_pool(&settings).unwrap();
    let lumid = Arc::new(lumid_platform::auth::lumid::LumidClient::new(&settings));
    let local_keys = Arc::new(lumid_platform::auth::parse_local_keys(
        &settings.api_keys_raw,
    ));
    let rate = Arc::new(lumid_platform::auth::ratelimit::RateLimiter::new(
        &settings.rate_limit_anon,
        &settings.rate_limit_authed,
    ));
    let read_cache = lumid_platform::read::cache::CacheManager::new(
        1024 * 1024,
        Duration::from_secs(60),
        None,
        HashMap::new(),
    );
    let llm_pool = Arc::new(lumid_platform::llm_pool::BackendPool::from_settings(
        &settings,
    ));
    let backends = Arc::new(lumid_platform::backend::Registry::new_postgres_only(
        pool.clone(),
    ));
    let card_store = Arc::new(lumid_platform::retrieve::card_store::CardStore::new(
        pool.clone(),
        settings.retrieval_card_ttl_s,
        settings.retrieval_sample_rows,
    ));
    let federation = Arc::new(Federation::new(
        &settings.peers,
        reqwest::Client::new(),
        settings.instance_id.clone(),
        settings.app_id.clone(),
    ));
    AppState {
        pool,
        settings,
        lumid,
        local_keys,
        rate,
        concurrency: None,
        redis: None,
        redis_client: None,
        hub: None,
        read_cache,
        http: reqwest::Client::new(),
        http_stream: reqwest::Client::new(),
        llm_pool,
        blob_store: Arc::new(object_store::memory::InMemory::new()),
        backends,
        feed_liveness: Arc::new(lumid_platform::realtime::DefaultFeedLiveness),
        card_store,
        federation,
        shadow_cache: ShadowCache::new(Duration::from_secs(30)),
    }
}

async fn chat(st: &AppState, model: &str, stream: bool) -> Response {
    let body = json!({ "model": model, "stream": stream, "messages": [{"role": "user", "content": "hi"}] });
    llm::chat_completions(None, State(st.clone()), HeaderMap::new(), Json(body)).await
}

async fn messages(st: &AppState, model: &str, stream: bool) -> Response {
    let body = json!({ "model": model, "stream": stream, "max_tokens": 8, "messages": [{"role": "user", "content": "hi"}] });
    llm::messages(None, State(st.clone()), HeaderMap::new(), Json(body)).await
}

async fn body_string(resp: Response) -> String {
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    String::from_utf8_lossy(&bytes).to_string()
}

fn handle(st: &AppState, model: &str) -> Arc<lumid_platform::llm_pool::BackendHandle> {
    st.llm_pool.by_model[model][0].clone()
}

/// The `data:` JSON of the first `event: error` frame in an SSE body.
fn error_event(sse: &str) -> Value {
    let at = sse
        .find("event: error\ndata: ")
        .unwrap_or_else(|| panic!("no error event in {sse:?}"));
    let rest = &sse[at + "event: error\ndata: ".len()..];
    serde_json::from_str(rest.split("\n\n").next().unwrap()).unwrap()
}

// A request held in the relay's line must not leave the client on a silent
// socket: 200 + text/event-stream + a keepalive go out before the upstream has
// sent its headers, and the upstream's stream is spliced in once it answers.
#[tokio::test]
async fn stream_sends_headers_and_keepalive_before_upstream_answers() {
    let st = app_state(&spawn_upstream().await);
    let t0 = Instant::now();
    let resp = tokio::time::timeout(Duration::from_millis(SLOW_MS / 3), chat(&st, "slow", true))
        .await
        .expect("SSE headers must not wait for the upstream");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()[header::CONTENT_TYPE], "text/event-stream");

    let mut body = resp.into_body().into_data_stream();
    let first = tokio::time::timeout(Duration::from_millis(SLOW_MS / 3), body.next())
        .await
        .expect("a keepalive must arrive before the upstream answers")
        .unwrap()
        .unwrap();
    assert_eq!(&first[..], b": keep-alive\n\n");
    assert!(
        t0.elapsed() < Duration::from_millis(SLOW_MS),
        "keepalive came before upstream headers"
    );

    let mut rest = Vec::new();
    while let Some(chunk) = body.next().await {
        rest.extend_from_slice(&chunk.unwrap());
    }
    let rest = String::from_utf8(rest).unwrap();
    assert!(
        rest.contains("data: {\"ok\":1}"),
        "upstream stream spliced in: {rest:?}"
    );
    assert!(rest.contains("data: [DONE]"));
    assert_eq!(
        handle(&st, "slow").inflight(),
        0,
        "in-flight slot released at stream end"
    );
}

// Non-stream relay refusal → 429 with the relay's Retry-After and words, and it
// never strikes the circuit breaker (it is a fair-line refusal, not ill-health).
#[tokio::test]
async fn non_stream_refusal_is_429_with_retry_after_and_no_breaker_strike() {
    let st = app_state(&spawn_upstream().await);
    for _ in 0..5 {
        let resp = chat(&st, "busy", false).await;
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(resp.headers()[header::RETRY_AFTER], "40");
        let v: Value = serde_json::from_str(&body_string(resp).await).unwrap();
        assert_eq!(v["error"], BUSY_WORDS);
        assert_eq!(v["line"]["waiting"], 7);
    }
    assert!(
        handle(&st, "busy").is_healthy(),
        "refusals must not open the circuit"
    );

    // Anthropic route: same status/header, Anthropic's error shape.
    let resp = messages(&st, "busy", false).await;
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(resp.headers()[header::RETRY_AFTER], "40");
    let v: Value = serde_json::from_str(&body_string(resp).await).unwrap();
    assert_eq!(v["type"], "error");
    assert_eq!(v["error"]["type"], "rate_limit_error");
    assert_eq!(v["error"]["message"], BUSY_WORDS);
}

// Stream relay refusal, after the SSE headers are already out: an in-band
// `event: error` carrying the relay's words.
#[tokio::test]
async fn stream_refusal_is_an_sse_error_event() {
    let st = app_state(&spawn_upstream().await);
    let resp = chat(&st, "busy", true).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let sse = body_string(resp).await;
    assert!(sse.starts_with(": keep-alive\n\n"), "{sse:?}");
    let v = error_event(&sse);
    assert_eq!(v["error"], BUSY_WORDS);
    assert_eq!(v["status"], 429);
    assert_eq!(v["retry_after_s"], 40);
    assert!(handle(&st, "busy").is_healthy());

    let sse = body_string(messages(&st, "busy", true).await).await;
    let v = error_event(&sse);
    assert_eq!(v["type"], "error");
    assert_eq!(v["error"]["type"], "rate_limit_error");
    assert_eq!(v["error"]["message"], BUSY_WORDS);
}

// Any other upstream failure after the headers went out is an error event too.
#[tokio::test]
async fn stream_upstream_error_after_headers_is_an_sse_error_event() {
    let st = app_state(&spawn_upstream().await);
    let v = error_event(&body_string(chat(&st, "boom", true).await).await);
    assert_eq!(v["status"], 500);
    assert_eq!(v["error"], "engine crashed");

    let v = error_event(&body_string(messages(&st, "boom", true).await).await);
    assert_eq!(v["error"]["type"], "api_error");
    assert_eq!(v["error"]["message"], "engine crashed");

    // Connect failure: nothing listens on this port.
    let st = app_state("http://127.0.0.1:9");
    let v = error_event(&body_string(chat(&st, "fast", true).await).await);
    assert_eq!(v["error"], "all LLM backends unavailable");
}

// Models behind ONE URL keep their own circuit: three ordinary 503s for `sick`
// open its circuit only, and `fast` (same URL) is still healthy and served.
#[tokio::test]
async fn circuit_is_per_model_on_a_shared_url() {
    let st = app_state(&spawn_upstream().await);
    assert!(!Arc::ptr_eq(&handle(&st, "sick"), &handle(&st, "fast")));
    for _ in 0..3 {
        let resp = chat(&st, "sick", false).await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
    assert!(!handle(&st, "sick").is_healthy(), "sick's circuit opened");
    assert!(
        handle(&st, "fast").is_healthy(),
        "fast shares the URL but not the circuit"
    );
    assert!(handle(&st, "busy").is_healthy());

    let resp = chat(&st, "fast", false).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let v: Value = serde_json::from_str(&body_string(resp).await).unwrap();
    assert_eq!(v["ok"], true);
}
