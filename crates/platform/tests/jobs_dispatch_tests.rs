//! End-to-end dispatch to Lumilake over REAL network hops:
//! hub (real router on a TCP port) → stub lum.id (mint + introspect) → stub
//! Lumilake, which — like the real `lumid_job` support — calls BACK into the
//! hub for the job token with its runtime key and reads data with it.
//!
//!   LUMID_JOBS_E2E=1 DATABASE_URL=postgres://… \
//!     cargo test -p lumid-platform --test jobs_dispatch_tests -- --ignored --test-threads=1

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use lumid_platform::config::Settings;
use lumid_platform::state::AppState;
use serde_json::{json, Value};

const BOB: &str = "lm_pat_live_bob_dispatch";
const RUNTIME_KEY: &str = "rt-lumilake-dispatch";
const FM_KEY: &str = "rt-flowmesh-dispatch";
const SBX_KEY: &str = "rt-sandbox-dispatch";
const BRIDGE: &str = "test-bridge-secret";

#[derive(Default)]
struct Seen {
    submits: Vec<(String, Value)>, // (Authorization, body)
    worker_reads: Vec<u16>,        // status of the stub worker's data read
    job_token: Option<String>,
    status: String,
    cancels: Vec<String>,
}
type Shared = Arc<Mutex<Seen>>;

async fn serve(app: Router) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("http://{addr}")
}

/// lum.id: PAT/minted-token introspection and the bridge mint.
async fn stub_lumid() -> String {
    async fn introspect(Json(b): Json<Value>) -> (StatusCode, Json<Value>) {
        let t = b["token"].as_str().unwrap_or("");
        let sub = match t {
            BOB => Some("bob-sub".to_string()),
            t if t.starts_with("minted.") => Some(t.trim_start_matches("minted.").to_string()),
            _ => None,
        };
        match sub {
            Some(s) => (
                StatusCode::OK,
                Json(json!({"sub": s, "role": "user", "active": true})),
            ),
            None => (StatusCode::UNAUTHORIZED, Json(json!({}))),
        }
    }
    async fn mint(headers: HeaderMap, Json(b): Json<Value>) -> (StatusCode, Json<Value>) {
        if headers.get("x-bridge-secret").and_then(|v| v.to_str().ok()) != Some(BRIDGE) {
            return (StatusCode::UNAUTHORIZED, Json(json!({})));
        }
        // The hub must mint for the runtime's audience and carry the bind
        // scope (runtimes refuse a binding without it).
        let scopes: Vec<&str> = b["scopes"]
            .as_array()
            .map(|a| a.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        let aud = b["audience"].as_str().unwrap_or("");
        let sub = b["sub"].as_str().unwrap_or("");
        // lum.id's own API (the Fleet API) takes an identity audience; no
        // runtime scope is needed there.
        if aud == "lumid-identity" {
            return (
                StatusCode::OK,
                Json(json!({"data": {"token": format!("idtok.{sub}"), "expires_at": "x"}})),
            );
        }
        if !scopes.contains(&"lumid-job:bind")
            || !matches!(aud, "lumilake" | "flowmesh" | "sandbox")
        {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": "mint without the bind scope or a runtime audience"})),
            );
        }
        // A JWT-shaped token so the platform's client would introspect it.
        (
            StatusCode::OK,
            Json(json!({"data": {"token": format!("minted.{sub}"), "expires_at": "x"}})),
        )
    }
    // The data job line (line.rs): no answer unless a test sets one, so the
    // hub runs on its own defaults, as when lum.id has no line for it.
    async fn warehouse_line(headers: HeaderMap, Json(b): Json<Value>) -> (StatusCode, Json<Value>) {
        if headers.get("x-bridge-secret").and_then(|v| v.to_str().ok()) != Some(BRIDGE) {
            return (StatusCode::UNAUTHORIZED, Json(json!({})));
        }
        LINE_REPORTS.lock().unwrap().push(b);
        match LINE_ANSWER.lock().unwrap().clone() {
            Some(a) => (StatusCode::OK, Json(json!({"data": a}))),
            None => (StatusCode::NOT_FOUND, Json(json!({}))),
        }
    }
    // lum.id's Fleet API (fleet.rs): answers come from FLEET_POSTS / FLEET_GETS.
    async fn fleet_run(
        headers: HeaderMap,
        Json(b): Json<Value>,
    ) -> (StatusCode, HeaderMap, Json<Value>) {
        let auth = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let hub = headers.get("x-bridge-secret").and_then(|v| v.to_str().ok()) == Some(BRIDGE);
        // lum.id takes a binding only from a hub (the bridge secret).
        if !b["lumid_binding"].is_null() && !hub {
            return (StatusCode::FORBIDDEN, HeaderMap::new(), Json(json!({"ret_code": 1403})));
        }
        FLEET_SEEN.lock().unwrap().push((auth, b));
        FLEET_FROM_HUB.lock().unwrap().push(hub);
        let (code, body, retry_after) = next_answer(&FLEET_POSTS);
        let mut h = HeaderMap::new();
        if let Some(ra) = retry_after {
            h.insert("retry-after", ra.parse().unwrap());
        }
        (StatusCode::from_u16(code).unwrap(), h, Json(body))
    }
    async fn fleet_get(headers: HeaderMap, Path(id): Path<String>) -> (StatusCode, Json<Value>) {
        if headers.get("authorization").and_then(|v| v.to_str().ok())
            != Some("Bearer idtok.bob-sub")
        {
            return (StatusCode::UNAUTHORIZED, Json(json!({})));
        }
        let (code, mut body, _) = next_answer(&FLEET_GETS);
        if body["data"]["id"].is_null() && body["data"].is_object() {
            body["data"]["id"] = json!(id);
        }
        (StatusCode::from_u16(code).unwrap(), Json(body))
    }
    async fn fleet_cancel(Path(id): Path<String>) -> Json<Value> {
        FLEET_CANCELS.lock().unwrap().push(id);
        Json(json!({"ret_code": 0}))
    }
    serve(
        Router::new()
            .route("/api/v1/identity/introspect", post(introspect))
            .route("/api/v1/internal/mint-user-token", post(mint))
            .route("/api/v1/internal/warehouse-line", post(warehouse_line))
            .route("/api/v1/me/fleet/jobs", post(fleet_run))
            .route("/api/v1/me/fleet/jobs/:id", get(fleet_get))
            .route("/api/v1/me/fleet/jobs/:id/cancel", post(fleet_cancel)),
    )
    .await
}

type Answer = (u16, Value, Option<&'static str>);
/// What the stub Fleet API answers, in order; the last one repeats.
static FLEET_POSTS: Mutex<Vec<Answer>> = Mutex::new(Vec::new());
static FLEET_GETS: Mutex<Vec<Answer>> = Mutex::new(Vec::new());
/// (Authorization, body) of each Fleet submit; the ids cancelled there.
static FLEET_SEEN: Mutex<Vec<(String, Value)>> = Mutex::new(Vec::new());
static FLEET_CANCELS: Mutex<Vec<String>> = Mutex::new(Vec::new());
/// Whether each Fleet submit carried the bridge secret.
static FLEET_FROM_HUB: Mutex<Vec<bool>> = Mutex::new(Vec::new());

fn next_answer(q: &Mutex<Vec<Answer>>) -> Answer {
    let mut q = q.lock().unwrap();
    match q.len() {
        0 => (503, json!({"message": "no answer set"}), None),
        1 => q[0].clone(),
        _ => q.remove(0),
    }
}

/// What the stub lum.id answers the hub's line report with (None = 404).
static LINE_ANSWER: Mutex<Option<Value>> = Mutex::new(None);
/// The line reports the hub sent.
static LINE_REPORTS: Mutex<Vec<Value>> = Mutex::new(Vec::new());

/// Lumilake: accepts a submit as the owner, fetches the job token from the hub,
/// reads the job's data with it (as a worker would), reports status on GET.
async fn stub_lumilake(seen: Shared, hub: Arc<Mutex<String>>) -> String {
    async fn submit(
        State((seen, hub)): State<(Shared, Arc<Mutex<String>>)>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        let auth = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        seen.lock()
            .unwrap()
            .submits
            .push((auth.clone(), body.clone()));
        // Lumilake's binding admits exactly {job_id}.
        let keys: Vec<&String> = body["lumid_job"]
            .as_object()
            .map(|o| o.keys().collect())
            .unwrap_or_default();
        if keys != vec!["job_id"] {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({"detail": format!("lumid_job fields {keys:?}")})),
            );
        }
        if body["data"][0]["name"] == "reject-me" {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({"detail": "Graph compilation failed: nope"})),
            );
        }
        let job_id = body["lumid_job"]["job_id"]
            .as_str()
            .unwrap_or("")
            .to_string();
        let hub = hub.lock().unwrap().clone();
        let http = reqwest::Client::new();
        let tok: Value = http
            .post(format!("{hub}/jobs/v1/jobs/{job_id}/token"))
            .bearer_auth(RUNTIME_KEY)
            // The user this runtime authenticated: the hub minted the
            // dispatch bearer as `minted.<sub>` (see the identity stub).
            .json(&json!({"for_sub": auth.trim_start_matches("Bearer ").trim_start_matches("minted.")}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let ljt = tok["token"].as_str().unwrap_or("").to_string();
        let read = http
            .post(format!("{hub}/retrieve"))
            .bearer_auth(&ljt)
            .json(&json!({"sql": "select count(*) from ukb_demo.phenotype"}))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16();
        let mut s = seen.lock().unwrap();
        s.worker_reads.push(read);
        s.job_token = Some(ljt);
        s.status = "pending".into();
        (
            StatusCode::OK,
            Json(json!({"ok": true, "data": {"job_id": "req-ll-1", "status": "pending"}})),
        )
    }
    async fn status(
        State((seen, _)): State<(Shared, Arc<Mutex<String>>)>,
        Path(id): Path<String>,
    ) -> (StatusCode, Json<Value>) {
        if id != "req-ll-1" {
            return (StatusCode::NOT_FOUND, Json(json!({})));
        }
        let s = seen.lock().unwrap().status.clone();
        (
            StatusCode::OK,
            Json(json!({"ok": true, "data": {"job_id": id, "status": s}})),
        )
    }
    async fn cancel(
        State((seen, _)): State<(Shared, Arc<Mutex<String>>)>,
        Path(id): Path<String>,
    ) -> Json<Value> {
        seen.lock().unwrap().cancels.push(id);
        Json(json!({"ok": true}))
    }
    async fn openapi() -> Json<Value> {
        Json(json!({"components": {"schemas": {"LumidJobBinding": {"type": "object"}}}}))
    }
    serve(
        Router::new()
            .route("/openapi.json", get(openapi))
            .route("/api/v1/jobs", post(submit))
            .route("/api/v1/jobs/:id", get(status))
            .route("/api/v1/jobs/:id/cancel", post(cancel))
            .with_state((seen, hub)),
    )
    .await
}

/// FlowMesh / sandbox-control: accept a submit carrying the full binding,
/// fetch the job token as the authenticated owner, read with it, and answer
/// with a runtime reference. They report status themselves, so no status API.
async fn stub_runtime(
    seen: Shared,
    hub: Arc<Mutex<String>>,
    path: &'static str,
    key: &'static str,
    answer: Value,
) -> String {
    let h = move |headers: HeaderMap, Json(body): Json<Value>| {
        let (seen, hub, answer) = (seen.clone(), hub.clone(), answer.clone());
        async move {
            let auth = headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();
            seen.lock()
                .unwrap()
                .submits
                .push((auth.clone(), body.clone()));
            let job_id = body["lumid_job"]["job_id"]
                .as_str()
                .unwrap_or("")
                .to_string();
            let hub = hub.lock().unwrap().clone();
            let http = reqwest::Client::new();
            let tok: Value = http
                .post(format!("{hub}/jobs/v1/jobs/{job_id}/token"))
                .bearer_auth(key)
                .json(&json!({"for_sub": auth.trim_start_matches("Bearer ").trim_start_matches("minted.")}))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let read = http
                .post(format!("{hub}/retrieve"))
                .bearer_auth(tok["token"].as_str().unwrap_or(""))
                .json(&json!({"sql": "select count(*) from ukb_demo.phenotype"}))
                .send()
                .await
                .unwrap()
                .status()
                .as_u16();
            seen.lock().unwrap().worker_reads.push(read);
            (StatusCode::OK, Json(answer))
        }
    };
    async fn openapi() -> Json<Value> {
        Json(json!({"components": {"schemas": {"LumidJobBinding": {"type": "object"}}}}))
    }
    serve(
        Router::new()
            .route("/openapi.json", get(openapi))
            .route(path, post(h)),
    )
    .await
}

/// The hub with jobs sent straight to their runtimes (the direct path).
async fn boot() -> Option<(AppState, String, Shared)> {
    boot_with(false).await
}

/// The hub; `via_fleet` sends Lumilake/FlowMesh jobs through lum.id's Fleet API.
async fn boot_with(via_fleet: bool) -> Option<(AppState, String, Shared)> {
    if std::env::var("LUMID_JOBS_E2E").ok().as_deref() != Some("1") {
        eprintln!("skipping: set LUMID_JOBS_E2E=1 + DATABASE_URL to run live");
        return None;
    }
    let seen: Shared = Arc::new(Mutex::new(Seen::default()));
    let hub_slot = Arc::new(Mutex::new(String::new()));
    let lumilake = stub_lumilake(seen.clone(), hub_slot.clone()).await;
    let flowmesh = stub_runtime(
        seen.clone(),
        hub_slot.clone(),
        "/api/v1/workflows",
        FM_KEY,
        json!({"ok": true, "workflow_id": "wfl-stub-1", "count": 1, "tasks": []}),
    )
    .await;
    let sandbox = stub_runtime(
        seen.clone(),
        hub_slot.clone(),
        "/api/sandboxes",
        SBX_KEY,
        json!({"name": "sbx-1", "job_id": "x", "runtime_ref": "home/sbx/sbx-1"}),
    )
    .await;
    let url = reqwest::Url::parse(&std::env::var("DATABASE_URL").unwrap()).unwrap();
    let mut s = Settings::from_env();
    s.fleet_via_identity = via_fleet;
    s.db_host = url.host_str().unwrap().into();
    s.db_port = url.port().unwrap_or(5432);
    s.db_user = url.username().into();
    s.db_password = url.password().unwrap_or("").into();
    s.db_name = url.path().trim_start_matches('/').into();
    s.lumid_enabled = true;
    s.lumid_url = stub_lumid().await;
    s.api_keys_raw = format!(
        "{RUNTIME_KEY}:runtime:lumilake,{FM_KEY}:runtime:flowmesh,{SBX_KEY}:runtime:sandbox"
    );
    s.rate_limit_anon = "100000/minute".into();
    s.rate_limit_authed = "100000/minute".into();
    s.max_concurrency_per_key = 0;
    s.max_concurrency_per_ip = 0;
    s.redis_url = String::new();
    s.ch_url = String::new();
    s.llm_backend_url = String::new();
    s.peers = Vec::new();
    s.read_federate = None;
    s.retrieval_db_role = String::new();
    s.blob_root = "/unused-in-memory".into();
    s.jobs_enabled = true;
    s.hub_id = "home".into();
    s.hub_site = "home".into();
    s.jobs_estate = "lumid-data".into();
    s.jobs_instance = "lumid-data".into();
    s.jobs_routes_json = r#"[{"route_id":"home-lan-ld","from_site":"home","source_id":"lumid-data","kind":"lan","url":"http://192.168.7.155:5101","pref":10}]"#.into();
    s.jobs_sites_json = r#"[{"site":"home","runtimes":["lumilake","flowmesh","sandbox"]}]"#.into();
    s.jobs_runtimes_json = format!(
        r#"{{"lumilake": {{"home": "{lumilake}"}}, "flowmesh": {{"home": "{flowmesh}"}}, "sandbox": {{"home": "{sandbox}"}}}}"#
    );
    s.bridge_secret = BRIDGE.into();
    // The mint endpoint is reached on its own (private) URL.
    s.bridge_url = s.lumid_url.clone();
    let settings = Arc::new(s);
    let pool = lumid_platform::db::build_pool(&settings).unwrap();
    let st = AppState {
        pool: pool.clone(),
        xpio_pool: None,
        lumid: Arc::new(lumid_platform::auth::lumid::LumidClient::new(&settings)),
        local_keys: Arc::new(lumid_platform::auth::parse_local_keys(
            &settings.api_keys_raw,
        )),
        rate: Arc::new(lumid_platform::auth::ratelimit::RateLimiter::new(
            &settings.rate_limit_anon,
            &settings.rate_limit_authed,
        )),
        concurrency: None,
        redis: None,
        redis_client: None,
        hub: None,
        read_cache: lumid_platform::read::cache::CacheManager::new(
            16 << 20,
            Duration::from_secs(3600),
            None,
            HashMap::new(),
        ),
        http: reqwest::Client::new(),
        http_stream: reqwest::Client::new(),
        llm_pool: Arc::new(lumid_platform::llm_pool::BackendPool::from_settings(
            &settings,
        )),
        blob_store: Arc::new(object_store::memory::InMemory::new()),
        backends: Arc::new(lumid_platform::backend::Registry::new_postgres_only(
            pool.clone(),
        )),
        feed_liveness: Arc::new(lumid_platform::realtime::DefaultFeedLiveness),
        card_store: Arc::new(lumid_platform::retrieve::card_store::CardStore::new(
            pool.clone(),
            settings.retrieval_card_ttl_s,
            settings.retrieval_sample_rows,
        )),
        federation: Arc::new(lumid_platform::federation::Federation::new(
            &[],
            reqwest::Client::new(),
            settings.instance_id.clone(),
            settings.app_id.clone(),
        )),
        shadow_cache: lumid_platform::federation::ShadowCache::new(Duration::from_secs(30)),
        settings,
    };
    st.pool
        .get()
        .await
        .unwrap()
        .batch_execute(
            "DROP SCHEMA IF EXISTS jobs CASCADE; DROP SCHEMA IF EXISTS ukb_demo CASCADE;
             CREATE SCHEMA ukb_demo; CREATE TABLE ukb_demo.phenotype (id int);
             INSERT INTO ukb_demo.phenotype SELECT generate_series(1, 10);",
        )
        .await
        .unwrap();
    st.pool
        .get()
        .await
        .unwrap()
        .batch_execute("CREATE SCHEMA IF NOT EXISTS provenance; CREATE SCHEMA IF NOT EXISTS raw;")
        .await
        .unwrap();
    lumid_platform::handlers::me_blobs::migrate(&st.pool)
        .await
        .unwrap();
    lumid_platform::handlers::retrieve::migrate(&st.pool, "")
        .await
        .unwrap();
    lumid_platform::jobs::boot(&st.pool, &st.settings)
        .await
        .unwrap();
    lumid_platform::jobs::token::invalidate_all();
    let app = lumid_platform::app::build_router(
        st.clone(),
        Router::new(),
        lumid_platform::jobs::api::routes(),
        Router::new(),
        Router::new(),
        Router::new(),
    );
    let hub = serve(app).await;
    *hub_slot.lock().unwrap() = hub.clone();
    Some((st, hub, seen))
}

async fn submit(hub: &str, name: &str) -> Value {
    let spec = json!({
        "app": "e2e", "runtime": "lumilake",
        "sources": [{"ref": "lumid-data://ukb_demo.phenotype"}],
        "payload": {"data": [{"name": name, "workflow": "{}", "inputs": {"x": ["1"]},
                               "output_location": {"type": "s3", "prefix": "out/"}}],
                    "workflow_format": "yaml"}
    });
    reqwest::Client::new()
        .post(format!("{hub}/jobs/v1/jobs"))
        .bearer_auth(BOB)
        .json(&json!({"spec": spec}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn job(hub: &str, id: &str) -> Value {
    reqwest::Client::new()
        .get(format!("{hub}/jobs/v1/jobs/{id}"))
        .bearer_auth(BOB)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn wait_status(hub: &str, id: &str, want: &str) -> Value {
    for _ in 0..100 {
        let j = job(hub, id).await;
        if j["status"] == want {
            return j;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("job {id} never reached {want}: {}", job(hub, id).await);
}

#[tokio::test]
#[ignore = "requires a live Postgres; LUMID_JOBS_E2E=1 + DATABASE_URL"]
async fn lumilake_dispatch_as_owner_with_job_token_and_reconcile() {
    let Some((st, hub, seen)) = boot().await else {
        return;
    };

    let created = submit(&hub, "panel").await;
    let id = created["job_id"].as_str().unwrap().to_string();
    let j = wait_status(&hub, &id, "submitted").await;
    assert_eq!(j["runtime_ref"], "req-ll-1");
    {
        let s = seen.lock().unwrap();
        let (auth, body) = &s.submits[0];
        // Submitted AS THE OWNER, not with an operator credential.
        assert_eq!(auth, "Bearer minted.bob-sub");
        // The binding is exactly the job id: Lumilake reads through its own
        // LUMID_DATA_WORKER_URL and refuses any other binding field …
        assert_eq!(body["lumid_job"], json!({"job_id": id}));
        // … the runtime-native body is passed through, format moved to the header.
        assert_eq!(body["data"][0]["name"], "panel");
        assert!(body.get("workflow_format").is_none());
        // … and no token travels in the submit.
        assert!(!body.to_string().contains("ljt_"));
        // Lumilake got its job token from the hub and the worker read succeeded.
        assert_eq!(s.worker_reads, vec![200]);
    }

    // Reconciler: running, then completed → succeeded; the token dies at the end.
    seen.lock().unwrap().status = "running".into();
    assert_eq!(
        lumid_platform::jobs::dispatch::reconcile_once(&st)
            .await
            .unwrap(),
        1
    );
    wait_status(&hub, &id, "running").await;
    assert_eq!(
        lumid_platform::jobs::dispatch::reconcile_once(&st)
            .await
            .unwrap(),
        0
    );
    seen.lock().unwrap().status = "completed".into();
    lumid_platform::jobs::dispatch::reconcile_once(&st)
        .await
        .unwrap();
    wait_status(&hub, &id, "succeeded").await;
    let ljt = seen.lock().unwrap().job_token.clone().unwrap();
    // Past the grace window the token is dead (revoked on terminal status).
    lumid_platform::jobs::token::invalidate_all();
    let code = reqwest::Client::new()
        .post(format!("{hub}/retrieve"))
        .bearer_auth(&ljt)
        .json(&json!({"sql": "select 1 from ukb_demo.phenotype"}))
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(code, reqwest::StatusCode::UNAUTHORIZED);

    // A runtime refusal fails the job with the runtime's reason.
    let bad = submit(&hub, "reject-me").await;
    let b = wait_status(&hub, bad["job_id"].as_str().unwrap(), "failed").await;
    assert!(
        b["error"]["message"]
            .as_str()
            .unwrap()
            .contains("Graph compilation failed"),
        "{b}"
    );

    // Cancel is forwarded to the runtime.
    let c = submit(&hub, "panel").await;
    let cid = c["job_id"].as_str().unwrap().to_string();
    wait_status(&hub, &cid, "submitted").await;
    reqwest::Client::new()
        .post(format!("{hub}/jobs/v1/jobs/{cid}/cancel"))
        .bearer_auth(BOB)
        .send()
        .await
        .unwrap();
    for _ in 0..100 {
        if !seen.lock().unwrap().cancels.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(seen.lock().unwrap().cancels, vec!["req-ll-1".to_string()]);
}

#[tokio::test]
#[ignore = "requires a live Postgres; LUMID_JOBS_E2E=1 + DATABASE_URL"]
async fn service_key_owned_jobs_fail_dispatch_clearly() {
    let Some((st, hub, _seen)) = boot().await else {
        return;
    };
    // A job owned by a local key (no lum.id user to act as).
    let id: uuid::Uuid = st
        .pool
        .get()
        .await
        .unwrap()
        .query_one(
            "INSERT INTO jobs.jobs (home_hub, owner_sub, app, runtime, site, status, spec)
             VALUES ('home', 'local:svc', 'e2e', 'lumilake', 'home', 'planned', '{\"payload\":{\"data\":[]}}')
             RETURNING job_id",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    lumid_platform::jobs::dispatch::dispatch(&st, id).await;
    let row = st
        .pool
        .get()
        .await
        .unwrap()
        .query_one(
            "SELECT status, error FROM jobs.jobs WHERE job_id = $1",
            &[&id],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>("status"), "failed");
    let err: Value = row.get("error");
    assert!(
        err["message"].as_str().unwrap().contains("service key"),
        "{err}"
    );
    let _ = hub;
}

#[tokio::test]
#[ignore = "requires a live Postgres; LUMID_JOBS_E2E=1 + DATABASE_URL"]
async fn a_lumilake_without_lumid_job_support_is_refused_not_used_unscoped() {
    let Some((st, _hub, seen)) = boot().await else {
        return;
    };
    // An older Lumilake: healthy, accepts jobs, but its schema has no
    // LumidJobBinding — it would silently drop the binding.
    async fn old_openapi() -> Json<Value> {
        Json(json!({"components": {"schemas": {"JobSubmitRequest": {}}}}))
    }
    async fn accept() -> Json<Value> {
        Json(json!({"ok": true, "data": {"job_id": "req-old", "status": "pending"}}))
    }
    let old = serve(
        Router::new()
            .route("/openapi.json", get(old_openapi))
            .route("/api/v1/jobs", post(accept)),
    )
    .await;
    let mut settings = (*st.settings).clone();
    settings.jobs_runtimes_json = format!(r#"{{"lumilake": {{"home": "{old}"}}}}"#);
    let st2 = AppState {
        settings: Arc::new(settings),
        ..st.clone()
    };
    let id: uuid::Uuid = st2
        .pool
        .get()
        .await
        .unwrap()
        .query_one(
            "INSERT INTO jobs.jobs (home_hub, owner_sub, app, runtime, site, status, spec)
             VALUES ('home', 'bob-sub', 'e2e', 'lumilake', 'home', 'planned',
                     '{\"payload\":{\"data\":[{\"name\":\"x\"}]}}')
             RETURNING job_id",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    lumid_platform::jobs::dispatch::dispatch(&st2, id).await;
    let row = st2
        .pool
        .get()
        .await
        .unwrap()
        .query_one(
            "SELECT status, error, runtime_ref FROM jobs.jobs WHERE job_id = $1",
            &[&id],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>("status"), "failed");
    assert!(
        row.get::<_, Option<String>>("runtime_ref").is_none(),
        "it was submitted anyway"
    );
    let err: Value = row.get("error");
    assert!(
        err["message"].as_str().unwrap().contains("Lumilake#187"),
        "{err}"
    );
    // The supporting stub was never involved.
    assert!(seen.lock().unwrap().submits.is_empty());
}

#[tokio::test]
#[ignore = "requires a live Postgres; LUMID_JOBS_E2E=1 + DATABASE_URL"]
async fn owner_tokens_are_minted_on_the_bridge_url_not_the_auth_url() {
    let Some((st, _hub, _seen)) = boot().await else {
        return;
    };
    // Auth (introspection) still works on lumid_url; only the mint URL is dead.
    let mut settings = (*st.settings).clone();
    settings.bridge_url = "http://127.0.0.1:9".into();
    let st2 = AppState {
        settings: Arc::new(settings),
        ..st.clone()
    };
    let id: uuid::Uuid = st2
        .pool
        .get()
        .await
        .unwrap()
        .query_one(
            "INSERT INTO jobs.jobs (home_hub, owner_sub, app, runtime, site, status, spec)
             VALUES ('home', 'bob-sub', 'e2e', 'lumilake', 'home', 'planned',
                     '{\"payload\":{\"data\":[{\"name\":\"x\"}]}}')
             RETURNING job_id",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    lumid_platform::jobs::dispatch::dispatch(&st2, id).await;
    let row = st2
        .pool
        .get()
        .await
        .unwrap()
        .query_one(
            "SELECT status, error FROM jobs.jobs WHERE job_id = $1",
            &[&id],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>("status"), "failed");
    let err: Value = row.get("error");
    assert!(
        err["message"].as_str().unwrap().contains("minting"),
        "{err}"
    );
}

#[tokio::test]
#[ignore]
async fn flowmesh_and_sandbox_dispatch_as_owner_with_the_full_binding() {
    let Some((_st, hub, seen)) = boot().await else {
        return;
    };
    for (runtime, payload, want_ref) in [
        ("flowmesh", json!({"yaml": "kind: Workflow"}), "wfl-stub-1"),
        ("sandbox", json!({"image": "python:3.12"}), "home/sbx/sbx-1"),
    ] {
        let spec = json!({
            "app": "e2e", "runtime": runtime,
            "sources": [{"ref": "lumid-data://ukb_demo.phenotype"}],
            "payload": payload,
        });
        let created: Value = reqwest::Client::new()
            .post(format!("{hub}/jobs/v1/jobs"))
            .bearer_auth(BOB)
            .json(&json!({"spec": spec}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let id = created["job_id"].as_str().expect("job id").to_string();
        let j = wait_status(&hub, &id, "submitted").await;
        assert_eq!(j["runtime_ref"], want_ref, "{runtime}: {j}");
        let s = seen.lock().unwrap();
        let (auth, body) = s.submits.last().unwrap();
        assert_eq!(
            auth, "Bearer minted.bob-sub",
            "{runtime} submits as the owner"
        );
        let b = &body["lumid_job"];
        assert_eq!(b["job_id"], id.as_str());
        assert_eq!(b["site"], "home");
        assert_eq!(b["data_url"], "http://192.168.7.155:5101");
        assert_eq!(b["sources"][0]["ref"], "lumid-data://ukb_demo.phenotype");
        assert!(b.get("token").is_none(), "a binding never carries a token");
        assert_eq!(
            s.worker_reads.last(),
            Some(&200),
            "{runtime} read with the job token"
        );
    }
}

/// The data job line: lum.id's supply decides how many start, a waiting job
/// says where it stands, the next starts when one ends, and a cancel made on
/// lum.id's Services page reaches the hub.
#[tokio::test]
#[ignore = "requires a live Postgres; LUMID_JOBS_E2E=1 + DATABASE_URL"]
async fn the_line_starts_jobs_in_turn_with_lumids_supply() {
    let Some((st, hub, seen)) = boot().await else {
        return;
    };
    // Earlier tests' jobs must not hold the line's one slot.
    st.pool
        .get()
        .await
        .unwrap()
        .execute(
            "UPDATE jobs.jobs SET status = 'cancelled', ended_at = now()
              WHERE status IN ('planned','submitted','running')",
            &[],
        )
        .await
        .unwrap();
    let answer = |cancel: Value| {
        json!({"line": true, "capacity": 1, "per_user_running": 1, "per_user_line": 16,
               "paused": false, "title": "Data jobs · home hub", "cancel": cancel})
    };
    *LINE_ANSWER.lock().unwrap() = Some(answer(json!([])));
    lumid_platform::jobs::line::pass(&st).await.unwrap(); // learns the supply
    assert!(lumid_platform::jobs::line::supply_now().from_lumid);

    let a = submit(&hub, "panel").await;
    let aid = a["job_id"].as_str().unwrap().to_string();
    wait_status(&hub, &aid, "submitted").await;

    // B waits: one slot, and its owner's earlier job holds it.
    let b = submit(&hub, "panel").await;
    let bid = b["job_id"].as_str().unwrap().to_string();
    tokio::time::sleep(Duration::from_millis(400)).await;
    let jb = job(&hub, &bid).await;
    assert_eq!(jb["status"], "planned", "{jb}");
    assert!(jb["admitted_at"].is_null(), "{jb}");
    assert_eq!(jb["line"]["position"], 1, "{jb}");
    assert_eq!(
        jb["line"]["words"],
        "waiting for your earlier data jobs to finish (#1 in line for Data jobs · home hub)"
    );
    // lum.id heard the line: A running, B waiting.
    let last = LINE_REPORTS.lock().unwrap().last().cloned().unwrap();
    assert_eq!(last["hub"], "home");
    let state_of = |id: &str| {
        last["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["job_id"] == id)
            .map(|i| i["state"].clone())
    };
    assert_eq!(state_of(&aid), Some(json!("running")), "{last}");
    assert_eq!(state_of(&bid), Some(json!("waiting")), "{last}");

    // A ends → B's turn comes, without anyone asking.
    seen.lock().unwrap().status = "completed".into();
    lumid_platform::jobs::dispatch::reconcile_once(&st)
        .await
        .unwrap();
    wait_status(&hub, &aid, "succeeded").await;
    let jb = wait_status(&hub, &bid, "submitted").await;
    assert!(!jb["admitted_at"].is_null(), "{jb}");
    assert!(jb.get("line").is_none(), "{jb}");

    // C waits behind B; the operator cancels it on lum.id; the next pass cancels it.
    let c = submit(&hub, "panel").await;
    let cid = c["job_id"].as_str().unwrap().to_string();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(job(&hub, &cid).await["status"], "planned");
    *LINE_ANSWER.lock().unwrap() = Some(answer(
        json!([{"job_id": cid, "words": "cancelled in line by the operator"}]),
    ));
    lumid_platform::jobs::line::pass(&st).await.unwrap();
    wait_status(&hub, &cid, "cancelled").await;

    // No line for this hub any more: back to the hub's own defaults.
    *LINE_ANSWER.lock().unwrap() = Some(json!({"line": false}));
    lumid_platform::jobs::line::pass(&st).await.unwrap();
    assert!(!lumid_platform::jobs::line::supply_now().from_lumid);
    *LINE_ANSWER.lock().unwrap() = None;
}

/// A GPU job with no declared data (a model only) as lum.id's Fleet API
/// would see it.
async fn submit_model_job(hub: &str, name: &str) -> String {
    let spec = json!({
        "app": "e2e", "runtime": "lumilake", "name": name,
        "sources": [{"ref": "hf://Qwen/Qwen3-8B"}],
        "payload": {"data": [{"name": name, "workflow": "ops:\n- id: gen\n", "inputs": {"q": ["hi"]}}],
                    "workflow_format": "yaml", "hardware": {"gpu": 1}}
    });
    let created: Value = reqwest::Client::new()
        .post(format!("{hub}/jobs/v1/jobs"))
        .bearer_auth(BOB)
        .json(&json!({"spec": spec}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    created["job_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{created}"))
        .to_string()
}

async fn wait_for(hub: &str, id: &str, what: &str, ok: impl Fn(&Value) -> bool) -> Value {
    for _ in 0..100 {
        let j = job(hub, id).await;
        if ok(&j) {
            return j;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("job {id} never got {what}: {}", job(hub, id).await);
}

fn fleet_view(id: &str, status: &str, waiting: bool) -> Value {
    let mut v =
        json!({"id": id, "status": status, "terminal": false, "site": "home", "kind": "ll"});
    if waiting {
        v["waiting"] = json!(true);
        v["line_id"] = json!(id);
        v["line"] = json!({"position": 2, "ahead": 1, "capacity": 1, "busy": 1});
        v["words"] = json!("#2 in line for Fleet GPU · home");
    }
    json!({"ret_code": 0, "message": "", "data": v})
}

/// Fleet-bound jobs with no declared data go through lum.id's Fleet API as
/// their owner: a job waiting in a Fleet line holds no slot in the hub's line
/// (counted once), its status is polled through lum.id, a 429 or a 503 puts it
/// back in the hub's line with a back-off instead of failing it, and a cancel
/// reaches lum.id. A job that declares data goes the same way, carrying its
/// binding (with the bridge secret, so lum.id forwards it).
#[tokio::test]
#[ignore = "requires a live Postgres; LUMID_JOBS_E2E=1 + DATABASE_URL"]
async fn fleet_bound_jobs_go_through_lumids_fleet_api() {
    let Some((st, hub, seen)) = boot_with(true).await else {
        return;
    };
    assert!(st.settings.fleet_via_identity, "turned on for this test");
    st.pool
        .get()
        .await
        .unwrap()
        .execute(
            "UPDATE jobs.jobs SET status = 'cancelled', ended_at = now()
              WHERE status IN ('planned','submitted','running')",
            &[],
        )
        .await
        .unwrap();
    FLEET_SEEN.lock().unwrap().clear();
    FLEET_FROM_HUB.lock().unwrap().clear();
    FLEET_CANCELS.lock().unwrap().clear();
    // One slot in the hub's line, one running job per person.
    *LINE_ANSWER.lock().unwrap() = Some(json!({"line": true, "capacity": 1, "per_user_running": 1,
        "per_user_line": 16, "paused": false, "title": "Data jobs · home hub", "cancel": []}));
    lumid_platform::jobs::line::pass(&st).await.unwrap();

    // A: 202, waiting in the Fleet GPU line.
    let wid = "home:ll:line-0123456789abcdef0123456789abcdef";
    *FLEET_POSTS.lock().unwrap() = vec![(202, fleet_view(wid, "queued", true), None)];
    let a = submit_model_job(&hub, "gen-a").await;
    let ja = wait_status(&hub, &a, "submitted").await;
    assert_eq!(ja["runtime_ref"], wid, "{ja}");
    assert_eq!(ja["fleet"]["waiting"], true, "{ja}");
    assert_eq!(ja["fleet"]["lined"], true, "{ja}");
    assert_eq!(ja["fleet"]["words"], "#2 in line for Fleet GPU · home");
    {
        let f = FLEET_SEEN.lock().unwrap();
        let (auth, body) = f.last().unwrap();
        assert_eq!(
            auth, "Bearer idtok.bob-sub",
            "as the owner, identity audience"
        );
        assert_eq!(body["lumid_job"], a.as_str());
        assert_eq!(body["format"], "lumilake");
        assert_eq!(body["workflow"], "ops:\n- id: gen\n");
        assert_eq!(body["inputs"], json!({"q": ["hi"]}));
        assert_eq!(body["hardware"], json!({"gpu": 1}));
        assert_eq!(
            (body["site"].as_str(), body["app"].as_str()),
            (Some("home"), Some("e2e"))
        );
    }

    // Counted once: B (declares data) starts at once although the hub's line
    // has one slot and Bob one running job: A is not counted here. B goes
    // through lum.id too, bound: its binding, with the bridge secret.
    *FLEET_POSTS.lock().unwrap() = vec![(202, fleet_view("home:ll:req-ll-5", "queued", false), None)];
    let b = submit(&hub, "panel").await;
    let bid = b["job_id"].as_str().unwrap().to_string();
    let jb = wait_status(&hub, &bid, "submitted").await;
    assert_eq!(jb["runtime_ref"], "home:ll:req-ll-5", "{jb}");
    assert_eq!(jb["fleet"]["lined"], false, "ran at once: {jb}");
    {
        let f = FLEET_SEEN.lock().unwrap();
        assert_eq!(f.len(), 2, "B went through lum.id");
        let (_, body) = f.last().unwrap();
        assert_eq!(body["lumid_job"], bid.as_str());
        assert_eq!(body["lumid_binding"], json!({"job_id": bid}), "{body}");
        assert_eq!(
            *FLEET_FROM_HUB.lock().unwrap(),
            vec![false, true],
            "the secret only with a binding"
        );
    }
    lumid_platform::jobs::line::pass(&st).await.unwrap();
    let report = LINE_REPORTS.lock().unwrap().last().cloned().unwrap();
    let ids: Vec<&str> = report["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|i| i["job_id"].as_str())
        .collect();
    assert!(!ids.contains(&a.as_str()), "{report}");
    assert!(ids.contains(&bid.as_str()), "{report}");

    // Polled through lum.id: still waiting, then admitted (same id), then done.
    *FLEET_GETS.lock().unwrap() = vec![(200, fleet_view(wid, "queued", true), None)];
    lumid_platform::jobs::dispatch::reconcile_once(&st)
        .await
        .unwrap();
    assert_eq!(job(&hub, &a).await["status"], "submitted");
    *FLEET_GETS.lock().unwrap() = vec![(
        200,
        json!({"ret_code": 0, "data": {"status": "running", "native_status": "running", "line_id": wid}}),
        None,
    )];
    lumid_platform::jobs::dispatch::reconcile_once(&st)
        .await
        .unwrap();
    let ja = wait_status(&hub, &a, "running").await;
    assert_eq!(ja["fleet"]["waiting"], false, "{ja}");
    assert_eq!(
        ja["fleet"]["lined"], true,
        "admitted there, still counted there"
    );
    assert_eq!(ja["runtime_ref"], wid);
    *FLEET_GETS.lock().unwrap() = vec![(
        200,
        json!({"ret_code": 0, "data": {"status": "succeeded"}}),
        None,
    )];
    lumid_platform::jobs::dispatch::reconcile_once(&st)
        .await
        .unwrap();
    wait_status(&hub, &a, "succeeded").await;
    seen.lock().unwrap().status = "completed".into();
    lumid_platform::jobs::dispatch::reconcile_once(&st)
        .await
        .unwrap();
    wait_status(&hub, &bid, "succeeded").await;

    // C: lum.id says 429 → back to planned with lum.id's words and a back-off.
    let words = "you already have 4 jobs waiting for Fleet GPU · home (at most 4)";
    *FLEET_POSTS.lock().unwrap() = vec![(
        429,
        json!({"ret_code": 1429, "message": words}),
        Some("120"),
    )];
    let c = submit_model_job(&hub, "gen-c").await;
    let jc = wait_for(&hub, &c, "a back-off", |j| {
        !j["fleet"]["retry_at"].is_null()
    })
    .await;
    assert_eq!(jc["status"], "planned", "{jc}");
    assert!(jc["admitted_at"].is_null(), "{jc}");
    assert!(jc["error"].is_null(), "a cap is not a failure: {jc}");
    assert_eq!(jc["fleet"]["refused"], 1);
    assert_eq!(jc["line"]["held"], "fleet_backoff", "{jc}");
    assert!(
        jc["line"]["words"].as_str().unwrap().starts_with(words),
        "{jc}"
    );
    // Not admitted again before the back-off ends.
    let posts = FLEET_SEEN.lock().unwrap().len();
    lumid_platform::jobs::line::pass(&st).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(FLEET_SEEN.lock().unwrap().len(), posts);
    assert_eq!(job(&hub, &c).await["status"], "planned");

    // Back-off over; lum.id answers 503 → back in line again (a retry), then 202.
    let expire = || async {
        st.pool
            .get()
            .await
            .unwrap()
            .execute(
                "UPDATE jobs.jobs SET fleet = jsonb_set(fleet, '{retry_at}', to_jsonb(now() - interval '1 minute'))
                  WHERE job_id = $1::text::uuid",
                &[&c],
            )
            .await
            .unwrap();
    };
    *FLEET_POSTS.lock().unwrap() = vec![
        (
            503,
            json!({"ret_code": 1503, "message": "no credential for this compute service"}),
            None,
        ),
        (202, fleet_view("home:ll:req-ll-9", "queued", false), None),
    ];
    expire().await;
    lumid_platform::jobs::line::pass(&st).await.unwrap();
    let jc = wait_for(&hub, &c, "a retry", |j| j["fleet"]["retries"] == 1).await;
    assert_eq!(jc["status"], "planned", "{jc}");
    assert!(
        jc["line"]["words"]
            .as_str()
            .unwrap()
            .contains("unavailable"),
        "{jc}"
    );
    expire().await;
    lumid_platform::jobs::line::pass(&st).await.unwrap();
    let jc = wait_status(&hub, &c, "submitted").await;
    assert_eq!(jc["runtime_ref"], "home:ll:req-ll-9");
    assert_eq!(
        jc["fleet"]["lined"], false,
        "ran at once: holds its slot here"
    );
    lumid_platform::jobs::line::pass(&st).await.unwrap();
    let report = LINE_REPORTS.lock().unwrap().last().cloned().unwrap();
    assert!(
        report["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["job_id"] == c.as_str() && i["state"] == "running"),
        "{report}"
    );

    // A cancel reaches lum.id with the fleet id.
    reqwest::Client::new()
        .post(format!("{hub}/jobs/v1/jobs/{c}/cancel"))
        .bearer_auth(BOB)
        .send()
        .await
        .unwrap();
    for _ in 0..100 {
        if !FLEET_CANCELS.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        *FLEET_CANCELS.lock().unwrap(),
        vec!["home:ll:req-ll-9".to_string()]
    );

    // Switched off: the same kind of job goes straight to the runtime.
    let mut settings = (*st.settings).clone();
    settings.fleet_via_identity = false;
    let st2 = AppState {
        settings: Arc::new(settings),
        ..st.clone()
    };
    let id: uuid::Uuid = st2
        .pool
        .get()
        .await
        .unwrap()
        .query_one(
            "INSERT INTO jobs.jobs (home_hub, owner_sub, app, runtime, site, status, spec)
             VALUES ('home', 'bob-sub', 'e2e', 'lumilake', 'home', 'planned',
                     '{\"payload\":{\"data\":[{\"name\":\"x\",\"workflow\":\"ops: []\"}],\"workflow_format\":\"yaml\"}}')
             RETURNING job_id",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    let posts = FLEET_SEEN.lock().unwrap().len();
    lumid_platform::jobs::dispatch::dispatch(&st2, id).await;
    let j = job(&hub, &id.to_string()).await;
    assert_eq!(j["runtime_ref"], "req-ll-1", "{j}");
    assert!(j["fleet"].is_null(), "{j}");
    assert_eq!(FLEET_SEEN.lock().unwrap().len(), posts);
    *LINE_ANSWER.lock().unwrap() = None;
    *FLEET_POSTS.lock().unwrap() = vec![];
    *FLEET_GETS.lock().unwrap() = vec![];
}
