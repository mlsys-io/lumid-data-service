//! Fleet-bound jobs go through lum.id's Fleet API (services plan §2, 2026-12-11).
//!
//! A Lumilake or FlowMesh job is sent to `POST {LUMID_BRIDGE_URL}/api/v1/me/fleet/jobs`
//! as its owner, instead of straight to the runtime. lum.id then puts a GPU job
//! in the Fleet GPU line of its site, so the job is admitted **once**, in the
//! fleet line, with the owner's daily and waiting caps — the same line
//! `job_run`, app_runner and `compute.submit` use.
//!
//! - **Who:** a 15-minute owner token minted with audience `lumid-identity`
//!   (lum.id's own API refuses the runtime audiences the direct path mints).
//! - **Which jobs:** `LUMID_DATA_FLEET_VIA_IDENTITY` (default on), runtime
//!   `lumilake` or `flowmesh`, and a payload the Fleet API can carry (one YAML
//!   workflow).
//! - **Declared data:** the job's binding (the same `lumid_job` object the
//!   direct path sends, `dispatch.rs`) goes as `lumid_binding`, with the bridge
//!   secret on the call. lum.id takes a binding only with that secret, and
//!   submits it upstream as `lumid_job` on a credential carrying
//!   `lumid-job:bind` — now, or when the job's turn comes in the Fleet line. As
//!   on the direct path, the hub first checks the runtime understands the
//!   binding, and fails the job in words if not; it never hands off a job it
//!   promised to scope without the scope.
//! - **States** (`jobs.jobs.fleet`, jsonb, `null` for the direct path):
//!   - `submitted`, `fleet.waiting = true`: waiting in a Fleet line. It holds no
//!     slot in this hub's line (`fleet.lined`), so it is counted once.
//!   - `submitted`/`running`, `fleet.lined = true`: admitted from a Fleet line;
//!     still not counted here.
//!   - `submitted`/`running`, `fleet.lined = false`: ran at once (CPU, or a site
//!     with no Fleet line); it holds its slot in this hub's line as before.
//!   - `planned` with `fleet.retry_at`: lum.id said 429 (a per-person cap) or was
//!     unavailable. Back in this hub's line, not admitted again before
//!     `retry_at`; `fleet.words` says why. Never failed for a cap.
//! - **Status** is polled from `GET /api/v1/me/fleet/jobs/<id>?view=status` on
//!   every reconciler tick. The id lum.id returned keeps working after a
//!   waiting job is admitted.

use std::collections::HashMap;
use std::time::Duration;

use serde_json::{json, Value};
use uuid::Uuid;

use super::{dispatch, line, service};
use crate::state::AppState;

/// The audience lum.id's `/me` routes accept on a minted owner token.
pub const IDENTITY_AUDIENCE: &str = "lumid-identity";
/// lum.id's limit on a Fleet workflow.
const MAX_WORKFLOW_BYTES: usize = 1 << 20;
/// lum.id unavailable this many times in a row → the job fails, in words.
pub const MAX_RETRIES: i64 = 5;
/// A submit may run the job's upstream submit inline (a free slot).
const SUBMIT_TIMEOUT: Duration = Duration::from_secs(120);
const READ_TIMEOUT: Duration = Duration::from_secs(20);

fn identity_base(st: &AppState) -> String {
    st.settings.bridge_url.trim_end_matches('/').to_string()
}

// ── Which jobs, and the request (pure) ──────────────────────────────────

fn clip(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

/// lum.id's app rule (`fleetAppRe`): the hub's is looser (it allows a leading
/// `.`, `-` or `_`). An app lum.id would refuse is left out, not sent.
fn identity_app_ok(app: &str) -> bool {
    let b = app.as_bytes();
    !b.is_empty()
        && b.len() <= 128
        && b[0].is_ascii_alphanumeric()
        && b.iter()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-'))
        && !app.contains("..")
}

fn workflow_text(v: &Value, what: &str) -> Result<String, String> {
    let w = v
        .as_str()
        .ok_or_else(|| format!("{what} is not YAML text"))?;
    if w.trim().is_empty() || w.len() > MAX_WORKFLOW_BYTES {
        return Err(format!("{what} is empty or over 1 MiB"));
    }
    Ok(w.to_string())
}

fn only_keys(
    obj: &serde_json::Map<String, Value>,
    allowed: &[&str],
    what: &str,
) -> Result<(), String> {
    match obj.keys().find(|k| !allowed.contains(&k.as_str())) {
        Some(k) => Err(format!("{what} field `{k}` has no Fleet equivalent")),
        None => Ok(()),
    }
}

/// The `POST /me/fleet/jobs` body for this job, or why it goes the direct way.
pub fn request(job_id: Uuid, job: &Value) -> Result<Value, String> {
    let declares_data = job["sources"].as_array().is_some_and(|a| !a.is_empty());
    let site = job["site"].as_str().ok_or("no planned site")?;
    let app = job["app"].as_str().unwrap_or("");
    let payload = job["spec"]["payload"]
        .as_object()
        .ok_or("the payload is not an object")?;
    let mut name = job["spec"]["name"].as_str().unwrap_or("").to_string();
    let mut body = json!({"site": site, "lumid_job": job_id.to_string()});
    match job["runtime"].as_str().unwrap_or("") {
        "lumilake" => {
            only_keys(payload, &["data", "workflow_format", "hardware"], "payload")?;
            let format = payload
                .get("workflow_format")
                .and_then(Value::as_str)
                .unwrap_or("native");
            if !format.eq_ignore_ascii_case("yaml") {
                return Err(format!(
                    "workflow_format {format}: the Fleet API takes YAML workflows"
                ));
            }
            let entries = payload
                .get("data")
                .and_then(Value::as_array)
                .ok_or("payload.data is not a list")?;
            let [entry] = entries.as_slice() else {
                return Err(format!(
                    "{} workflow entries: the Fleet API takes one",
                    entries.len()
                ));
            };
            let e = entry
                .as_object()
                .ok_or("a workflow entry is not an object")?;
            only_keys(
                e,
                &["name", "workflow", "inputs", "output_location"],
                "workflow entry",
            )?;
            body["format"] = json!("lumilake");
            body["workflow"] = json!(workflow_text(&e["workflow"], "the workflow")?);
            for k in ["inputs", "output_location"] {
                match e.get(k) {
                    Some(v) if v.is_object() => body[k] = v.clone(),
                    Some(Value::Null) | None => {}
                    Some(_) => return Err(format!("{k} is not an object")),
                }
            }
            match payload.get("hardware") {
                Some(v) if v.is_object() => body["hardware"] = v.clone(),
                Some(Value::Null) | None => {}
                Some(_) => return Err("hardware is not an object".into()),
            }
            if name.is_empty() {
                name = e
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
            }
        }
        "flowmesh" => {
            only_keys(payload, &["yaml"], "payload")?;
            body["format"] = json!("flowmesh");
            body["workflow"] = json!(workflow_text(&payload["yaml"], "payload.yaml")?);
        }
        other => return Err(format!("runtime {other} is not a Fleet runtime")),
    }
    if name.is_empty() {
        name = app.to_string();
    }
    if !name.is_empty() {
        body["name"] = json!(clip(&name, 128));
    }
    if identity_app_ok(app) {
        body["app"] = json!(app);
    }
    if declares_data {
        body["lumid_binding"] = match job["runtime"].as_str() {
            // Lumilake's binding is exactly {job_id}, as on the direct path.
            Some("lumilake") => json!({"job_id": job_id.to_string()}),
            _ => dispatch::full_binding(job_id, job, site)?,
        };
    }
    Ok(body)
}

/// The Fleet request when this job goes via lum.id; `None` = the direct path.
pub fn route(st: &AppState, job_id: Uuid, job: &Value) -> Option<Value> {
    if !st.settings.fleet_via_identity
        || !matches!(job["runtime"].as_str(), Some("lumilake" | "flowmesh"))
    {
        return None;
    }
    match request(job_id, job) {
        Ok(b) => Some(b),
        Err(why) => {
            tracing::info!(%job_id, "jobs: direct dispatch, not via lum.id Fleet: {why}");
            None
        }
    }
}

// ── lum.id's answers (pure) ─────────────────────────────────────────────

/// What `POST /me/fleet/jobs` answered.
#[derive(Debug, PartialEq)]
pub enum Submitted {
    /// 2xx: the fleet job as lum.id sees it (`data`).
    Accepted(Value),
    /// 429: a per-person cap; back in line, in lum.id's words.
    Refused {
        words: String,
        retry_after: Option<i64>,
    },
    /// Not reached, or 502/503/504: nothing was started; try again later.
    Unavailable(String),
    /// Anything else (the request may have been delivered, or it is refused).
    Failed(String),
}

fn message_of(body: &Value) -> Option<String> {
    ["message", "detail", "error"]
        .iter()
        .find_map(|k| body[*k].as_str().filter(|s| !s.is_empty()))
        .map(str::to_string)
}

/// Classify a `POST /me/fleet/jobs` answer.
pub fn classify(status: u16, retry_after: Option<i64>, body: &Value) -> Submitted {
    let msg = message_of(body);
    match status {
        200..=299 => {
            let data = &body["data"];
            match data["id"].as_str() {
                Some(id) if parse_fleet_id(id) => Submitted::Accepted(data.clone()),
                _ => Submitted::Failed("lum.id accepted the job but returned no fleet id".into()),
            }
        }
        429 => Submitted::Refused {
            words: msg.unwrap_or_else(|| "lum.id's Fleet line is at your limit".into()),
            retry_after: retry_after.or_else(|| body["data"]["retry_after_s"].as_i64()),
        },
        502..=504 => Submitted::Unavailable(format!(
            "lum.id's Fleet API is unavailable (HTTP {status}){}",
            msg.map(|m| format!(": {m}")).unwrap_or_default()
        )),
        401 | 403 => Submitted::Failed(format!(
            "lum.id refused the owner's token for its Fleet API (HTTP {status}){}",
            msg.map(|m| format!(": {m}")).unwrap_or_default()
        )),
        _ => Submitted::Failed(format!(
            "lum.id's Fleet API refused the job (HTTP {status}){}",
            msg.map(|m| format!(": {m}")).unwrap_or_default()
        )),
    }
}

/// `<site>:<fm|ll>:<native or line-<32 hex>>`.
pub fn parse_fleet_id(id: &str) -> bool {
    let mut p = id.splitn(3, ':');
    let (Some(site), Some(kind), Some(native)) = (p.next(), p.next(), p.next()) else {
        return false;
    };
    let tok = |s: &str| {
        !s.is_empty()
            && s.len() <= 128
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    };
    tok(site) && matches!(kind, "fm" | "ll") && tok(native)
}

/// lum.id's fleet status → hub status.
pub fn map_status(s: &str) -> Option<&'static str> {
    match s {
        "queued" => Some("submitted"),
        "running" => Some("running"),
        "succeeded" => Some("succeeded"),
        "failed" => Some("failed"),
        "canceled" | "cancelled" => Some("cancelled"),
        _ => None,
    }
}

/// The `fleet` column after reading a fleet job view. `lined` sticks: a job
/// that waited in a Fleet line is counted there until it ends.
pub fn state_after(prev: Option<&Value>, view: &Value) -> Value {
    let waiting = view["waiting"] == true;
    let lined = prev.is_some_and(|p| p["lined"] == true)
        || waiting
        || !view["line"].is_null()
        || !view["line_id"].is_null();
    let id = view["id"]
        .as_str()
        .or_else(|| prev.and_then(|p| p["id"].as_str()))
        .unwrap_or("");
    let mut s = json!({"id": id, "status": view["status"], "waiting": waiting, "lined": lined});
    if waiting {
        s["line"] = view["line"].clone();
        if let Some(w) = view["words"].as_str() {
            s["words"] = json!(w);
        }
    }
    s
}

/// Does this `fleet` value keep the job out of this hub's line?
pub fn lined(fleet: &Value) -> bool {
    fleet["lined"] == true
}

/// Seconds before asking lum.id again: its Retry-After when given (at least
/// 30 s), else 60 s doubling per refusal in a row, at most 30 min.
pub fn backoff_secs(attempt: i64, retry_after: Option<i64>) -> i64 {
    if let Some(r) = retry_after.filter(|r| *r > 0) {
        return r.clamp(30, 1800);
    }
    let n = attempt.clamp(1, 6) as u32;
    (60i64 << (n - 1)).min(1800)
}

/// The words a job in back-off shows while it waits in this hub's line.
pub fn backoff_words(fleet: &Value) -> Option<String> {
    let w = fleet["words"].as_str()?;
    let at = fleet["retry_at"]
        .as_str()
        .and_then(|s| s.get(11..16))
        .map(|hm| format!(" · the hub asks lum.id again at {hm} UTC"))
        .unwrap_or_default();
    Some(format!("{w}{at}"))
}

// ── HTTP ────────────────────────────────────────────────────────────────

/// `POST {base}/api/v1/me/fleet/jobs` as the owner.
pub async fn post_run(http: &reqwest::Client, base: &str, token: &str, body: &Value) -> Submitted {
    post_run_as_hub(http, base, token, None, body).await
}

/// `post_run`, with the bridge secret when the body carries a job binding
/// (lum.id takes `lumid_binding` only from a hub).
pub async fn post_run_as_hub(
    http: &reqwest::Client,
    base: &str,
    token: &str,
    bridge_secret: Option<&str>,
    body: &Value,
) -> Submitted {
    let mut req = http
        .post(format!("{base}/api/v1/me/fleet/jobs"))
        .bearer_auth(token)
        .json(body)
        .timeout(SUBMIT_TIMEOUT);
    if let Some(s) = bridge_secret {
        req = req.header("X-Bridge-Secret", s);
    }
    let resp = req.send().await;
    let resp = match resp {
        Ok(r) => r,
        Err(e) if e.is_connect() => {
            return Submitted::Unavailable(format!("lum.id unreachable: {e}"));
        }
        Err(e) if e.is_timeout() => {
            // It may have started there; asking again could run it twice.
            return Submitted::Failed(format!(
                "lum.id did not answer within {} s; the job may have started in your \
                 Fleet jobs — check there before submitting it again",
                SUBMIT_TIMEOUT.as_secs()
            ));
        }
        Err(e) => return Submitted::Failed(format!("lum.id request failed: {e}")),
    };
    let status = resp.status().as_u16();
    let retry_after = resp
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<i64>().ok());
    let body: Value = resp.json().await.unwrap_or(Value::Null);
    classify(status, retry_after, &body)
}

/// What `GET /me/fleet/jobs/<id>?view=status` answered.
#[derive(Debug, PartialEq)]
pub enum Polled {
    View(Value),
    /// 404: lum.id does not know this job (for this owner).
    Gone,
    /// Anything else: ask again next tick.
    Skip(String),
}

pub async fn get_status(http: &reqwest::Client, base: &str, token: &str, id: &str) -> Polled {
    let resp = http
        .get(format!("{base}/api/v1/me/fleet/jobs/{id}"))
        .query(&[("view", "status")])
        .bearer_auth(token)
        .timeout(READ_TIMEOUT)
        .send()
        .await;
    let resp = match resp {
        Ok(r) => r,
        Err(e) => return Polled::Skip(format!("lum.id unreachable: {e}")),
    };
    let status = resp.status();
    if status == reqwest::StatusCode::NOT_FOUND {
        return Polled::Gone;
    }
    let body: Value = resp.json().await.unwrap_or(Value::Null);
    if !status.is_success() || !body["data"].is_object() {
        return Polled::Skip(format!(
            "HTTP {status}{}",
            message_of(&body)
                .map(|m| format!(": {m}"))
                .unwrap_or_default()
        ));
    }
    Polled::View(body["data"].clone())
}

// ── State ───────────────────────────────────────────────────────────────

/// Send an admitted job to lum.id's Fleet API. `Ok` covers going back to the
/// line (a cap, or lum.id unavailable); `Err` fails the job.
pub async fn submit(st: &AppState, job_id: Uuid, job: &Value, body: &Value) -> Result<(), String> {
    let owner = job["owner"].as_str().unwrap_or("");
    let bound = !body["lumid_binding"].is_null();
    if bound {
        // As on the direct path: a runtime that would ignore the binding
        // would read with its server-wide token, so the job is refused.
        let runtime = job["runtime"].as_str().unwrap_or("");
        let site = job["site"].as_str().unwrap_or("");
        dispatch::check_runtime_binds(st, runtime, site, owner).await?;
    }
    let token = dispatch::mint_token(st, owner, IDENTITY_AUDIENCE, &[]).await?;
    let prev = &job["fleet"];
    let secret = bound.then_some(st.settings.bridge_secret.as_str());
    match post_run_as_hub(&st.http, &identity_base(st), &token, secret, body).await {
        Submitted::Accepted(view) => accepted(st, job_id, job, &view).await,
        Submitted::Refused { words, retry_after } => {
            let n = prev["refused"].as_i64().unwrap_or(0) + 1;
            let fleet = json!({"words": words, "refused": n, "retries": 0});
            back_to_line(st, job_id, fleet, backoff_secs(n, retry_after)).await
        }
        Submitted::Unavailable(why) => {
            let n = prev["retries"].as_i64().unwrap_or(0) + 1;
            if n > MAX_RETRIES {
                return Err(format!("{why} ({MAX_RETRIES} tries)"));
            }
            let words = format!("{why}; the hub will try again");
            let fleet = json!({"words": words, "refused": prev["refused"].as_i64().unwrap_or(0), "retries": n});
            back_to_line(st, job_id, fleet, backoff_secs(n, None)).await
        }
        Submitted::Failed(why) => Err(why),
    }
}

async fn accepted(st: &AppState, job_id: Uuid, job: &Value, view: &Value) -> Result<(), String> {
    let fleet = state_after(None, view);
    let id = fleet["id"].as_str().unwrap_or("").to_string();
    {
        let c = st.pool.get().await.map_err(|e| e.to_string())?;
        c.execute(
            "UPDATE jobs.jobs SET fleet = $2, updated_at = now() WHERE job_id = $1",
            &[&job_id, &fleet],
        )
        .await
        .map_err(|e| e.to_string())?;
    }
    let to = view["status"]
        .as_str()
        .and_then(map_status)
        .filter(|s| service::can_move("planned", s))
        .unwrap_or("submitted");
    service::transition(
        st,
        job_id,
        to,
        Some(&id),
        json!({"by": "hub", "via": "lum.id fleet", "runtime": job["runtime"], "site": job["site"],
               "runtime_ref": id, "message": fleet["words"]}),
    )
    .await
    .map_err(|e| e.message)?;
    if lined(&fleet) {
        // It is counted in the Fleet line now: its slot here is free.
        line::kick(st);
    }
    Ok(())
}

/// Back to `planned` in this hub's line, not admitted again before the
/// back-off ends; the words say why.
async fn back_to_line(st: &AppState, job_id: Uuid, fleet: Value, secs: i64) -> Result<(), String> {
    let words = fleet["words"].clone();
    let c = st.pool.get().await.map_err(|e| e.to_string())?;
    c.execute(
        "UPDATE jobs.jobs
            SET admitted_at = NULL, updated_at = now(),
                fleet = $2::jsonb || jsonb_build_object('retry_at', now() + make_interval(secs => $3))
          WHERE job_id = $1 AND status = 'planned' AND runtime_ref IS NULL",
        &[&job_id, &fleet, &(secs as f64)],
    )
    .await
    .map_err(|e| e.to_string())?;
    c.execute(
        "INSERT INTO jobs.job_events (job_id, kind, payload, home_hub) VALUES ($1, 'log', $2, $3)",
        &[
            &job_id,
            &json!({"by": "hub", "via": "lum.id fleet", "message": words, "retry_in_s": secs}),
            &st.settings.hub_id,
        ],
    )
    .await
    .map_err(|e| e.to_string())?;
    tracing::info!(%job_id, "jobs: back in line for {secs}s: {}", words.as_str().unwrap_or(""));
    Ok(())
}

/// Poll every active job this hub sent through lum.id's Fleet API.
pub async fn reconcile_once(st: &AppState) -> anyhow::Result<usize> {
    let rows = {
        let c = st.pool.get().await?;
        c.query(
            "SELECT job_id, owner_sub, runtime_ref, status, fleet FROM jobs.jobs
              WHERE home_hub = $1 AND fleet->>'id' IS NOT NULL AND runtime_ref IS NOT NULL
                AND status IN ('submitted','running')
              ORDER BY updated_at LIMIT 200",
            &[&st.settings.hub_id],
        )
        .await?
    };
    let base = identity_base(st);
    let mut tokens: HashMap<String, String> = HashMap::new();
    let mut changed = 0;
    for r in rows {
        let job_id: Uuid = r.get("job_id");
        let owner: String = r.get("owner_sub");
        let id: String = r.get("runtime_ref");
        let current: String = r.get("status");
        let prev: Value = r.get("fleet");
        let token = match tokens.get(&owner) {
            Some(t) => t.clone(),
            None => match dispatch::mint_token(st, &owner, IDENTITY_AUDIENCE, &[]).await {
                Ok(t) => {
                    tokens.insert(owner.clone(), t.clone());
                    t
                }
                Err(e) => {
                    tracing::warn!(%job_id, "jobs: fleet reconcile mint failed: {e}");
                    continue;
                }
            },
        };
        let view = match get_status(&st.http, &base, &token, &id).await {
            Polled::View(v) => v,
            Polled::Gone => {
                service::transition(
                    st,
                    job_id,
                    "failed",
                    None,
                    json!({"by": "hub", "message": "lum.id's Fleet API no longer knows this job"}),
                )
                .await
                .ok();
                changed += 1;
                continue;
            }
            Polled::Skip(why) => {
                tracing::warn!(%job_id, "jobs: fleet status {id}: {why}");
                continue;
            }
        };
        let next_state = state_after(Some(&prev), &view);
        if next_state != prev {
            let c = st.pool.get().await?;
            c.execute(
                "UPDATE jobs.jobs SET fleet = $2, updated_at = now() WHERE job_id = $1",
                &[&job_id, &next_state],
            )
            .await?;
            if lined(&next_state) && !lined(&prev) {
                line::kick(st);
            }
            changed += 1;
        }
        let Some(next) = view["status"].as_str().and_then(map_status) else {
            continue;
        };
        if next != current && service::can_move(&current, next) {
            let msg = match (&view["error"], &view["reason"]) {
                (Value::String(s), _) | (Value::Null, Value::String(s)) => Some(s.clone()),
                (Value::Null, _) => None,
                (e, _) => Some(e.to_string()),
            };
            service::transition(
                st,
                job_id,
                next,
                None,
                json!({"by": "reconciler", "via": "lum.id fleet", "runtime_status": view["status"], "message": msg}),
            )
            .await
            .ok();
            changed += 1;
        }
    }
    Ok(changed)
}

/// Best-effort cancel through lum.id (it ends a waiting job, or asks the
/// runtime to stop a running one).
pub async fn cancel(st: &AppState, job: &Value) {
    let (Some(id), Some(owner)) = (job["fleet"]["id"].as_str(), job["owner"].as_str()) else {
        return;
    };
    let Ok(token) = dispatch::mint_token(st, owner, IDENTITY_AUDIENCE, &[]).await else {
        return;
    };
    let _ = st
        .http
        .post(format!(
            "{}/api/v1/me/fleet/jobs/{id}/cancel",
            identity_base(st)
        ))
        .bearer_auth(token)
        .timeout(READ_TIMEOUT)
        .send()
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use std::sync::{Arc, Mutex};

    fn ll_job(payload: Value) -> Value {
        json!({"job_id": Uuid::nil(), "app": "e2e", "runtime": "lumilake", "site": "office",
               "owner": "bob-sub", "sources": [], "spec": {"payload": payload}})
    }

    fn ll_payload() -> Value {
        json!({"data": [{"name": "gen", "workflow": "ops:\n- id: a\n", "inputs": {"q": ["x"]}}],
               "workflow_format": "yaml", "hardware": {"gpu": 1}})
    }

    #[test]
    fn a_lumilake_job_becomes_one_fleet_request() {
        let id = Uuid::from_u128(7);
        let b = request(id, &ll_job(ll_payload())).unwrap();
        assert_eq!(b["format"], "lumilake");
        assert_eq!(b["workflow"], "ops:\n- id: a\n");
        assert_eq!(b["inputs"], json!({"q": ["x"]}));
        assert_eq!(b["hardware"], json!({"gpu": 1}));
        assert_eq!(b["site"], "office");
        assert_eq!(b["name"], "gen");
        assert_eq!(b["app"], "e2e");
        assert_eq!(b["lumid_job"], id.to_string());
        assert!(b.get("output_location").is_none());
    }

    #[test]
    fn a_flowmesh_job_becomes_one_fleet_request() {
        let mut j = ll_job(json!({"yaml": "apiVersion: v1\nspec: {}\n"}));
        j["runtime"] = json!("flowmesh");
        j["spec"]["name"] = json!("bench");
        j["app"] = json!("_internal");
        let b = request(Uuid::nil(), &j).unwrap();
        assert_eq!(b["format"], "flowmesh");
        assert_eq!(b["workflow"], "apiVersion: v1\nspec: {}\n");
        assert_eq!(b["name"], "bench");
        assert!(b.get("app").is_none(), "lum.id would refuse a leading _");
    }

    #[test]
    fn a_job_that_declares_data_carries_its_binding() {
        let id = Uuid::from_u128(9);
        let mut j = ll_job(ll_payload());
        assert!(request(id, &j).unwrap().get("lumid_binding").is_none());
        j["sources"] = json!([{"ref": "lumid-data://a.b"}]);
        let b = request(id, &j).unwrap();
        assert_eq!(b["lumid_binding"], json!({"job_id": id.to_string()}));
        assert_eq!(b["lumid_job"], id.to_string());
        // FlowMesh: the full binding, which needs a planned data URL.
        let mut j = ll_job(json!({"yaml": "apiVersion: v1\nspec: {}\n"}));
        j["runtime"] = json!("flowmesh");
        j["sources"] = json!([{"ref": "lumid-data://a.b"}]);
        assert!(request(id, &j).unwrap_err().contains("data URL"));
    }

    #[test]
    fn jobs_the_fleet_api_cannot_carry_go_direct() {
        // Not YAML, several entries, unknown fields, a sandbox.
        let mut p = ll_payload();
        p["workflow_format"] = json!("native");
        assert!(request(Uuid::nil(), &ll_job(p)).is_err());
        let mut p = ll_payload();
        p.as_object_mut().unwrap().remove("workflow_format");
        assert!(request(Uuid::nil(), &ll_job(p)).is_err());
        let mut p = ll_payload();
        p["data"] = json!([p["data"][0], p["data"][0]]);
        assert!(request(Uuid::nil(), &ll_job(p)).is_err());
        let mut p = ll_payload();
        p["data"][0]["priority"] = json!(1);
        assert!(request(Uuid::nil(), &ll_job(p))
            .unwrap_err()
            .contains("priority"));
        let mut p = ll_payload();
        p["data"][0]["workflow"] = json!({"ops": []});
        assert!(request(Uuid::nil(), &ll_job(p)).is_err());
        let mut j = ll_job(json!({"image": "x"}));
        j["runtime"] = json!("sandbox");
        assert!(request(Uuid::nil(), &j).is_err());
        let mut j = ll_job(json!({"yaml": "x", "lumid_job": {}}));
        j["runtime"] = json!("flowmesh");
        assert!(request(Uuid::nil(), &j).is_err());
    }

    #[test]
    fn answers_are_classified() {
        let ok = json!({"ret_code": 0, "data": {"id": "office:ll:line-0123456789abcdef0123456789abcdef",
                         "status": "queued", "waiting": true}});
        assert!(matches!(classify(202, None, &ok), Submitted::Accepted(_)));
        assert!(matches!(
            classify(202, None, &json!({"data": {"id": "nope"}})),
            Submitted::Failed(_)
        ));
        assert_eq!(
            classify(
                429,
                Some(90),
                &json!({"ret_code": 1429, "message": "you have used today's 5 jobs"})
            ),
            Submitted::Refused {
                words: "you have used today's 5 jobs".into(),
                retry_after: Some(90)
            }
        );
        // The /me rate limit says when in data.
        assert_eq!(
            classify(
                429,
                None,
                &json!({"message": "slow down", "data": {"retry_after_s": 12}})
            ),
            Submitted::Refused {
                words: "slow down".into(),
                retry_after: Some(12)
            }
        );
        assert!(matches!(
            classify(503, None, &Value::Null),
            Submitted::Unavailable(_)
        ));
        assert!(matches!(
            classify(502, None, &Value::Null),
            Submitted::Unavailable(_)
        ));
        // A 500 may mean "started but not recorded": never sent twice.
        assert!(matches!(
            classify(500, None, &Value::Null),
            Submitted::Failed(_)
        ));
        match classify(401, None, &json!({"message": "not authenticated"})) {
            Submitted::Failed(m) => assert!(m.contains("owner's token"), "{m}"),
            o => panic!("{o:?}"),
        }
        match classify(
            422,
            None,
            &json!({"message": "compute service returned 422: bad graph"}),
        ) {
            Submitted::Failed(m) => assert!(m.contains("bad graph"), "{m}"),
            o => panic!("{o:?}"),
        }
    }

    #[test]
    fn fleet_ids() {
        assert!(parse_fleet_id("home:fm:wfl-3f2a"));
        assert!(parse_fleet_id(
            "office:ll:line-0123456789abcdef0123456789abcdef"
        ));
        assert!(!parse_fleet_id("home:xx:wfl"));
        assert!(!parse_fleet_id("home:fm:"));
        assert!(!parse_fleet_id("req-123"));
        assert!(!parse_fleet_id("home:fm:a/b"));
    }

    #[test]
    fn status_and_state() {
        assert_eq!(map_status("queued"), Some("submitted"));
        assert_eq!(map_status("canceled"), Some("cancelled"));
        assert_eq!(map_status("weird"), None);
        // Waiting in a Fleet line: lined, with its words.
        let w = state_after(
            None,
            &json!({"id": "office:ll:line-x", "status": "queued", "waiting": true,
                    "line": {"position": 2}, "words": "#2 in line for Fleet GPU · office",
                    "line_id": "office:ll:line-x"}),
        );
        assert_eq!(w["waiting"], true);
        assert!(lined(&w));
        assert_eq!(w["words"], "#2 in line for Fleet GPU · office");
        // Admitted: no longer waiting, still counted in the Fleet line; the id stays.
        let a = state_after(Some(&w), &json!({"status": "running"}));
        assert_eq!(a["waiting"], false);
        assert!(lined(&a));
        assert_eq!(a["id"], "office:ll:line-x");
        assert!(a.get("words").is_none());
        // Ran at once: holds its slot in the hub's line.
        let r = state_after(None, &json!({"id": "home:ll:req-1", "status": "queued"}));
        assert!(!lined(&r));
    }

    #[test]
    fn backoff() {
        assert_eq!(backoff_secs(1, None), 60);
        assert_eq!(backoff_secs(2, None), 120);
        assert_eq!(backoff_secs(9, None), 1800);
        assert_eq!(backoff_secs(1, Some(5)), 30);
        assert_eq!(backoff_secs(1, Some(600)), 600);
        assert_eq!(backoff_secs(1, Some(86_400)), 1800);
        assert_eq!(
            backoff_words(&json!({"words": "you have used today's 5 jobs",
                                  "retry_at": "2026-12-11T10:42:13.5+00:00"}))
            .unwrap(),
            "you have used today's 5 jobs · the hub asks lum.id again at 10:42 UTC"
        );
        assert_eq!(backoff_words(&json!({})), None);
    }

    // ── against a mock lum.id ──

    #[derive(Default)]
    struct Mock {
        /// Answers to POST, in order (status, body, Retry-After); the last repeats.
        posts: Vec<(u16, Value, Option<&'static str>)>,
        /// Answers to GET status, in order; the last repeats.
        gets: Vec<(u16, Value)>,
        seen: Vec<(String, Value)>,
    }
    type Shared = Arc<Mutex<Mock>>;

    fn next<T: Clone>(v: &mut Vec<T>) -> T {
        if v.len() > 1 {
            v.remove(0)
        } else {
            v[0].clone()
        }
    }

    async fn mock(m: Shared) -> String {
        let p = m.clone();
        let g = m.clone();
        let app = Router::new()
            .route(
                "/api/v1/me/fleet/jobs",
                post(move |h: HeaderMap, Json(b): Json<Value>| {
                    let m = p.clone();
                    async move {
                        let mut m = m.lock().unwrap();
                        let auth = h
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        m.seen.push((auth, b));
                        let (code, body, ra) = next(&mut m.posts);
                        let mut hm = HeaderMap::new();
                        if let Some(ra) = ra {
                            hm.insert("retry-after", ra.parse().unwrap());
                        }
                        (StatusCode::from_u16(code).unwrap(), hm, Json(body))
                    }
                }),
            )
            .route(
                "/api/v1/me/fleet/jobs/:id",
                get(move || {
                    let m = g.clone();
                    async move {
                        let (code, body) = next(&mut m.lock().unwrap().gets);
                        (StatusCode::from_u16(code).unwrap(), Json(body))
                    }
                }),
            );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        format!("http://{addr}")
    }

    fn view(id: &str, status: &str, waiting: bool) -> Value {
        let mut v = json!({"id": id, "status": status, "terminal": false});
        if waiting {
            v["waiting"] = json!(true);
            v["line"] = json!({"position": 1, "ahead": 0, "capacity": 1, "busy": 1});
            v["words"] = json!("#1 in line for Fleet GPU · office");
            v["line_id"] = json!(id);
        }
        v
    }

    #[tokio::test]
    async fn mock_identity_202_running() {
        let m: Shared = Arc::default();
        m.lock().unwrap().posts = vec![(
            202,
            json!({"ret_code": 0, "data": view("home:ll:req-1", "running", false)}),
            None,
        )];
        m.lock().unwrap().gets = vec![(
            200,
            json!({"ret_code": 0, "data": view("home:ll:req-1", "succeeded", false)}),
        )];
        let base = mock(m.clone()).await;
        let http = reqwest::Client::new();
        let body = request(Uuid::nil(), &ll_job(ll_payload())).unwrap();
        let Submitted::Accepted(v) = post_run(&http, &base, "tok", &body).await else {
            panic!()
        };
        let s = state_after(None, &v);
        assert!(!lined(&s), "ran at once: counted in the hub's line");
        assert_eq!(map_status(v["status"].as_str().unwrap()), Some("running"));
        assert_eq!(m.lock().unwrap().seen[0].0, "Bearer tok");
        assert_eq!(
            m.lock().unwrap().seen[0].1["lumid_job"],
            Uuid::nil().to_string()
        );
        let Polled::View(p) = get_status(&http, &base, "tok", "home:ll:req-1").await else {
            panic!()
        };
        assert_eq!(map_status(p["status"].as_str().unwrap()), Some("succeeded"));
    }

    #[tokio::test]
    async fn mock_identity_202_waiting_then_admitted() {
        let id = "office:ll:line-0123456789abcdef0123456789abcdef";
        let m: Shared = Arc::default();
        m.lock().unwrap().posts = vec![(
            202,
            json!({"ret_code": 0, "data": view(id, "queued", true)}),
            None,
        )];
        m.lock().unwrap().gets = vec![
            (
                200,
                json!({"ret_code": 0, "data": view(id, "queued", true)}),
            ),
            (
                200,
                json!({"ret_code": 0, "data": {"id": id, "status": "running", "line_id": id}}),
            ),
        ];
        let base = mock(m.clone()).await;
        let http = reqwest::Client::new();
        let body = request(Uuid::nil(), &ll_job(ll_payload())).unwrap();
        let Submitted::Accepted(v) = post_run(&http, &base, "tok", &body).await else {
            panic!()
        };
        let s0 = state_after(None, &v);
        assert!(lined(&s0) && s0["waiting"] == true);
        assert_eq!(map_status("queued"), Some("submitted"));
        let Polled::View(p1) = get_status(&http, &base, "tok", id).await else {
            panic!()
        };
        let s1 = state_after(Some(&s0), &p1);
        assert_eq!(s1, s0, "still waiting: nothing to write");
        let Polled::View(p2) = get_status(&http, &base, "tok", id).await else {
            panic!()
        };
        let s2 = state_after(Some(&s1), &p2);
        assert_eq!(s2["waiting"], false);
        assert!(
            lined(&s2),
            "admitted from the Fleet line: still counted there"
        );
        assert_eq!(s2["id"], id, "the same id after admission");
        assert_eq!(map_status(p2["status"].as_str().unwrap()), Some("running"));
    }

    #[tokio::test]
    async fn mock_identity_429_and_5xx() {
        let m: Shared = Arc::default();
        m.lock().unwrap().posts = vec![
            (
                429,
                json!({"ret_code": 1429, "message": "you already have 4 jobs waiting for Fleet GPU · office (at most 4)"}),
                Some("120"),
            ),
            (
                503,
                json!({"ret_code": 1503, "message": "no credential"}),
                None,
            ),
            (
                202,
                json!({"ret_code": 0, "data": view("home:fm:wfl-1", "queued", false)}),
                None,
            ),
        ];
        m.lock().unwrap().gets = vec![(404, json!({"ret_code": 1404}))];
        let base = mock(m.clone()).await;
        let http = reqwest::Client::new();
        let body = request(Uuid::nil(), &ll_job(ll_payload())).unwrap();
        match post_run(&http, &base, "tok", &body).await {
            Submitted::Refused { words, retry_after } => {
                assert!(words.contains("at most 4"), "{words}");
                assert_eq!(retry_after, Some(120));
            }
            o => panic!("{o:?}"),
        }
        assert!(matches!(
            post_run(&http, &base, "tok", &body).await,
            Submitted::Unavailable(_)
        ));
        assert!(matches!(
            post_run(&http, &base, "tok", &body).await,
            Submitted::Accepted(_)
        ));
        assert_eq!(
            get_status(&http, &base, "tok", "home:fm:wfl-1").await,
            Polled::Gone
        );
        // Nobody listening: unavailable (nothing was sent), so the hub retries.
        let dead = "http://127.0.0.1:9";
        assert!(matches!(
            post_run(&http, dead, "tok", &body).await,
            Submitted::Unavailable(_)
        ));
        assert!(matches!(
            get_status(&http, dead, "tok", "home:fm:wfl-1").await,
            Polled::Skip(_)
        ));
    }
}
