//! The data job line (services Phase 5 step 3, 2026-12-10).
//!
//! A submitted job the hub dispatches itself waits as `planned` until its turn,
//! by the rule every lum.id line uses: **your running quota first, then first
//! come, first served.** A dispatcher pass (on each submit, each job end, and
//! every reconciler tick) admits whoever's turn it is — `admitted_at` is set by
//! compare-and-set, so a job is handed to its runtime once — and then
//! dispatches it.
//!
//! - **Supply** comes from lum.id: each pass reports the line to identity
//!   (`POST /api/v1/internal/warehouse-line`, the bridge secret this hub already
//!   holds to mint owner tokens), and the answer carries the capacity,
//!   per-person running and waiting limits, and pause the operator set on the
//!   Services page, plus the jobs cancelled there.
//! - **Fail open:** lum.id unreachable or no line for this hub → this hub's
//!   own limits (`LUMID_JOBS_MAX_CONCURRENT` running per person, default 8;
//!   `LUMID_JOBS_MAX_WAITING` waiting per person, default 16; no total cap), so
//!   the line is never stricter than the hub was before it.
//! - **`jobs.quotas`:** a person's `max_concurrent` there overrides the
//!   per-person running limit, for that person.
//! - **Sandbox jobs** skip this line: sandbox-control puts a GPU sandbox in the
//!   GPU sandbox line itself, and a job is admitted once.
//! - **Jobs sent through lum.id's Fleet API** (`fleet.rs`) leave this line once
//!   lum.id puts them in a Fleet line (`fleet.lined`), waiting or admitted
//!   there, so they are counted once. A job lum.id refused with 429 (or could
//!   not take) waits here again, not admitted before its back-off ends.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use uuid::Uuid;

use super::{dispatch, service};
use crate::state::AppState;

/// How long a lum.id answer about supply is used when lum.id stops answering.
const SUPPLY_FRESH: Duration = Duration::from_secs(180);
/// An admitted job not handed to its runtime by then was lost with a restart.
const ADMIT_LOST_SECS: i64 = 600;

#[derive(Clone, Debug, PartialEq)]
pub struct Supply {
    /// Jobs running at once on this hub's line; `None` = no total cap.
    pub capacity: Option<i64>,
    /// Running jobs per person (0 = no limit). `jobs.quotas` overrides it.
    pub per_user_running: i64,
    /// Waiting jobs per person before a submit is refused (0 = no limit).
    pub per_user_line: i64,
    pub paused: bool,
    pub paused_reason: Option<String>,
    /// The line's name in words ("Data jobs · home hub").
    pub title: String,
    /// Whether lum.id set these (false = this hub's own defaults).
    pub from_lumid: bool,
}

fn env_i64(name: &str, default: i64) -> i64 {
    crate::config::env_var(name)
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

impl Supply {
    /// This hub's own limits, used when lum.id has no say.
    pub fn local() -> Self {
        Supply {
            capacity: None,
            per_user_running: env_i64("JOBS_MAX_CONCURRENT", 8),
            per_user_line: env_i64("JOBS_MAX_WAITING", 16),
            paused: false,
            paused_reason: None,
            title: "data jobs".into(),
            from_lumid: false,
        }
    }

    fn from_answer(v: &Value) -> Option<Self> {
        if v["line"] != true {
            return None;
        }
        let cap = v["capacity"].as_i64().unwrap_or(0);
        Some(Supply {
            capacity: Some(cap.max(0)),
            per_user_running: v["per_user_running"].as_i64().unwrap_or(0).max(0),
            per_user_line: v["per_user_line"].as_i64().unwrap_or(0).max(0),
            paused: v["paused"] == true,
            paused_reason: v["paused_reason"].as_str().map(str::to_string),
            title: v["title"].as_str().unwrap_or("data jobs").to_string(),
            from_lumid: true,
        })
    }
}

/// The newest supply lum.id gave (or this hub's own, and when).
static SUPPLY: Mutex<Option<(Supply, Instant)>> = Mutex::new(None);

/// The supply to judge by now: lum.id's last answer while fresh, else local.
pub fn supply_now() -> Supply {
    match &*SUPPLY.lock().unwrap() {
        Some((s, at)) if at.elapsed() < SUPPLY_FRESH => s.clone(),
        _ => Supply::local(),
    }
}

fn remember(s: Supply) {
    *SUPPLY.lock().unwrap() = Some((s, Instant::now()));
}

// ── The rule (pure) ─────────────────────────────────────────────────────

/// One job in the line, in arrival order.
#[derive(Clone, Debug)]
pub struct Item {
    pub job_id: Uuid,
    pub owner: String,
    /// Holds a slot: submitted, running, or admitted and being handed over.
    pub running: bool,
    /// Waiting, but lum.id's Fleet API asked the hub to wait before sending it
    /// again (429, or unavailable): skipped by `admit` until the back-off ends.
    pub backoff: bool,
}

fn limit_of(s: &Supply, quotas: &HashMap<String, i64>, owner: &str) -> i64 {
    quotas.get(owner).copied().unwrap_or(s.per_user_running)
}

/// Which waiting jobs start now, in order. `items` is in arrival order.
pub fn admit(items: &[Item], s: &Supply, quotas: &HashMap<String, i64>) -> Vec<Uuid> {
    if s.paused {
        return vec![];
    }
    let mut busy = 0i64;
    let mut running: HashMap<&str, i64> = HashMap::new();
    for it in items.iter().filter(|i| i.running) {
        busy += 1;
        *running.entry(it.owner.as_str()).or_default() += 1;
    }
    let mut out = vec![];
    for it in items.iter().filter(|i| !i.running && !i.backoff) {
        let lim = limit_of(s, quotas, &it.owner);
        if lim > 0 && running.get(it.owner.as_str()).copied().unwrap_or(0) >= lim {
            continue; // at their own quota: the next person goes ahead
        }
        if s.capacity.is_some_and(|cap| busy >= cap) {
            break;
        }
        out.push(it.job_id);
        busy += 1;
        *running.entry(it.owner.as_str()).or_default() += 1;
    }
    out
}

/// Where a waiting job stands: (position, why it is held — "paused" ·
/// "fleet_backoff" · "your_quota" · "full" · "behind"). `None` when it is not
/// waiting.
pub fn standing(
    items: &[Item],
    s: &Supply,
    quotas: &HashMap<String, i64>,
    job_id: Uuid,
) -> Option<(usize, &'static str)> {
    let me = items.iter().find(|i| i.job_id == job_id && !i.running)?;
    let pos = items
        .iter()
        .filter(|i| !i.running)
        .position(|i| i.job_id == job_id)?
        + 1;
    let held = if s.paused {
        "paused"
    } else if me.backoff {
        "fleet_backoff"
    } else {
        let mine = items
            .iter()
            .filter(|i| i.running && i.owner == me.owner)
            .count() as i64;
        let lim = limit_of(s, quotas, &me.owner);
        let busy = items.iter().filter(|i| i.running).count() as i64;
        if lim > 0 && mine >= lim {
            "your_quota"
        } else if s.capacity.is_some_and(|cap| busy >= cap) {
            "full"
        } else {
            "behind"
        }
    };
    Some((pos, held))
}

/// A waiting job's standing in words.
pub fn words(pos: usize, held: &str, s: &Supply) -> String {
    match held {
        "paused" => match &s.paused_reason {
            Some(r) => format!("{} is paused: {r}", s.title),
            None => format!("{} is paused", s.title),
        },
        "your_quota" => format!(
            "waiting for your earlier data jobs to finish (#{pos} in line for {})",
            s.title
        ),
        "full" => format!("#{pos} in line for {} · all slots are in use", s.title),
        "fleet_backoff" => format!(
            "#{pos} in line for {} · lum.id's Fleet line asked the hub to wait",
            s.title
        ),
        _ => format!("#{pos} in line for {}", s.title),
    }
}

// ── State ───────────────────────────────────────────────────────────────

/// A job of this hub's line, as loaded for a pass.
struct Row {
    item: Item,
    app: String,
    runtime: String,
    site: String,
    arrived: String,
    admitted_at: Option<String>,
    waiting_since_admit: Option<i64>,
}

/// Does a job with this runtime and site wait in this hub's line?
fn in_line(st: &AppState, runtime: &str, site: Option<&str>) -> bool {
    runtime != "sandbox" && site.is_some_and(|s| dispatch::dispatches(st, runtime, s))
}

const TS: &str = r#"'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'"#;

async fn load<C: tokio_postgres::GenericClient>(c: &C, st: &AppState) -> anyhow::Result<Vec<Row>> {
    let q = format!(
        "SELECT job_id, owner_sub, app, runtime, site, status, runtime_ref,
                to_char(created_at AT TIME ZONE 'UTC', {TS}) AS arrived,
                to_char(admitted_at AT TIME ZONE 'UTC', {TS}) AS admitted,
                COALESCE(fleet->>'lined' = 'true', false) AS fleet_lined,
                COALESCE((fleet->>'retry_at')::timestamptz > now(), false) AS fleet_backoff,
                CASE WHEN admitted_at IS NULL THEN NULL
                     ELSE extract(epoch FROM now() - admitted_at)::bigint END AS admitted_secs
           FROM jobs.jobs
          WHERE home_hub = $1 AND status IN ('planned','submitted','running')
          ORDER BY created_at, job_id
          LIMIT 5000"
    );
    let rows = c.query(&q, &[&st.settings.hub_id]).await?;
    let mut out = vec![];
    for r in rows {
        let runtime: String = r.get("runtime");
        let site: Option<String> = r.get("site");
        if !in_line(st, &runtime, site.as_deref()) {
            continue;
        }
        if r.get::<_, bool>("fleet_lined") {
            continue; // counted in lum.id's Fleet line (fleet.rs)
        }
        let status: String = r.get("status");
        let admitted: Option<String> = r.get("admitted");
        let rref: Option<String> = r.get("runtime_ref");
        let secs: Option<i64> = r.get("admitted_secs");
        let planned = status == "planned";
        out.push(Row {
            item: Item {
                job_id: r.get("job_id"),
                owner: r.get("owner_sub"),
                running: !planned || admitted.is_some(),
                backoff: planned && admitted.is_none() && r.get::<_, bool>("fleet_backoff"),
            },
            app: r.get("app"),
            runtime,
            site: site.unwrap_or_default(),
            arrived: r.get::<_, Option<String>>("arrived").unwrap_or_default(),
            admitted_at: admitted,
            waiting_since_admit: if planned && rref.is_none() {
                secs
            } else {
                None
            },
        });
    }
    Ok(out)
}

async fn quotas<C: tokio_postgres::GenericClient>(c: &C) -> HashMap<String, i64> {
    let Ok(rows) = c
        .query(
            "SELECT owner_sub, max_concurrent FROM jobs.quotas WHERE max_concurrent IS NOT NULL",
            &[],
        )
        .await
    else {
        return HashMap::new();
    };
    rows.iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, i32>(1) as i64))
        .collect()
}

/// Report the line to lum.id; returns the supply and the jobs cancelled on
/// the Services page. Any failure: the last fresh answer, else local (fail open).
async fn report(st: &AppState, rows: &[Row]) -> (Supply, Vec<(Uuid, String)>) {
    let secret = st.settings.bridge_secret.as_str();
    if secret.is_empty() {
        return (supply_now(), vec![]);
    }
    let items: Vec<Value> = rows
        .iter()
        .map(|r| {
            let mut v = json!({
                "job_id": r.item.job_id.to_string(),
                "sub": r.item.owner,
                "app": r.app,
                "runtime": r.runtime,
                "site": r.site,
                "state": if r.item.running { "running" } else { "waiting" },
                "arrived": r.arrived,
            });
            if let Some(a) = &r.admitted_at {
                v["admitted_at"] = json!(a);
            }
            v
        })
        .collect();
    let resp = st
        .http
        .post(format!(
            "{}/api/v1/internal/warehouse-line",
            st.settings.bridge_url.trim_end_matches('/')
        ))
        .header("X-Bridge-Secret", secret)
        .json(&json!({"hub": st.settings.hub_id, "items": items}))
        .timeout(Duration::from_secs(3))
        .send()
        .await;
    let body = match resp {
        Ok(r) if r.status().is_success() => r.json::<Value>().await.ok(),
        _ => None,
    };
    let Some(body) = body else {
        return (supply_now(), vec![]);
    };
    let data = &body["data"];
    let supply = Supply::from_answer(data).unwrap_or_else(Supply::local);
    remember(supply.clone());
    let cancels = data["cancel"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|c| {
                    let id = c["job_id"].as_str()?.parse::<Uuid>().ok()?;
                    Some((
                        id,
                        c["words"]
                            .as_str()
                            .unwrap_or("cancelled in line")
                            .to_string(),
                    ))
                })
                .collect()
        })
        .unwrap_or_default();
    (supply, cancels)
}

/// One dispatcher pass: report, apply cancels, let go of lost admissions,
/// then admit and dispatch whoever's turn it is.
pub async fn pass(st: &AppState) -> anyhow::Result<usize> {
    let rows = {
        let c = st.pool.get().await?;
        load(&**c, st).await?
    };
    let (supply, cancels) = report(st, &rows).await;

    for (job_id, why) in cancels {
        if !rows.iter().any(|r| r.item.job_id == job_id) {
            continue;
        }
        if let Ok(j) = service::job_snapshot(st, job_id).await {
            let status = j["status"].as_str().unwrap_or("");
            if service::can_move(status, "cancelled") {
                let _ = service::transition(
                    st,
                    job_id,
                    "cancelled",
                    None,
                    json!({"by": "lum.id services", "message": why}),
                )
                .await;
                let st2 = st.clone();
                tokio::spawn(async move { dispatch::cancel_at_runtime(&st2, &j).await });
            }
        }
    }
    for r in &rows {
        if r.waiting_since_admit.is_some_and(|s| s > ADMIT_LOST_SECS) {
            let _ = service::transition(
                st,
                r.item.job_id,
                "failed",
                None,
                json!({"by": "hub", "message": "the hub stopped before handing this job to its runtime; submit it again"}),
            )
            .await;
        }
    }

    // Admit under one lock per hub, so two replicas never admit past the cap.
    let admitted = {
        let mut c = st.pool.get().await?;
        let tx = c.transaction().await?;
        let got: bool = tx
            .query_one(
                "SELECT pg_try_advisory_xact_lock(hashtext($1))",
                &[&format!("jobs:line:{}", st.settings.hub_id)],
            )
            .await?
            .get(0);
        if !got {
            return Ok(0);
        }
        let rows = load(&*tx, st).await?;
        let items: Vec<Item> = rows.iter().map(|r| r.item.clone()).collect();
        let q = quotas(&*tx).await;
        let mut out = vec![];
        for id in admit(&items, &supply, &q) {
            let n = tx
                .execute(
                    "UPDATE jobs.jobs SET admitted_at = now(), updated_at = now()
                      WHERE job_id = $1 AND status = 'planned' AND admitted_at IS NULL",
                    &[&id],
                )
                .await?;
            if n == 1 {
                out.push(id);
            }
        }
        tx.commit().await?;
        out
    };
    for id in &admitted {
        let st2 = st.clone();
        let id = *id;
        tokio::spawn(async move { dispatch::dispatch(&st2, id).await });
    }
    Ok(admitted.len())
}

/// A pass soon (on a submit or an end). Many kicks at once make one pass.
static KICKED: AtomicBool = AtomicBool::new(false);

pub fn kick(st: &AppState) {
    if KICKED.swap(true, Ordering::SeqCst) {
        return;
    }
    // Cleared on drop, so a task cancelled mid-sleep (a runtime shutting
    // down) never leaves later kicks ignored.
    struct Clear;
    impl Drop for Clear {
        fn drop(&mut self) {
            KICKED.store(false, Ordering::SeqCst);
        }
    }
    let st = st.clone();
    tokio::spawn(async move {
        let clear = Clear;
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(clear);
        if let Err(e) = pass(&st).await {
            tracing::warn!("jobs: line pass failed: {e:#}");
        }
    });
}

/// A waiting job's place in line, for its readers: `{position, held, words}`.
/// `None` when it is not waiting in this hub's line.
pub async fn describe(st: &AppState, job: &Value) -> Option<Value> {
    if job["status"] != "planned" || !job["admitted_at"].is_null() {
        return None;
    }
    if !in_line(st, job["runtime"].as_str()?, job["site"].as_str()) {
        return None;
    }
    let job_id = job["job_id"].as_str()?.parse::<Uuid>().ok()?;
    let c = st.pool.get().await.ok()?;
    let rows = load(&**c, st).await.ok()?;
    let items: Vec<Item> = rows.into_iter().map(|r| r.item).collect();
    let q = quotas(&**c).await;
    let s = supply_now();
    let (pos, held) = standing(&items, &s, &q, job_id)?;
    let said = match held {
        "fleet_backoff" => super::fleet::backoff_words(&job["fleet"]),
        _ => None,
    };
    let words = said.unwrap_or_else(|| words(pos, held, &s));
    Some(json!({"position": pos, "held": held, "words": words}))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn it(n: u128, owner: &str, running: bool) -> Item {
        Item {
            job_id: Uuid::from_u128(n),
            owner: owner.into(),
            running,
            backoff: false,
        }
    }

    fn sup(cap: Option<i64>, per_user: i64) -> Supply {
        Supply {
            capacity: cap,
            per_user_running: per_user,
            per_user_line: 16,
            paused: false,
            paused_reason: None,
            title: "Data jobs · home hub".into(),
            from_lumid: true,
        }
    }

    fn ids(v: &[u128]) -> Vec<Uuid> {
        v.iter().map(|n| Uuid::from_u128(*n)).collect()
    }

    #[test]
    fn first_come_first_served_up_to_capacity() {
        let items = [it(1, "a", false), it(2, "b", false), it(3, "c", false)];
        assert_eq!(
            admit(&items, &sup(Some(2), 0), &HashMap::new()),
            ids(&[1, 2])
        );
        assert_eq!(
            admit(&items, &sup(None, 0), &HashMap::new()),
            ids(&[1, 2, 3])
        );
        assert_eq!(admit(&items, &sup(Some(0), 0), &HashMap::new()), ids(&[]));
    }

    #[test]
    fn a_person_at_their_quota_waits_and_the_next_goes_ahead() {
        let items = [it(1, "a", true), it(2, "a", false), it(3, "b", false)];
        assert_eq!(admit(&items, &sup(Some(3), 1), &HashMap::new()), ids(&[3]));
        // Their own earlier jobs count once admitted in the same pass.
        let items = [it(1, "a", false), it(2, "a", false), it(3, "b", false)];
        assert_eq!(
            admit(&items, &sup(Some(3), 1), &HashMap::new()),
            ids(&[1, 3])
        );
    }

    #[test]
    fn full_stops_the_line() {
        let items = [it(1, "a", true), it(2, "b", true), it(3, "c", false)];
        assert_eq!(admit(&items, &sup(Some(2), 0), &HashMap::new()), ids(&[]));
        assert_eq!(
            standing(
                &items,
                &sup(Some(2), 0),
                &HashMap::new(),
                Uuid::from_u128(3)
            ),
            Some((1, "full"))
        );
    }

    #[test]
    fn paused_admits_nothing() {
        let mut s = sup(None, 0);
        s.paused = true;
        s.paused_reason = Some("maintenance".into());
        let items = [it(1, "a", false)];
        assert!(admit(&items, &s, &HashMap::new()).is_empty());
        let (pos, held) = standing(&items, &s, &HashMap::new(), Uuid::from_u128(1)).unwrap();
        assert_eq!(
            words(pos, held, &s),
            "Data jobs · home hub is paused: maintenance"
        );
    }

    #[test]
    fn jobs_quotas_override_the_per_person_limit() {
        let items = [it(1, "a", true), it(2, "a", false), it(3, "a", false)];
        let mut q = HashMap::new();
        assert!(admit(&items, &sup(None, 1), &q).is_empty());
        q.insert("a".to_string(), 3);
        assert_eq!(admit(&items, &sup(None, 1), &q), ids(&[2, 3]));
        q.insert("a".to_string(), 0); // 0 = no limit for them
        assert_eq!(admit(&items, &sup(None, 1), &q), ids(&[2, 3]));
    }

    #[test]
    fn standing_in_words() {
        let items = [it(1, "a", true), it(2, "a", false), it(3, "b", false)];
        let s = sup(Some(5), 1);
        let q = HashMap::new();
        let (pos, held) = standing(&items, &s, &q, Uuid::from_u128(2)).unwrap();
        assert_eq!((pos, held), (1, "your_quota"));
        assert_eq!(
            words(pos, held, &s),
            "waiting for your earlier data jobs to finish (#1 in line for Data jobs · home hub)"
        );
        assert_eq!(
            standing(&items, &s, &q, Uuid::from_u128(3)),
            Some((2, "behind"))
        );
        assert_eq!(standing(&items, &s, &q, Uuid::from_u128(1)), None); // running
    }

    #[test]
    fn a_job_in_fleet_backoff_waits_and_the_next_goes_ahead() {
        let mut held = it(1, "a", false);
        held.backoff = true;
        let items = [held, it(2, "b", false)];
        let s = sup(Some(1), 0);
        assert_eq!(admit(&items, &s, &HashMap::new()), ids(&[2]));
        let (pos, why) = standing(&items, &s, &HashMap::new(), Uuid::from_u128(1)).unwrap();
        assert_eq!((pos, why), (1, "fleet_backoff"));
        assert_eq!(
            words(pos, why, &s),
            "#1 in line for Data jobs · home hub · lum.id's Fleet line asked the hub to wait"
        );
    }

    #[test]
    fn lumid_answers() {
        let s = Supply::from_answer(&json!({"line": true, "capacity": 8, "per_user_running": 4,
            "per_user_line": 16, "paused": false, "title": "Data jobs · home hub"}))
        .unwrap();
        assert_eq!(
            (s.capacity, s.per_user_running, s.per_user_line),
            (Some(8), 4, 16)
        );
        assert!(Supply::from_answer(&json!({"line": false})).is_none());
        let l = Supply::local();
        assert_eq!(l.capacity, None);
        assert!(!l.from_lumid);
    }
}
