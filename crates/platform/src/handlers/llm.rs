//! LLM reverse proxy — OpenAI + Anthropic compatible.
//!
//! Two composed planes select the upstream for every `/v1/*` request:
//!
//!  1. **Federation (F1 mesh core) — the OUTER switch.** When
//!     `LUMID_LLM_FEDERATE` names a configured peer, ALL `/v1/*` traffic is
//!     forwarded to that peer's base URL (the peer serves LLM from ITS own
//!     backends), authenticated with the peer bearer + `X-Lumid-Origin-*`
//!     attribution headers. This precedes and wraps the local plane.
//!
//!  2. **Local backend pool (LLM backend pool) — the local-selection path.**
//!     When `LUMID_LLM_FEDERATE` is NOT set, requests route through the
//!     health-aware, least-loaded `BackendPool`. Non-streaming endpoints retry
//!     across backends on connect failure or HTTP 503; streaming retries on
//!     connect failure only (once the first byte is in flight we can't replay
//!     the SSE stream). An unknown explicit model falls through to the
//!     OpenRouter catch-all when configured.
//!
//! | path                            | shape       | streaming |
//! |---------------------------------|-------------|-----------|
//! | GET  /v1/models                 | OpenAI      | —         |
//! | POST /v1/chat/completions       | OpenAI      | SSE       |
//! | POST /v1/completions            | OpenAI      | SSE       |
//! | POST /v1/embeddings             | OpenAI      | —         |
//! | POST /v1/messages               | Anthropic   | SSE       |
//! | POST /v1/messages/count_tokens  | Anthropic   | —         |
//!
//! When `LUMID_LLM_API_KEY` is set the platform injects `Authorization: Bearer
//! <key>` on all outbound LOCAL upstream calls, enabling use of hosted endpoints
//! like `https://api.anthropic.com` that require a bearer token. For
//! private-network backends leave the key unset and the header is not injected.
//! Federated (peer) hops use the peer bearer instead.

use axum::body::Body;
use axum::extract::{Extension, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::Bytes;
use futures_util::StreamExt;
use serde_json::{json, Value};
use tokio::time::{interval, Duration, MissedTickBehavior};

use crate::auth::Identity;
use crate::config::Peer;
use crate::error::ApiError;
use crate::federation::{OriginIdentity, HDR_APP, HDR_ORIGIN_ROLE, HDR_ORIGIN_SUB};
use crate::state::AppState;

/// SSE comment injected every 15 s while the upstream is silent (queue wait or
/// long reasoning phase). Keeps client-side idle timeouts from firing before the
/// model produces its first content token.
const KEEPALIVE_FRAME: &[u8] = b": keep-alive\n\n";
const KEEPALIVE_INTERVAL_S: u64 = 15;

/// Tracks whether the bytes forwarded so far end on an SSE frame boundary.
///
/// WHY THIS EXISTS. Upstream chunks are relayed verbatim — `bytes_stream()`
/// yields whatever the transport produced (HTTP/2 DATA frames, chunked-encoding
/// chunks, TCP segments), which routinely cuts a single ~300-byte `data:` line
/// in half. The keep-alive timer is periodic wall-clock, not idle-based, and the
/// `select!` is biased, so on any stream longer than 15 s it fires in the next
/// inter-chunk gap — which may land mid-line. Splicing `: keep-alive\n\n` there
/// puts a blank line INSIDE a `data:` payload, and a blank line terminates the
/// SSE frame: the client dispatches the half it has to JSON.parse and gets
/// "Unexpected EOF", then misframes the orphaned tail as well.
///
/// A keep-alive is only ever needed when the upstream is SILENT, and silence by
/// definition follows a completed frame — so refusing to emit one mid-frame
/// costs nothing and removes the corruption entirely.
#[derive(Default)]
struct FrameBoundary {
    /// Last two bytes forwarded, oldest first. A boundary is "\n\n".
    tail: [u8; 2],
    started: bool,
}

impl FrameBoundary {
    /// Record bytes that were just forwarded to the client.
    fn observe(&mut self, b: &[u8]) {
        if b.is_empty() {
            return;
        }
        self.started = true;
        if b.len() >= 2 {
            self.tail = [b[b.len() - 2], b[b.len() - 1]];
        } else {
            self.tail = [self.tail[1], b[0]];
        }
    }

    /// True when it is safe to inject a standalone SSE frame. Nothing sent yet
    /// also counts — the stream is at a boundary by definition.
    fn at_boundary(&self) -> bool {
        !self.started || self.tail == [b'\n', b'\n']
    }
}

// ─────────────────────────────────────────── helpers

/// The model named in a (post-default) request body, if non-empty.
fn model_of(body: &Value) -> Option<String> {
    body.get("model")
        .and_then(|m| m.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Inject the server-configured default `model` when the caller omits it (or
/// leaves it empty/null). Mirrors `_apply_default_model`.
fn apply_default_model(st: &AppState, mut body: Value) -> Value {
    let needs_default = match body.get("model") {
        None | Some(Value::Null) => true,
        Some(Value::String(s)) => s.is_empty(),
        Some(_) => false,
    };
    if needs_default {
        let dm = &st.settings.llm_default_model;
        if !dm.is_empty() {
            if let Value::Object(map) = &mut body {
                map.insert("model".into(), Value::String(dm.clone()));
            }
        }
    }
    body
}

/// `stream: true` → SSE.
fn wants_stream(body: &Value) -> bool {
    matches!(body.get("stream"), Some(Value::Bool(true)))
}

/// Rewrite `model` per `llm_openrouter_model_map` before forwarding to
/// OpenRouter. Local pool ids (e.g. `deepseek-v4-flash`) are not valid
/// OpenRouter ids; sending them verbatim 400s there. Only applied on the
/// OpenRouter path — local-backend requests never see this. A model not in
/// the map (kimi-k3, GLM-5.2, an already-OpenRouter-shaped id) passes through
/// unchanged, since those are already the correct external id.
fn rewrite_model_for_openrouter(st: &AppState, body: &Value) -> Value {
    let Some(local) = model_of(body) else {
        return body.clone();
    };
    let Some(or_id) = st.settings.llm_openrouter_model_map.get(&local) else {
        return body.clone();
    };
    let mut b = body.clone();
    if let Value::Object(map) = &mut b {
        map.insert("model".into(), Value::String(or_id.clone()));
    }
    b
}

/// Whether a request may be sent to OpenRouter as a FALLBACK (local pool
/// unreachable or stalled), as opposed to the bounded roof-overflow.
///
/// Both conditions are required:
///   * an OpenRouter base URL is configured, and
///   * the model appears in `llm_openrouter_model_map`.
///
/// The map is the operator's explicit "this local model has this OpenRouter
/// equivalent" statement, so gating on it keeps the deliberately-removed
/// unknown-model catch-all from creeping back in through the fallback door: a
/// typo'd or unlisted id gets an honest error, never an external bill. It is
/// also required for correctness — our short ids (`deepseek-v4-flash`) are not
/// valid OpenRouter ids and 400 there without the rewrite.
///
/// Pure and separated from AppState so the policy is unit-testable.
fn offload_allowed(
    openrouter_url: &str,
    map: &std::collections::HashMap<String, String>,
    model: Option<&str>,
) -> bool {
    !openrouter_url.is_empty() && model.map(|m| map.contains_key(m)).unwrap_or(false)
}

fn require_object(body: Value) -> Result<Value, ApiError> {
    if body.is_object() {
        Ok(body)
    } else {
        Err(ApiError::BadRequest("request body must be a JSON object".into()))
    }
}

/// Inject the local `llm_api_key` bearer (if set) on an outbound upstream call.
fn add_auth(st: &AppState, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
    if st.settings.llm_api_key.is_empty() {
        req
    } else {
        req.header("Authorization", format!("Bearer {}", st.settings.llm_api_key))
    }
}

/// Inject auth for the OpenRouter catch-all path. Uses `llm_openrouter_key` when
/// set; falls back to `llm_api_key`. Local tailnet backends always use `add_auth`.
fn add_openrouter_auth(st: &AppState, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
    let key = if !st.settings.llm_openrouter_key.is_empty() {
        &st.settings.llm_openrouter_key
    } else {
        &st.settings.llm_api_key
    };
    if key.is_empty() {
        req
    } else {
        req.header("Authorization", format!("Bearer {key}"))
    }
}

fn sse_response(body: Body) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache")
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// The caller's origin identity for a forwarded (federated) `/v1/*` request,
/// from the gated `Identity` in request extensions. Default (empty) when absent
/// — the peer authenticates on the peer bearer regardless; the origin headers
/// are attribution/separation groundwork (F3).
fn origin_of(ident: Option<Extension<Identity>>) -> OriginIdentity {
    ident
        .map(|Extension(i)| OriginIdentity { sub: i.sub, role: i.role })
        .unwrap_or_default()
}

/// Resolve the federation peer for `/v1/*` traffic, if `LUMID_LLM_FEDERATE` is
/// set. `Ok(Some(peer))` ⇒ forward to that peer; `Ok(None)` ⇒ not federating,
/// use the local backend pool; `Err` ⇒ misconfigured (names an unknown peer).
fn federation_peer(st: &AppState) -> Result<Option<Peer>, ApiError> {
    match st.settings.llm_federate.as_deref() {
        None => Ok(None),
        Some(pid) => match st.federation.peer(pid) {
            Some(peer) => Ok(Some(peer.clone())),
            None => Err(ApiError::Unavailable(format!(
                "LUMID_LLM_FEDERATE={pid} names no configured peer (check LUMID_PEERS)"
            ))),
        },
    }
}

// ───────────────────────────────── federation (F1) proxy — peer forward

/// Apply outbound auth for a federated peer hop: the peer bearer + origin
/// headers.
fn apply_peer_auth(
    mut req: reqwest::RequestBuilder,
    st: &AppState,
    peer: &Peer,
    origin: &OriginIdentity,
) -> reqwest::RequestBuilder {
    if !peer.token.is_empty() {
        req = req.header("Authorization", format!("Bearer {}", peer.token));
    }
    req.header(HDR_ORIGIN_SUB, origin.sub.clone())
        .header(HDR_ORIGIN_ROLE, origin.role.clone())
        .header(HDR_APP, st.settings.app_id.clone())
}

/// One-shot proxy to a federation peer (non-streaming). Faithfully relays the
/// peer's status + JSON body (or wraps a non-JSON body).
async fn proxy_json_peer(
    st: &AppState,
    peer: &Peer,
    method: reqwest::Method,
    path: &str,
    body: Option<&Value>,
    origin: &OriginIdentity,
) -> Response {
    let base = peer.base_url.trim_end_matches('/');
    let url = format!("{base}{path}");
    let mut req = st.http.request(method.clone(), &url);
    if let Some(b) = body {
        req = req.json(b);
    }
    req = apply_peer_auth(req, st, peer, origin);
    let resp = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            let status = if e.is_timeout() {
                StatusCode::GATEWAY_TIMEOUT
            } else {
                StatusCode::BAD_GATEWAY
            };
            let detail = if e.is_timeout() {
                "upstream LLM timed out"
            } else {
                tracing::warn!("peer {method} {path} → {} failed: {e}", peer.id);
                "upstream LLM unreachable"
            };
            return (status, Json(json!({ "detail": detail }))).into_response();
        }
    };
    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let bytes = match resp.bytes().await {
        Ok(b) => b,
        Err(e) => {
            tracing::warn!("reading peer {path} body failed: {e}");
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "detail": "upstream LLM unreachable" })),
            )
                .into_response();
        }
    };
    match serde_json::from_slice::<Value>(&bytes) {
        Ok(payload) => (status, Json(payload)).into_response(),
        Err(_) => {
            let raw: String = String::from_utf8_lossy(&bytes).chars().take(1024).collect();
            (status, Json(json!({ "error": "non-json upstream response", "raw": raw }))).into_response()
        }
    }
}

/// Streaming proxy to a federation peer. Uses `http_stream` (connect timeout
/// only — no total timeout) and injects SSE keep-alive frames during silence.
async fn proxy_stream_peer(
    st: &AppState,
    peer: &Peer,
    path: &str,
    body: &Value,
    origin: &OriginIdentity,
) -> Response {
    let base = peer.base_url.trim_end_matches('/');
    let url = format!("{base}{path}");
    let mut req = st.http_stream.post(&url).json(body);
    req = apply_peer_auth(req, st, peer, origin);
    let resp = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!("peer POST {path} → {} stream failed: {e}", peer.id);
            let frame = format!("data: {}\n\ndata: [DONE]\n\n", json!({ "error": "upstream unreachable" }));
            return sse_response(Body::from(frame));
        }
    };
    if resp.status().as_u16() >= 400 {
        let code = resp.status().as_u16();
        let err_text = resp.text().await.unwrap_or_default();
        let err_text: String = err_text.chars().take(1024).collect();
        let frame = format!("data: {}\n\ndata: [DONE]\n\n", json!({ "error": err_text, "status": code }));
        return sse_response(Body::from(frame));
    }
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Bytes>();
    tokio::spawn(async move {
        let mut ka = interval(Duration::from_secs(KEEPALIVE_INTERVAL_S));
        ka.set_missed_tick_behavior(MissedTickBehavior::Delay);
        ka.tick().await;
        let mut upstream = Box::pin(resp.bytes_stream());
        let mut fb = FrameBoundary::default();
        loop {
            tokio::select! {
                biased;
                chunk = upstream.next() => {
                    match chunk {
                        Some(Ok(b)) => {
                            fb.observe(&b);
                            if tx.send(b).is_err() { break; }
                        }
                        _ => break,
                    }
                }
                _ = ka.tick() => {
                    // Never mid-frame — see FrameBoundary.
                    if fb.at_boundary() && tx.send(Bytes::from_static(KEEPALIVE_FRAME)).is_err() { break; }
                }
            }
        }
    });
    let body_stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|b| (Ok::<Bytes, std::convert::Infallible>(b), rx))
    });
    sse_response(Body::from_stream(body_stream))
}

// ───────────────────────────────── local backend pool — non-streaming (retry)

/// Resolve backends for `model`. Returns `Err` (503) when pool is empty and
/// there's no OpenRouter catch-all. Returns `Ok(None)` when OpenRouter should
/// handle the request (model unknown + openrouter configured).
fn resolve(
    st: &AppState,
    model: Option<&str>,
) -> Result<Option<Vec<std::sync::Arc<crate::llm_pool::BackendHandle>>>, ApiError> {
    // CLAUDE NEVER GOES TO OPENROUTER. Claude models (claude-sonnet-*, claude-haiku-*,
    // claude-opus-*, claude-fable-*) are proprietary pooled-account models served by
    // claude-proxy against the Anthropic subscription — they must NEVER fall through
    // to the metered OpenRouter catch-all. claude-proxy already rewrites ordinary
    // users' sonnet/haiku to deepseek-v4-flash before routing, so a `claude-*` reaching
    // lumid-llm is either a direct call or an admin's genuine pooled request — neither
    // belongs on OpenRouter. Refuse it outright (a claude id has no local backend here;
    // the only thing it could ever resolve to is the catch-all). This is what was
    // silently billing metered sonnet on OpenRouter.
    let is_claude = model.map_or(false, |m| m.to_ascii_lowercase().starts_with("claude-"));
    if is_claude {
        return Err(ApiError::Unavailable(
            "Claude models are served by the Anthropic pool via claude-proxy, not here — refusing (never OpenRouter)".into(),
        ));
    }

    let backends = st.llm_pool.backends_for(model);
    if !backends.is_empty() {
        // Overflow to OpenRouter when EVERY local backend for this model is at its
        // concurrency roof (healthy but saturated) AND OpenRouter is configured.
        // Rationale: piling onto the saturated on-prem GB10 pushes it into the
        // saturation-tipping-into-prefill-stall regime (many concurrent users evict
        // each other's prefix cache and every turn pays cold prefill). Sending the
        // overflow to the metered OpenRouter version is a deliberate availability
        // trade: the on-prem roof is the guardrail, OpenRouter absorbs the peak.
        let all_at_roof = st.settings.llm_backend_max_concurrency > 0
            && backends.iter().all(|h| h.at_roof());
        // ALSO overflow when every local backend for this model is UNHEALTHY —
        // the circuit breaker has opened on all of them (repeated connect
        // failures), so the pool has nothing that can actually serve the request.
        //
        // backends_for() deliberately returns unhealthy handles as last-resort
        // retry candidates rather than an empty list, which meant this case never
        // reached the overflow check: resolve() returned Ok(Some(dead_backends)),
        // the proxy tried them, they all failed, and the caller got
        // "all LLM backends unavailable" — with a configured, healthy OpenRouter
        // offload sitting right there unused. The offload existed only for the
        // saturation case and did nothing for the outage case, which is the one
        // where it matters most.
        //
        // This is NOT the removed unknown-model catch-all: it only fires for a
        // model that HAS local backends configured, i.e. one we deliberately
        // host. An unlisted/typo'd model still gets an empty pool and the hard
        // error below, so no external bill can be run up on a model we do not
        // serve.
        let all_unhealthy = backends.iter().all(|h| !h.is_healthy());
        if (all_at_roof || all_unhealthy) && !st.llm_pool.openrouter_url.is_empty() {
            tracing::warn!(
                "llm resolve: model={:?} all {} local backends {} — overflowing to OpenRouter",
                model,
                backends.len(),
                if all_unhealthy { "UNHEALTHY" } else { "at concurrency roof" }
            );
            return Ok(None); // caller will proxy to openrouter_url
        }
        return Ok(Some(backends));
    }
    // An explicit model with NO local backend at all is refused, not sent to
    // OpenRouter. A blanket "unknown model -> catch-all" was tried during the
    // gx10-db5e outage and reverted on operator instruction: it silently bills
    // ANY typo'd or unlisted model id to the metered OpenRouter account, and an
    // outage (0 healthy local backends) would 502 quietly as a real response
    // instead of loudly as an error. OpenRouter is reached ONLY via the bounded
    // roof-overflow above (a KNOWN, configured model whose local backends are
    // all saturated) — never for a model absent from `llm_backends` entirely.
    Err(ApiError::Unavailable(
        "LLM backend not configured (LUMID_LLM_BACKEND_URL is empty)".into(),
    ))
}

/// Forward a non-streaming request. Tries backends in least-loaded-first order;
/// retries on connect failure or HTTP 503 (overloaded / not-yet-ready).
/// Short-circuits on any other status (4xx, 5xx except 503).
async fn proxy_json(
    st: &AppState,
    backends: &[std::sync::Arc<crate::llm_pool::BackendHandle>],
    method: reqwest::Method,
    path: &str,
    body: Option<&Value>,
) -> Response {
    let mut last_err: Option<Response> = None;

    for handle in backends {
        let _guard = handle.acquire();
        let url = format!("{}{path}", handle.url);
        let mut req = st.http.request(method.clone(), &url);
        if let Some(b) = body {
            req = req.json(b);
        }
        req = add_auth(st, req);

        let upstream = match req.send().await {
            Ok(r) => r,
            Err(e) => {
                // Distinguish SLOW from BROKEN. `st.http` carries a total-request
                // timeout, and a large prefill on the GB10 can legitimately exceed
                // it. Charging that to the circuit breaker marks a healthy backend
                // dead after 3 slow requests, which then diverts everything —
                // including work it could still serve — and re-plays each timed-out
                // request against the next backend from scratch. Only a genuine
                // connect/transport failure opens the circuit.
                if e.is_timeout() {
                    tracing::warn!(
                        "llm {method} {path} → {} timed out (slow, not unhealthy)",
                        handle.url
                    );
                    last_err = Some((
                        StatusCode::GATEWAY_TIMEOUT,
                        Json(json!({ "detail": "upstream LLM timed out" })),
                    )
                        .into_response());
                } else {
                    handle.on_connect_err();
                    tracing::warn!("llm {method} {path} → {} connect failed: {e}", handle.url);
                    last_err = Some((
                        StatusCode::BAD_GATEWAY,
                        Json(json!({ "detail": "upstream LLM unreachable" })),
                    )
                        .into_response());
                }
                continue; // try next backend
            }
        };

        let status = upstream.status();
        if status.as_u16() == 503 {
            // Overloaded — try next backend before giving up.
            handle.on_connect_err();
            tracing::warn!("llm {method} {path} → {} 503, retrying", handle.url);
            last_err = Some((
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "detail": "upstream LLM overloaded" })),
            )
                .into_response());
            continue;
        }

        handle.on_connect_ok();
        let ax_status = StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
        let bytes = match upstream.bytes().await {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("llm reading body from {}: {e}", handle.url);
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({ "detail": "upstream LLM body truncated" })),
                )
                    .into_response();
            }
        };
        return match serde_json::from_slice::<Value>(&bytes) {
            Ok(payload) => (ax_status, Json(payload)).into_response(),
            Err(_) => {
                let raw: String = String::from_utf8_lossy(&bytes).chars().take(1024).collect();
                (ax_status, Json(json!({ "error": "non-json upstream response", "raw": raw })))
                    .into_response()
            }
        };
    }

    // Every local backend failed. Try the configured OpenRouter offload before
    // reporting an outage — same reasoning as the streaming path.
    let model = body.and_then(model_of);
    if offload_allowed(
        &st.llm_pool.openrouter_url,
        &st.settings.llm_openrouter_model_map,
        model.as_deref(),
    ) {
        tracing::warn!("llm {path}: all local backends unreachable — falling back to OpenRouter");
        let rewritten = body.map(|b| rewrite_model_for_openrouter(st, b));
        return proxy_json_openrouter(st, method, path, rewritten.as_ref()).await;
    }

    last_err.unwrap_or_else(|| {
        (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "detail": "all LLM backends unavailable" })),
        )
            .into_response()
    })
}

/// Forward to the OpenRouter catch-all (non-streaming).
async fn proxy_json_openrouter(st: &AppState, method: reqwest::Method, path: &str, body: Option<&Value>) -> Response {
    let base = &st.llm_pool.openrouter_url;
    let url = format!("{base}{path}");
    let mut req = st.http.request(method.clone(), &url);
    if let Some(b) = body {
        req = req.json(b);
    }
    req = add_openrouter_auth(st, req);
    match req.send().await {
        Ok(r) => {
            let status = StatusCode::from_u16(r.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            match r.bytes().await {
                Ok(b) => match serde_json::from_slice::<Value>(&b) {
                    Ok(v) => (status, Json(v)).into_response(),
                    Err(_) => {
                        let raw: String = String::from_utf8_lossy(&b).chars().take(1024).collect();
                        (status, Json(json!({ "error": "non-json", "raw": raw }))).into_response()
                    }
                },
                Err(_) => (StatusCode::BAD_GATEWAY, Json(json!({ "detail": "openrouter body error" }))).into_response(),
            }
        }
        Err(e) => {
            tracing::warn!("openrouter {method} {path} failed: {e}");
            (StatusCode::BAD_GATEWAY, Json(json!({ "detail": "openrouter unreachable" }))).into_response()
        }
    }
}

// ───────────────────────────── local backend pool — streaming (retry on connect)

/// Forward a streaming request. Tries backends in order; retries on connect
/// failure before any bytes have been sent to the client. Once streaming starts,
/// no retry is possible.
async fn proxy_stream(
    st: &AppState,
    backends: &[std::sync::Arc<crate::llm_pool::BackendHandle>],
    path: &str,
    body: &Value,
) -> Response {
    for handle in backends {
        let guard = handle.acquire();
        let url = format!("{}{path}", handle.url);
        let req = add_auth(st, st.http_stream.post(&url).json(body));

        // TTFB GUARD. vLLM withholds response headers until prefill completes, so
        // awaiting the headers IS waiting for the first token. A large transcript
        // (the turn right after an agent or a shell command) can spend well over a
        // minute there while the backend is perfectly healthy and nowhere near its
        // concurrency roof — so neither the health check nor the roof overflow
        // fires, and the client simply times out with nothing to show.
        //
        // Nothing has been written to the client yet at this point, so the request
        // can still be re-routed transparently. Give up on the local backend and
        // let the caller reach OpenRouter instead.
        let ttfb = st.settings.llm_local_ttfb_timeout_s;
        let send_result = if ttfb > 0 {
            match tokio::time::timeout(Duration::from_secs(ttfb), req.send()).await {
                Ok(r) => r,
                Err(_) => {
                    // NOT on_connect_err: the backend is not broken, it is slow.
                    // Tripping the circuit here would mark a healthy GB10 dead.
                    tracing::warn!(
                        "llm stream POST {path} → {} produced no response headers in {ttfb}s \
                         (prefill stall) — abandoning local backend",
                        handle.url
                    );
                    drop(guard);
                    return stream_openrouter_fallback(st, path, body, "local prefill stall").await;
                }
            }
        } else {
            req.send().await
        };

        let upstream = match send_result {
            Ok(r) => r,
            Err(e) => {
                handle.on_connect_err();
                tracing::warn!("llm stream POST {path} → {} connect failed: {e}", handle.url);
                continue;
            }
        };

        if upstream.status().as_u16() == 503 {
            handle.on_connect_err();
            tracing::warn!("llm stream POST {path} → {} 503, retrying", handle.url);
            continue;
        }

        if upstream.status().as_u16() >= 400 {
            handle.on_connect_ok();
            let code = upstream.status().as_u16();
            let text = upstream.text().await.unwrap_or_default();
            let text: String = text.chars().take(1024).collect();
            let frame = format!("data: {}\n\ndata: [DONE]\n\n", json!({ "error": text, "status": code }));
            return sse_response(Body::from(frame));
        }

        handle.on_connect_ok();
        // Connected successfully — stream. The guard is moved into the spawn
        // so inflight stays incremented until the upstream is exhausted.
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Bytes>();
        tokio::spawn(async move {
            let _guard = guard; // holds inflight until stream ends
            let mut ka = interval(Duration::from_secs(KEEPALIVE_INTERVAL_S));
            ka.set_missed_tick_behavior(MissedTickBehavior::Delay);
            ka.tick().await;
            let mut upstream = Box::pin(upstream.bytes_stream());
            let mut fb = FrameBoundary::default();
            loop {
                tokio::select! {
                    biased;
                    chunk = upstream.next() => {
                        match chunk {
                            Some(Ok(b)) => {
                                fb.observe(&b);
                                if tx.send(b).is_err() { break; }
                            }
                            _ => break,
                        }
                    }
                    _ = ka.tick() => {
                        // Never mid-frame — see FrameBoundary.
                        if fb.at_boundary() && tx.send(Bytes::from_static(KEEPALIVE_FRAME)).is_err() { break; }
                    }
                }
            }
        });

        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|b| (Ok::<Bytes, std::convert::Infallible>(b), rx))
        });
        return sse_response(Body::from_stream(stream));
    }

    // Every local backend failed to connect. Before surfacing an outage, try the
    // OpenRouter offload — it is configured precisely so a dead on-prem fleet is
    // not a user-visible outage. Nothing has been written to the client yet.
    stream_openrouter_fallback(st, path, body, "all local backends unreachable").await
}

/// Last-resort OpenRouter hop for the streaming path, used when the local pool
/// cannot serve the request (unreachable, or stalled in prefill).
///
/// Refuses to invent an offload for a model we do not deliberately host: the
/// model must be present in `llm_openrouter_model_map`. That map is the operator's
/// explicit statement of "this local model has this OpenRouter equivalent", and
/// gating on it keeps the removed unknown-model catch-all from creeping back in —
/// an unlisted or typo'd id still gets an honest error instead of an external bill.
async fn stream_openrouter_fallback(
    st: &AppState,
    path: &str,
    body: &Value,
    why: &str,
) -> Response {
    let model = model_of(body);
    if !offload_allowed(
        &st.llm_pool.openrouter_url,
        &st.settings.llm_openrouter_model_map,
        model.as_deref(),
    ) {
        tracing::warn!(
            "llm stream {path}: {why} and no OpenRouter offload is configured for model={:?}",
            model_of(body)
        );
        let frame = format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({ "error": format!("all LLM backends unavailable ({why})") })
        );
        return sse_response(Body::from(frame));
    }
    tracing::warn!("llm stream {path}: {why} — falling back to OpenRouter");
    let rewritten = rewrite_model_for_openrouter(st, body);
    proxy_stream_openrouter(st, path, &rewritten).await
}

async fn proxy_stream_openrouter(st: &AppState, path: &str, body: &Value) -> Response {
    let base = &st.llm_pool.openrouter_url;
    let url = format!("{base}{path}");
    let req = add_openrouter_auth(st, st.http_stream.post(&url).json(body));
    match req.send().await {
        Ok(upstream) if upstream.status().as_u16() < 400 => {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Bytes>();
            tokio::spawn(async move {
                let mut ka = interval(Duration::from_secs(KEEPALIVE_INTERVAL_S));
                ka.set_missed_tick_behavior(MissedTickBehavior::Delay);
                ka.tick().await;
                let mut stream = Box::pin(upstream.bytes_stream());
                let mut fb = FrameBoundary::default();
                loop {
                    tokio::select! {
                        biased;
                        chunk = stream.next() => match chunk {
                            Some(Ok(b)) => {
                                fb.observe(&b);
                                if tx.send(b).is_err() { break; }
                            }
                            _ => break,
                        },
                        _ = ka.tick() => {
                            // Never mid-frame — see FrameBoundary.
                            if fb.at_boundary() && tx.send(Bytes::from_static(KEEPALIVE_FRAME)).is_err() { break; }
                        }
                    }
                }
            });
            let body_stream = futures_util::stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|b| (Ok::<Bytes, std::convert::Infallible>(b), rx))
            });
            sse_response(Body::from_stream(body_stream))
        }
        Ok(r) => {
            let code = r.status().as_u16();
            let text = r.text().await.unwrap_or_default();
            let frame = format!("data: {}\n\ndata: [DONE]\n\n", json!({ "error": text, "status": code }));
            sse_response(Body::from(frame))
        }
        Err(e) => {
            tracing::warn!("openrouter stream {path} failed: {e}");
            let frame = format!("data: {}\n\ndata: [DONE]\n\n", json!({ "error": "openrouter unreachable" }));
            sse_response(Body::from(frame))
        }
    }
}

// ─────────────────────────────────────────── dispatch (outer federation switch)

/// Dispatch a non-streaming `/v1/*` request. Federation is the outer switch:
/// forward to the peer when `llm_federate` is set, else use the local pool /
/// OpenRouter catch-all.
async fn dispatch_json(
    st: &AppState,
    ident: Option<Extension<Identity>>,
    method: reqwest::Method,
    path: &str,
    body: &Value,
) -> Response {
    match federation_peer(st) {
        Err(e) => e.into_response(),
        Ok(Some(peer)) => {
            proxy_json_peer(st, &peer, method, path, Some(body), &origin_of(ident)).await
        }
        Ok(None) => match resolve(st, model_of(body).as_deref()) {
            Err(e) => e.into_response(),
            Ok(None) => {
                let body = rewrite_model_for_openrouter(st, body);
                proxy_json_openrouter(st, method, path, Some(&body)).await
            }
            Ok(Some(backends)) => proxy_json(st, &backends, method, path, Some(body)).await,
        },
    }
}

/// Dispatch a streaming `/v1/*` request. Same outer federation switch as
/// `dispatch_json`.
async fn dispatch_stream(
    st: &AppState,
    ident: Option<Extension<Identity>>,
    path: &str,
    body: &Value,
) -> Response {
    match federation_peer(st) {
        Err(e) => e.into_response(),
        Ok(Some(peer)) => proxy_stream_peer(st, &peer, path, body, &origin_of(ident)).await,
        Ok(None) => match resolve(st, model_of(body).as_deref()) {
            Err(e) => e.into_response(),
            Ok(None) => {
                let body = rewrite_model_for_openrouter(st, body);
                proxy_stream_openrouter(st, path, &body).await
            }
            Ok(Some(backends)) => proxy_stream(st, &backends, path, body).await,
        },
    }
}

// ─────────────────────────────────────────── route handlers

/// GET /v1/models — federated: forward to the peer verbatim. Local: aggregate
/// the `data` list across every configured backend (primary + pool +
/// openrouter), deduped by model id. Best-effort: a backend that errors is
/// skipped. 503 only when nothing is configured.
pub async fn list_models(
    ident: Option<Extension<Identity>>,
    State(st): State<AppState>,
) -> Response {
    // Federation default-route: forward `/v1/models` to the peer verbatim.
    match federation_peer(&st) {
        Err(e) => return e.into_response(),
        Ok(Some(peer)) => {
            return proxy_json_peer(
                &st,
                &peer,
                reqwest::Method::GET,
                "/v1/models",
                None,
                &origin_of(ident),
            )
            .await;
        }
        Ok(None) => {}
    }

    // Distinct backend base URLs, primary first.
    let mut bases: Vec<String> = Vec::new();
    let primary = st.settings.llm_backend_url.trim_end_matches('/').to_string();
    if !primary.is_empty() {
        bases.push(primary);
    }
    for h in &st.llm_pool.all {
        if !bases.contains(&h.url) {
            bases.push(h.url.clone());
        }
    }
    if !st.llm_pool.openrouter_url.is_empty() {
        let or = st.llm_pool.openrouter_url.trim_end_matches('/').to_string();
        if !bases.contains(&or) {
            bases.push(or);
        }
    }
    if bases.is_empty() {
        return ApiError::Unavailable("LLM backend not configured".into()).into_response();
    }
    if bases.len() == 1 {
        return proxy_json(
            &st,
            &st.llm_pool.backends_for(None),
            reqwest::Method::GET,
            "/v1/models",
            None,
        )
        .await;
    }
    let mut data: Vec<Value> = Vec::new();
    let mut seen = std::collections::HashSet::<String>::new();
    for base in &bases {
        let mut req = st.http.get(format!("{base}/v1/models"));
        if !st.settings.llm_api_key.is_empty() {
            req = req.header("Authorization", format!("Bearer {}", st.settings.llm_api_key));
        }
        let r = match req.send().await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!("list_models: {base} unreachable: {e}");
                continue;
            }
        };
        let v: Value = match r.json().await {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!("list_models: {base} json error: {e}");
                continue;
            }
        };
        if let Some(arr) = v.get("data").and_then(|d| d.as_array()) {
            for m in arr {
                let id = m.get("id").and_then(|i| i.as_str()).unwrap_or("").to_string();
                if seen.insert(id) {
                    let mut m = m.clone();
                    // Normalize across serving stacks: vLLM advertises
                    // `max_model_len`; llama.cpp reports the per-slot window
                    // as `meta.n_ctx` instead. Surface the same field for
                    // both so catalog consumers get one shape.
                    // llama.cpp emits the key as an explicit JSON null — treat
                    // null the same as absent.
                    if m.get("max_model_len").map_or(true, |v| v.is_null()) {
                        if let Some(n_ctx) = m
                            .get("meta")
                            .and_then(|meta| meta.get("n_ctx"))
                            .and_then(|n| n.as_i64())
                        {
                            if let Some(obj) = m.as_object_mut() {
                                obj.insert("max_model_len".into(), json!(n_ctx));
                            }
                        }
                    }
                    data.push(m);
                }
            }
        }
    }
    Json(json!({ "object": "list", "data": data })).into_response()
}

/// POST /v1/chat/completions
pub async fn chat_completions(
    ident: Option<Extension<Identity>>,
    State(st): State<AppState>,
    body: Json<Value>,
) -> Response {
    let body = match require_object(body.0) {
        Ok(b) => apply_default_model(&st, b),
        Err(e) => return e.into_response(),
    };
    if wants_stream(&body) {
        dispatch_stream(&st, ident, "/v1/chat/completions", &body).await
    } else {
        dispatch_json(&st, ident, reqwest::Method::POST, "/v1/chat/completions", &body).await
    }
}

/// POST /v1/completions
pub async fn completions(
    ident: Option<Extension<Identity>>,
    State(st): State<AppState>,
    body: Json<Value>,
) -> Response {
    let body = match require_object(body.0) {
        Ok(b) => apply_default_model(&st, b),
        Err(e) => return e.into_response(),
    };
    if wants_stream(&body) {
        dispatch_stream(&st, ident, "/v1/completions", &body).await
    } else {
        dispatch_json(&st, ident, reqwest::Method::POST, "/v1/completions", &body).await
    }
}

/// POST /v1/embeddings (non-streaming)
pub async fn embeddings(
    ident: Option<Extension<Identity>>,
    State(st): State<AppState>,
    body: Json<Value>,
) -> Response {
    let body = match require_object(body.0) {
        Ok(b) => apply_default_model(&st, b),
        Err(e) => return e.into_response(),
    };
    dispatch_json(&st, ident, reqwest::Method::POST, "/v1/embeddings", &body).await
}

// -------------------------------------------------------------- Anthropic

/// POST /v1/messages
pub async fn messages(
    ident: Option<Extension<Identity>>,
    State(st): State<AppState>,
    body: Json<Value>,
) -> Response {
    let body = match require_object(body.0) {
        Ok(b) => apply_default_model(&st, b),
        Err(e) => return e.into_response(),
    };
    if wants_stream(&body) {
        dispatch_stream(&st, ident, "/v1/messages", &body).await
    } else {
        dispatch_json(&st, ident, reqwest::Method::POST, "/v1/messages", &body).await
    }
}

/// POST /v1/messages/count_tokens (non-streaming)
pub async fn count_tokens(
    ident: Option<Extension<Identity>>,
    State(st): State<AppState>,
    body: Json<Value>,
) -> Response {
    let body = match require_object(body.0) {
        Ok(b) => apply_default_model(&st, b),
        Err(e) => return e.into_response(),
    };
    dispatch_json(&st, ident, reqwest::Method::POST, "/v1/messages/count_tokens", &body).await
}

#[cfg(test)]
mod frame_boundary_tests {
    use super::FrameBoundary;

    /// A keep-alive may be injected before anything has been sent.
    #[test]
    fn empty_stream_is_at_boundary() {
        assert!(FrameBoundary::default().at_boundary());
    }

    /// After a COMPLETE SSE frame the stream is at a boundary.
    #[test]
    fn complete_frame_is_at_boundary() {
        let mut fb = FrameBoundary::default();
        fb.observe(b"data: {\"a\":1}\n\n");
        assert!(fb.at_boundary());
    }

    /// Mid-line — the case that used to splice ": keep-alive\n\n" into a JSON
    /// payload and make the client throw "Unexpected EOF".
    #[test]
    fn mid_line_is_not_at_boundary() {
        let mut fb = FrameBoundary::default();
        fb.observe(b"data: {\"id\":\"chatcmpl-x\",\"cho");
        assert!(!fb.at_boundary(), "must refuse to inject a keep-alive mid-frame");
    }

    /// A frame whose terminating blank line is split across two chunks must
    /// still be recognised as a boundary once both halves are forwarded.
    #[test]
    fn boundary_split_across_chunks() {
        let mut fb = FrameBoundary::default();
        fb.observe(b"data: {\"a\":1}\n");
        assert!(!fb.at_boundary(), "one newline is end-of-line, not end-of-frame");
        fb.observe(b"\n");
        assert!(fb.at_boundary(), "the second newline completes the frame");
    }

    /// Single-byte chunks must not corrupt the two-byte tail tracking.
    #[test]
    fn single_byte_chunks_track_correctly() {
        let mut fb = FrameBoundary::default();
        for b in b"data: x\n\n" {
            fb.observe(&[*b]);
        }
        assert!(fb.at_boundary());
        fb.observe(b"d");
        assert!(!fb.at_boundary());
    }

    /// An empty chunk must not be mistaken for progress.
    #[test]
    fn empty_chunk_is_ignored() {
        let mut fb = FrameBoundary::default();
        fb.observe(b"data: partial");
        fb.observe(b"");
        assert!(!fb.at_boundary());
    }
}

#[cfg(test)]
mod offload_policy_tests {
    use super::offload_allowed;
    use std::collections::HashMap;

    fn map() -> HashMap<String, String> {
        let mut m = HashMap::new();
        m.insert("deepseek-v4-flash".to_string(), "deepseek/deepseek-v4-flash-0731".to_string());
        m
    }

    const OR: &str = "https://openrouter.ai/api";

    /// The deliberately-hosted model with a configured equivalent may offload.
    #[test]
    fn mapped_model_may_offload() {
        assert!(offload_allowed(OR, &map(), Some("deepseek-v4-flash")));
    }

    /// The removed unknown-model catch-all must NOT come back through the
    /// fallback door. An unlisted or typo'd id is an error, never a bill.
    #[test]
    fn unmapped_model_may_not_offload() {
        assert!(!offload_allowed(OR, &map(), Some("totally-nonexistent-model-xyz")));
        assert!(!offload_allowed(OR, &map(), Some("deepseek-v4-flashh")));
        assert!(!offload_allowed(OR, &map(), Some("kimi-k3")));
    }

    /// Claude ids never reach here (resolve() refuses them earlier), but the
    /// policy must independently refuse them too — defence in depth against a
    /// pooled-account model being billed externally.
    #[test]
    fn claude_model_may_not_offload() {
        assert!(!offload_allowed(OR, &map(), Some("claude-sonnet-5")));
        assert!(!offload_allowed(OR, &map(), Some("claude-opus-5")));
    }

    /// No OpenRouter configured: never offload, whatever the model.
    #[test]
    fn no_openrouter_url_means_no_offload() {
        assert!(!offload_allowed("", &map(), Some("deepseek-v4-flash")));
    }

    /// A body with no model cannot be offloaded — we would not know what to ask for.
    #[test]
    fn missing_model_may_not_offload() {
        assert!(!offload_allowed(OR, &map(), None));
    }

    /// An empty map disables the fallback entirely, which is the safe default
    /// for a deployment that has not opted in.
    #[test]
    fn empty_map_disables_offload() {
        assert!(!offload_allowed(OR, &HashMap::new(), Some("deepseek-v4-flash")));
    }
}
