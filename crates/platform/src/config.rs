//! Runtime configuration, read from env vars.
//!
//! The crate is `lumid-platform`, so every platform setting is read as
//! `LUMID_<NAME>`. The platform names no app in its config namespace.
//! App-specific config (provider keys, etc.) is named by the app, not here
//! (e.g. `my_ext::cfg`).

use std::env;

/// Read a platform setting by its bare NAME (no prefix): `LUMID_<NAME>`.
pub fn env_var(name: &str) -> Option<String> {
    env::var(format!("LUMID_{name}")).ok()
}

fn env_str(name: &str, default: &str) -> String {
    env_var(name).unwrap_or_else(|| default.to_string())
}

fn env_u32(name: &str, default: u32) -> u32 {
    env_var(name).and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn env_u64(name: &str, default: u64) -> u64 {
    env_var(name).and_then(|v| v.parse().ok()).unwrap_or(default)
}

/// A federation peer: another lumid-data instance this one can forward
/// reads / LLM calls to. Part of the F1 mesh core (see the "federated multi-app
/// mesh" design). `token` is the bearer the peer accepts on its own gated
/// routes — a local key on the peer labelled e.g. `peer:<id>` / `sync:<id>`,
/// reusing the existing local-key auth path (no new scheme).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Peer {
    /// Short peer id (the key in `LUMID_PEERS`), e.g. `primary`.
    pub id: String,
    /// Base URL of the peer's HTTP surface, no trailing slash (e.g.
    /// `http://findata-primary:8088`). The forwarder appends the identical path.
    pub base_url: String,
    /// Bearer token presented to the peer as `Authorization: Bearer <token>`.
    /// Sourced from `LUMID_PEER_<ID>_TOKEN` (uppercased id). May be empty when
    /// the peer needs no auth (dev / anonymous local key set).
    pub token: String,
}

/// Parse `LUMID_PEERS=id=base_url;id=base_url` into a peer registry, reading each
/// peer's bearer from `LUMID_PEER_<ID>_TOKEN` (id uppercased, non-alnum → `_`).
/// Malformed / empty entries are skipped. The `read_env` closure indirection
/// lets tests inject a fake env without touching the process environment.
fn parse_peers(raw: &str, read_env: &dyn Fn(&str) -> Option<String>) -> Vec<Peer> {
    raw.split(';')
        .filter_map(|e| e.trim().split_once('='))
        .filter_map(|(id, url)| {
            let id = id.trim();
            let url = url.trim().trim_end_matches('/');
            if id.is_empty() || url.is_empty() {
                return None;
            }
            let token_var = format!(
                "PEER_{}_TOKEN",
                id.to_uppercase()
                    .chars()
                    .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
                    .collect::<String>()
            );
            let token = read_env(&token_var).unwrap_or_default();
            Some(Peer { id: id.to_string(), base_url: url.to_string(), token })
        })
        .collect()
}

/// `30` / `30s` / `2m` → seconds (min 1). Unparseable → `default`.
pub fn parse_interval_s(raw: &str, default: u64) -> u64 {
    let raw = raw.trim();
    let secs = raw
        .parse::<u64>()
        .ok()
        .or_else(|| humantime::parse_duration(raw).ok().map(|d| d.as_secs()));
    secs.unwrap_or(default).max(1)
}

#[derive(Clone, Debug)]
pub struct Settings {
    pub db_host: String,
    pub db_port: u16,
    pub db_user: String,
    pub db_password: String,
    pub db_name: String,
    /// Single-tenant pin: when non-empty, every pooled connection starts with
    /// `app.tenant_id` set to this value (via the libpq `options` param), so the
    /// DB role can be a plain NOSUPERUSER/NOBYPASSRLS login and RLS still scopes
    /// it to exactly this tenant. Empty (default) = today's behavior (no GUC set;
    /// the connecting role must itself be BYPASSRLS/superuser to cross RLS, e.g.
    /// the multi-tenant cloud instance that sets `app.tenant_id` per request).
    pub db_tenant_id: String,
    pub pool_max: usize,
    pub statement_timeout_ms: u32,
    pub ohlc_row_cap: i64,
    /// host:port the HTTP server binds to.
    pub bind_addr: String,

    // ClickHouse backend (multi-backend Phase B). Empty `ch_url` disables the
    // CH backend entirely (Phase A behavior — every table resolves to Postgres,
    // a CH approve is rejected 503). When set, the backend registry registers a
    // ClickHouseBackend and tables can be approved onto CH.
    pub ch_url: String,
    pub ch_user: String,
    pub ch_password: String,
    pub ch_database: String,

    // Auth.
    pub lumid_url: String,
    /// The audience this service names when it introspects (`LUMID_AUTH_AUDIENCE`,
    /// default `lumid-data`). lum.id then reports a JWT active only if it was
    /// minted for this audience or for the general `lumid-ecosystem` one, so a
    /// token minted for FlowMesh, Runmesh, Lumilake, … is not a credential here.
    pub lumid_audience: String,
    pub lumid_enabled: bool,
    pub lumid_cache_ttl_s: u64,
    pub lumid_timeout_s: u64,
    /// Raw `LUMID_API_KEYS` value (`key:label,key:label`); parsed in auth.
    pub api_keys_raw: String,

    // Rate limit, "<n>/<unit>" e.g. "600/minute".
    pub rate_limit_anon: String,
    pub rate_limit_authed: String,
    /// Max simultaneous in-flight requests per API key. 0 = unlimited.
    pub max_concurrency_per_key: u32,
    /// Max simultaneous in-flight requests per client IP. 0 = unlimited.
    pub max_concurrency_per_ip: u32,

    // Redis (read-only: quote-snapshot last-tick). Empty disables.
    pub redis_url: String,
    /// Max symbols per /quotes request (mirrors rt_sse_request_syms).
    pub quotes_max_symbols: usize,

    // Blob plane (ingest). Empty `blob_root` disables local-FS blob storage.
    pub blob_root: String,
    pub blob_max_bytes: u64,
    /// Max request-body size for the ingest write routes (`/ingest/*`). axum's
    /// default is 2 MB — too small for batch NDJSON/file ingest — but unbounded
    /// buffering is an OOM/DoS risk, so cap it here. Default 256 MB.
    pub ingest_max_bytes: u64,
    /// Public base URL prefix for served blobs (empty → relative `/blobs/...`).
    pub blob_public_base_url: String,
    /// Object-storage backend selector: `"localfs"` (default) or `"s3"` (S3/MinIO).
    pub blob_backend: String,
    /// S3/MinIO endpoint (e.g. `http://minio:9000`). Used only when `blob_backend=="s3"`.
    pub blob_s3_endpoint: String,
    pub blob_s3_bucket: String,
    pub blob_s3_region: String,
    pub blob_s3_access_key: String,
    pub blob_s3_secret_key: String,

    // Realtime hub (SSE/WS fan-out). The LUMID_RT_* knobs.
    pub rt_heartbeat_sec: u64,
    pub rt_ws_lifetime_syms: u64,
    pub rt_sse_request_syms: usize,
    pub rt_slowclient_queue: usize,
    /// Generic Tier-B/poll cadence (provider-specific slot caps + keys + the
    /// per-provider poll cadences live in the app layer — see my_ext::cfg —
    /// so the platform names no provider).
    pub rt_tier_b_poll_sec: u64,
    pub rt_news_poll_sec: u64,
    /// Redis pub/sub channel KINDS the hub fans out (`<kind>:<key>` channels).
    /// The platform names no domain channel — apps declare their kinds via
    /// `LUMID_RT_CHANNEL_KINDS` (comma-separated). Default `tick,news`.
    pub rt_channel_kinds: Vec<String>,
    /// Enable the synthetic test publisher (dev only).
    pub rt_synthetic: bool,
    /// Symbols to keep subscribed independent of client demand, so their
    /// `last:tick` cache stays warm and `/quotes` returns live ticks even with
    /// no active stream. Comma-separated (`LUMID_RT_WARM_SYMBOLS`). Best for
    /// 24/7 venues (crypto/forex). Empty = demand-gated only (default).
    pub rt_warm_symbols: Vec<String>,

    // LLM reverse proxy. Empty `llm_backend_url` disables the /v1/* routes (503).
    // `llm_backend_url` is the PRIMARY/default backend; `llm_default_model` is the
    // model injected when a request omits one (→ primary).
    pub llm_backend_url: String,
    pub llm_default_model: String,
    /// Additional model→backend routes for the multi-backend `/v1/*` proxy.
    /// Format: `model=url;model=url` (one backend) or `model=url1,url2;…` (round-robin).
    /// A request whose `model` matches one of these is proxied to a backend chosen
    /// round-robin across the URL list; everything else goes to the primary.
    /// `/v1/models` aggregates all backends.
    pub llm_backends: Vec<(String, Vec<String>)>,
    /// Per-backend concurrency roof for the local LLM pool (`LUMID_LLM_BACKEND_MAX_CONCURRENCY`).
    /// When EVERY resolved local backend for a model is at this in-flight roof (healthy
    /// but saturated), the request overflows to the OpenRouter catch-all instead of
    /// piling onto the saturated backend. Protects the on-prem GB10 deepseek from the
    /// saturation-tipping-into-prefill-stall regime. 0 disables the roof (never overflow).
    pub llm_backend_max_concurrency: u32,
    /// Engine-queue roof for the local LLM pool (`LUMID_LLM_BACKEND_QUEUE_ROOF`).
    ///
    /// `llm_backend_max_concurrency` counts only requests THIS process issued, so
    /// it is structurally blind to every other client sharing the same GPU (xpio
    /// loops, mbb-ai, direct callers). Measured 2026-08-23: vLLM reported
    /// `num_requests_running=5, num_requests_waiting=5` — ten queued — while the
    /// in-flight roof still read "room available", so requests were admitted
    /// straight into a ten-deep engine queue and waited 5-9 minutes.
    ///
    /// This roof reads the backend's REAL queue depth from its `/metrics`
    /// (`vllm:num_requests_waiting`) and treats the backend as full once the
    /// queue reaches this value, spilling to OpenRouter immediately instead of
    /// after a timeout. Measured contrast: pre-flight overflow answered in
    /// 4.1-7.8s where locally-queued requests took 5-9 minutes.
    ///
    /// 0 disables the queue roof (in-flight roof still applies). Backends whose
    /// metrics are unreachable or unparseable are never gated by this.
    pub llm_backend_queue_roof: u32,

    /// Prompt-size threshold, in ESTIMATED tokens, below which a chat/completion
    /// request counts as SHORT for routing (`LLM_SHORT_PROMPT_TOKENS`). Short
    /// requests let backends carrying `#short_tier=T&short_roof=N` compete at
    /// tier T while under N in flight (see `llm_pool::BackendHandle::short_tier`).
    /// The estimate is the request body's serialized length / 4 — cheap, and
    /// deliberately conservative for base64 attachments (they read as long and
    /// keep the long-request order). 0 disables: every request is routed as
    /// before, regardless of any `short_*` backend keys.
    pub llm_short_prompt_tokens: u32,

    /// Seconds to wait for the FIRST DATA CHUNK from the local backend before
    /// ALSO issuing the same request to OpenRouter and forwarding whichever
    /// answers first (`LLM_HEDGE_AFTER_S`). 0 = disabled.
    ///
    /// This is a HEDGE, not a switch. The local request is left running, so if
    /// OpenRouter is slow, unreachable, or misconfigured the local answer still
    /// lands -- a slow turn can never become a failed one. That distinction is
    /// the whole point: the previous switch-style guard fired at 45s, returned
    /// an empty stream, and poisoned session transcripts.
    ///
    /// Must be well above a normal cold prefill (~75s at the ~124k mean context,
    /// ~1.65k tok/s) so healthy turns are never hedged. Measured tail: 150-180s.
    pub llm_hedge_after_s: u64,

    /// Max request body accepted on the LLM proxy routes (`LLM_MAX_BODY_BYTES`).
    ///
    /// axum's DefaultBodyLimit is 2 MiB and the LLM routes were never given an
    /// override, so large-context Claude Code turns were rejected with HTTP 413
    /// ("Failed to buffer the request body: length limit exceeded") — a hard
    /// user-facing failure, not a stall. Measured request sizes on this path:
    /// p50 622 KB, p90 1.58 MB, p99 2.08 MB, max 2.16 MB, i.e. the 2 MiB
    /// default was cutting off the top ~1% of real traffic.
    ///
    /// Sized at 8 MiB: ~4x the observed maximum, while staying bounded. The
    /// body is buffered AND parsed into a serde_json::Value, which costs
    /// several times the raw size, so this multiplies against
    /// LUMID_LLM_BACKEND_MAX_CONCURRENCY — do not raise it without raising the
    /// pod memory limit to match.
    pub llm_max_body_bytes: u64,
    /// Catch-all backend URL for any explicitly-specified model that isn't the
    /// primary and isn't in `llm_backends`. When set (e.g. `https://openrouter.ai/api`),
    /// unknown model IDs are forwarded there rather than rejected or sent to local.
    /// Empty (default) = fall through to primary.
    pub llm_openrouter_url: String,
    /// Optional bearer for the OpenRouter catch-all path (`LLM_OPENROUTER_KEY`).
    /// When set, injected instead of `llm_api_key` on calls to `llm_openrouter_url`.
    /// Lets kimi-k3 (direct Moonshot, `llm_api_key`) and GLM-5.2 (OpenRouter,
    /// `llm_openrouter_key`) share the same lumid-llm instance without a key conflict.
    pub llm_openrouter_key: String,
    /// Model-id rewrites applied ONLY on the OpenRouter overflow/catch-all path
    /// (`LUMID_LLM_OPENROUTER_MODEL_MAP`, format `local_id=openrouter_id;…`).
    /// The local pool serves models under our own short names (e.g.
    /// `deepseek-v4-flash`), which are not valid OpenRouter ids — forwarding
    /// them verbatim 400s at OpenRouter. Local-backend requests never consult
    /// this map; it only rewrites the id in the two `proxy_*_openrouter` calls.
    pub llm_openrouter_model_map: std::collections::HashMap<String, String>,
    /// Optional bearer for upstream LLM calls made by the agent loop. When
    /// non-empty, the platform injects `Authorization: Bearer <key>` on the
    /// requests it originates from the agent loop. The `/v1/*` proxy does NOT
    /// inject this key — it forwards client requests verbatim. Required for
    /// hosted endpoints like `https://api.anthropic.com` reached by the agent.
    pub llm_api_key: String,
    /// Schemas the agent's tools surface. If unset, all non-system schemas.
    pub user_schemas: Vec<String>,

    // Retrieval pipeline knobs.
    /// TTL for in-process schema-card cache (seconds). Default 300.
    pub retrieval_card_ttl_s: u64,
    /// Per-session `statement_timeout` for SQL ops (milliseconds). Default 30000.
    pub retrieval_stmt_timeout_ms: u32,
    /// Maximum rows a single SQL op may return before the call is rejected. Default 1_000_000.
    pub retrieval_row_cap: u64,
    /// Object-storage key prefix for materialised retrieval outputs. Default `"retrievals"`.
    pub retrieval_prefix: String,
    /// Number of sample values to include per column in schema cards. Default 5.
    pub retrieval_sample_rows: usize,
    /// Optional Postgres role the retrieval SQL path de-escalates to via
    /// `SET LOCAL ROLE` inside its `READ ONLY` transaction. The platform shares
    /// one connection pool for reads, retrieval, ingest, and admin DDL — so the
    /// pool role itself often has write/DDL (and, in many deployments, is a
    /// superuser). Setting this to a NOSUPERUSER read-only role (e.g. one granted
    /// only `pg_read_all_data`, or scoped per-schema SELECT) confines just the
    /// retrieval/agent SELECTs: it removes the superuser file-read vector
    /// (`pg_read_file`) and makes `user_schemas` a real access boundary when the
    /// role's grants match it. Empty (default) = no `SET ROLE` (current behavior).
    pub retrieval_db_role: String,
    /// `LUMID_RESTRICTED_SCHEMAS` — schema → allow-listed lum.id subs
    /// (`crate::restricted`). Empty = nothing restricted.
    pub restricted_schemas:
        std::collections::BTreeMap<String, std::collections::BTreeSet<String>>,
    /// `LUMID_RESTRICTED_DB_ROLE` — the role allowed callers' retrievals run as;
    /// the only role that can read the restricted data in Postgres.
    pub restricted_db_role: String,

    /// Postgres role a declarative read is de-escalated / re-scoped to (via
    /// `SET LOCAL ROLE` inside a `READ ONLY` transaction) when the endpoint is
    /// flagged `admin_cross_tenant = true` AND the introspected caller role is
    /// `admin`/`super_admin`/`local` (LumidOS admin oversight — Phase D4). The
    /// deployment points this at a NOSUPERUSER role whose RLS visibility spans
    /// tenants (e.g. one NOT pinned to a single `app.tenant_id`, or that a
    /// dedicated cross-tenant RLS policy blesses) — so an admin sees every
    /// tenant's rows for VIEW only, WITHOUT a `bypassrls` grant on the hot DB and
    /// without any field-box fan-out. Empty (default) ⇒ the feature is disabled:
    /// admin callers fall through to the normal self-scoped read path, so behavior
    /// is byte-identical to today. `LUMID_ADMIN_READ_ROLE`.
    pub admin_read_role: String,

    // Multi-user jobs over federated hubs (`crate::jobs`). Off by default:
    // with `jobs_enabled` false nothing is migrated, seeded, or mounted.
    /// `LUMID_JOBS_ENABLED` — create/seed the `jobs` schema at boot.
    pub jobs_enabled: bool,
    /// `LUMID_HUB_ID` — this hub's id (`home`, `nus`, …). The only hub that
    /// writes rows whose `home_hub` equals it. Default `local`.
    pub hub_id: String,
    /// `LUMID_HUB_SITE` — the compute site this hub's data lives at (planner
    /// colocation key). Defaults to `hub_id`.
    pub hub_site: String,
    /// `LUMID_JOBS_ESTATE` — comma list of estate instances (`findata`,
    /// `lumid-data`, `lqt`, `nus`) this hub is home to.
    pub jobs_estate: String,
    /// `LUMID_JOBS_INSTANCE` — the estate instance whose tables THIS
    /// process's SQL sees (job-scope checks on `/retrieve`). Defaults to the
    /// first `LUMID_JOBS_ESTATE` entry.
    pub jobs_instance: String,
    /// `LUMID_JOBS_RUNTIMES_JSON` — where each runtime is reached per site
    /// (`{"lumilake": {"<site>": "<base url>"}}`).
    pub jobs_runtimes_json: String,
    /// `LUMID_BRIDGE_SECRET` — lum.id's `X-Bridge-Secret`, used to mint a
    /// short-lived token for a job's owner when dispatching to its runtime.
    pub bridge_secret: String,
    /// `LUMID_BRIDGE_URL` — where lum.id's internal mint endpoint is reached
    /// (it is not exposed on the public edge). Defaults to `lumid_url`. On a
    /// hub outside the cloud cluster this is a private route to identity.
    pub bridge_url: String,
    /// `LUMID_DATA_FLEET_VIA_IDENTITY` — send fleet-bound jobs (Lumilake,
    /// FlowMesh) through lum.id's Fleet API (`POST /api/v1/me/fleet/jobs` on
    /// `bridge_url`), so they wait once, in the Fleet line. A job that declares
    /// data carries its binding there (lum.id forwards it, identity v0.5.605+).
    /// Default on; `false` sends every job straight to its runtime.
    pub fleet_via_identity: bool,
    /// `LUMID_JOBS_SITES_JSON` — candidate compute sites for the planner
    /// (`[{site, runtimes, ext_egress?, cached_models?}]`).
    pub jobs_sites_json: String,
    /// `LUMID_JOBS_ROUTES_JSON` — this hub's route table (JSON array of
    /// `{route_id, from_site, source_id, kind, url, cred_mode?, max_bytes?, pref?}`).
    pub jobs_routes_json: String,

    // Data-push / sync plane (generic). `enable_sync` (ServeParts) mounts the
    // inbox + admin routes; these knobs drive the optional push helper and the
    // inbox peer gate. Empty `sync_target_url` ⇒ the push helper is a no-op.
    /// Target instance base URL the push helper POSTs to (no trailing slash).
    pub sync_target_url: String,
    /// Bearer token presented to the target's `/sync/apply` (a local key on the
    /// target labelled `sync:<peer>`).
    pub sync_target_token: String,
    /// This instance's peer id, sent as `X-Lumid-Sync-Peer` by the push helper.
    pub sync_peer_id: String,
    /// Inbox allowlist: local-key labels (without the `local:` prefix) permitted
    /// to call `/sync/apply`. Empty ⇒ any label starting with `sync:` is allowed.
    pub sync_peer_labels: Vec<String>,
    /// Rows per push batch (push helper). Default 1000.
    pub sync_batch_rows: u64,
    /// Max delivery attempts before the push helper gives up a batch. Default 5.
    pub sync_max_attempts: u32,
    /// Base backoff (ms) for push retries; doubles per attempt. Default 500.
    pub sync_backoff_ms: u64,

    // Hub-to-hub registry sync (`crate::sync::hub`). Mounted only with
    // `enable_sync` AND `jobs_enabled`; the scheduler runs only on a hub that
    // lists peers (the entrance hub drives both directions).
    /// `LUMID_HUB_SYNC_PEERS` — JSON array of the hubs THIS hub drives:
    /// `[{"hub_id":"nus","base_url":"http://...:5101","key_env":"LUMID_SYNC_KEY_NUS"}]`.
    /// `key_env` names the env var holding the bearer (a local key on the
    /// peer labelled `sync:<this hub id>`); default `LUMID_SYNC_KEY_<HUB_ID>`.
    /// Empty (default) ⇒ no scheduler: this hub only answers its peers.
    pub hub_sync_peers_json: String,
    /// `LUMID_SYNC_INTERVAL` — scheduler period (`30`, `30s`, `2m`). Default 30 s.
    pub hub_sync_interval_s: u64,
    /// `LUMID_HUB_SYNC_OVERLAP_SECS` — each cycle re-reads this far behind its
    /// cursor, so a row whose transaction committed after the cursor passed its
    /// `updated_at` is still delivered (the apply rule makes the re-read a
    /// no-op). Default 120.
    pub hub_sync_overlap_s: u64,
    /// `LUMID_HUB_SMALL_MAX` — largest tenant blob that copies between hubs
    /// (bytes). Default 64 MiB; 0 disables blob copy.
    pub hub_small_max: u64,
    /// `LUMID_HUB_PEER_IDS` — hub ids whose `sync:<id>` key may call this
    /// hub's `/sync/inbox` + `/sync/outbox` (comma list). Empty ⇒ any
    /// `sync:*` local key (the ids in `LUMID_HUB_SYNC_PEERS` are always added).
    /// These ids are refused on the data-plane `/sync/apply`: a hub peer key
    /// carries registry metadata only.
    pub hub_peer_ids: Vec<String>,
    /// `LUMID_HUB_SYNC_CONFINE` — when the jobs plane is on, confine every
    /// `sync:*` local key to the `/sync/*` routes (it otherwise carries the
    /// full `local` role). Default true; `0` turns the confinement off.
    pub hub_sync_confine: bool,
    /// `LUMID_HUB_CATALOG_REFRESH_SECS` — how often this hub republishes its
    /// own tables into `jobs.catalog_mirror` (catalog estimates only, no
    /// scans). Default 600; 0 disables.
    pub hub_catalog_refresh_s: u64,

    // ── Federation / mesh core (F1) ──────────────────────────────────────────
    // The peer-forward plane. When no peers + no `*_federate` are set, behavior
    // is IDENTICAL to a pure-local instance (every knob defaults to off).
    /// This instance's id in the mesh (`LUMID_INSTANCE_ID`). Default `"local"`.
    /// Stamped on forwarded requests (loop guard groundwork for F3) and useful
    /// for logs. F2/F3 tag peers `parent|child|peer` off this identity.
    pub instance_id: String,
    /// The app/tenant this instance serves (`LUMID_APP_ID`, default `"findata"`).
    /// Stamped as `X-Lumid-App` on forwarded requests so a downstream peer can
    /// later enforce per-app separation (F3). MVP: header contract only, no RBAC.
    pub app_id: String,
    /// Federation peers, from `LUMID_PEERS=id=base_url;…` + `LUMID_PEER_<ID>_TOKEN`.
    /// Empty ⇒ no forwarding is possible (pure local).
    pub peers: Vec<Peer>,
    /// Shadow default-route for reads: the peer id (must be in `peers`) that
    /// declarative reads this instance doesn't own are forwarded to. `None`
    /// (unset) ⇒ all reads served locally (unchanged). `LUMID_READ_FEDERATE`.
    pub read_federate: Option<String>,
    /// LLM default-route: the peer id the `/v1/*` proxy targets instead of the
    /// local `llm_backends`. `None` ⇒ local LLM backends (unchanged).
    /// `LUMID_LLM_FEDERATE`.
    pub llm_federate: Option<String>,
    /// TTL (seconds) for the shadow catch-all forward cache — the moka cache
    /// backing `federation::shadow_forward`. Only consulted in shadow mode
    /// (`read_federate` set). `LUMID_SHADOW_CACHE_TTL_S`, default 30.
    pub shadow_cache_ttl_s: u64,
}

impl Settings {
    pub fn from_env() -> Self {
        Settings {
            db_host: env_str("DB_HOST", "127.0.0.1"),
            db_port: env_u32("DB_PORT", 5433) as u16,
            db_user: env_str("DB_USER", "postgres"),
            db_password: env_str("DB_PASSWORD", ""),
            db_name: env_str("DB_NAME", "postgres"),
            db_tenant_id: env_str("DB_TENANT_ID", ""),
            pool_max: env_u32("POOL_MAX", 20) as usize,
            statement_timeout_ms: env_u32("STATEMENT_TIMEOUT_MS", 30000),
            ohlc_row_cap: env_u32("OHLC_ROW_CAP", 200_000) as i64,
            bind_addr: env_str("BIND_ADDR", "0.0.0.0:8088"),
            ch_url: env_str("CLICKHOUSE_URL", ""),
            ch_user: env_str("CLICKHOUSE_USER", "default"),
            ch_password: env_str("CLICKHOUSE_PASSWORD", ""),
            ch_database: env_str("CLICKHOUSE_DB", "default"),
            // Auth-service (Lumid identity) config — named AUTH_* so the env
            // var isn't a doubled prefix under the platform's LUMID_ namespace.
            lumid_url: env_str("AUTH_URL", "https://lum.id"),
            lumid_audience: env_str("AUTH_AUDIENCE", "lumid-data"),
            lumid_enabled: matches!(
                env_str("AUTH_ENABLED", "true").to_lowercase().as_str(),
                "1" | "true" | "yes"
            ),
            lumid_cache_ttl_s: env_u32("AUTH_CACHE_TTL", 300) as u64,
            lumid_timeout_s: env_u32("AUTH_TIMEOUT_S", 5) as u64,
            api_keys_raw: env_str("API_KEYS", ""),
            rate_limit_anon: env_str("RATE_LIMIT_ANON", "60/minute"),
            rate_limit_authed: env_str("RATE_LIMIT_AUTHED", "600/minute"),
            max_concurrency_per_key: env_u32("MAX_CONCURRENCY_PER_KEY", 0),
            max_concurrency_per_ip: env_u32("MAX_CONCURRENCY_PER_IP", 0),
            redis_url: env_str("REDIS_URL", ""),
            quotes_max_symbols: env_u32("RT_SSE_REQUEST_SYMS", 100) as usize,
            blob_root: env_str("BLOB_ROOT", "/app/blobs"),
            blob_max_bytes: env_u64("BLOB_MAX_BYTES", 100 * 1024 * 1024),
            ingest_max_bytes: env_u64("INGEST_MAX_BYTES", 256 * 1024 * 1024),
            blob_public_base_url: env_str("BLOB_PUBLIC_BASE_URL", ""),
            blob_backend: env_str("BLOB_BACKEND", "localfs"),
            blob_s3_endpoint: env_str("BLOB_S3_ENDPOINT", ""),
            blob_s3_bucket: env_str("BLOB_S3_BUCKET", ""),
            blob_s3_region: env_str("BLOB_S3_REGION", "us-east-1"),
            blob_s3_access_key: env_str("BLOB_S3_ACCESS_KEY", ""),
            blob_s3_secret_key: env_str("BLOB_S3_SECRET_KEY", ""),
            rt_heartbeat_sec: env_u32("RT_HEARTBEAT_SEC", 30) as u64,
            rt_ws_lifetime_syms: env_u32("RT_WS_LIFETIME_SYMS", 500) as u64,
            rt_sse_request_syms: env_u32("RT_SSE_REQUEST_SYMS", 100) as usize,
            rt_slowclient_queue: env_u32("RT_SLOWCLIENT_QUEUE", 100) as usize,
            rt_tier_b_poll_sec: env_u32("RT_TIER_B_POLL_SEC", 5) as u64,
            rt_news_poll_sec: env_u32("RT_NEWS_POLL_SEC", 60) as u64,
            rt_channel_kinds: env_str("RT_CHANNEL_KINDS", "tick,news")
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
            rt_synthetic: matches!(
                env_str("RT_SYNTHETIC", "").to_lowercase().as_str(),
                "1" | "true" | "yes"
            ),
            rt_warm_symbols: env_str("RT_WARM_SYMBOLS", "")
                .split(',')
                .map(|s| s.trim().to_uppercase())
                .filter(|s| !s.is_empty())
                .collect(),
            llm_backend_url: env_str("LLM_BACKEND_URL", ""),
            llm_default_model: env_str("LLM_DEFAULT_MODEL", ""),
            llm_backends: env_str("LLM_BACKENDS", "")
                .split(';')
                .filter_map(|e| e.trim().split_once('='))
                .map(|(m, urls_str)| {
                    let urls: Vec<String> = urls_str
                        .split(',')
                        .map(|u| u.trim().trim_end_matches('/').to_string())
                        .filter(|u| !u.is_empty())
                        .collect();
                    (m.trim().to_string(), urls)
                })
                .filter(|(m, urls)| !m.is_empty() && !urls.is_empty())
                .collect(),
            llm_backend_max_concurrency: env_u32("LLM_BACKEND_MAX_CONCURRENCY", 16),
            llm_backend_queue_roof: env_u32("LLM_BACKEND_QUEUE_ROOF", 1),
            llm_short_prompt_tokens: env_u32("LLM_SHORT_PROMPT_TOKENS", 0),
            llm_hedge_after_s: env_u32("LLM_HEDGE_AFTER_S", 0) as u64,
            llm_max_body_bytes: env_u32("LLM_MAX_BODY_BYTES", 8 * 1024 * 1024) as u64,
            llm_openrouter_url: env_str("LLM_OPENROUTER_URL", "")
                .trim_end_matches('/')
                .to_string(),
            llm_openrouter_key: env_str("LLM_OPENROUTER_KEY", ""),
            llm_openrouter_model_map: env_str("LLM_OPENROUTER_MODEL_MAP", "")
                .split(';')
                .filter_map(|e| e.trim().split_once('='))
                .map(|(local, or)| (local.trim().to_string(), or.trim().to_string()))
                .filter(|(local, or)| !local.is_empty() && !or.is_empty())
                .collect(),
            llm_api_key: env_str("LLM_API_KEY", ""),
            user_schemas: env_str("USER_SCHEMAS", "")
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
            retrieval_card_ttl_s: env_u64("RETRIEVAL_CARD_TTL_S", 300),
            retrieval_stmt_timeout_ms: env_u32("RETRIEVAL_STMT_TIMEOUT_MS", 30_000),
            retrieval_row_cap: env_u64("RETRIEVAL_ROW_CAP", 1_000_000),
            retrieval_prefix: env_str("RETRIEVAL_PREFIX", "retrievals"),
            retrieval_sample_rows: env_u32("RETRIEVAL_SAMPLE_ROWS", 5) as usize,
            retrieval_db_role: env_str("RETRIEVAL_DB_ROLE", ""),
            // Malformed = refuse to start: failing open would publish the data.
            restricted_schemas: crate::restricted::parse(&env_str("RESTRICTED_SCHEMAS", ""))
                .unwrap_or_else(|e| panic!("{e}")),
            restricted_db_role: env_str("RESTRICTED_DB_ROLE", ""),
            admin_read_role: env_str("ADMIN_READ_ROLE", ""),
            jobs_enabled: matches!(
                env_str("JOBS_ENABLED", "false").to_lowercase().as_str(),
                "1" | "true" | "yes"
            ),
            hub_id: env_str("HUB_ID", "local"),
            hub_site: env_var("HUB_SITE")
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| env_str("HUB_ID", "local")),
            jobs_estate: env_str("JOBS_ESTATE", ""),
            jobs_routes_json: env_str("JOBS_ROUTES_JSON", ""),
            jobs_sites_json: env_str("JOBS_SITES_JSON", ""),
            jobs_runtimes_json: env_str("JOBS_RUNTIMES_JSON", ""),
            bridge_secret: env_str("BRIDGE_SECRET", ""),
            bridge_url: env_var("BRIDGE_URL")
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| env_str("AUTH_URL", "https://lum.id")),
            fleet_via_identity: matches!(
                env_str("DATA_FLEET_VIA_IDENTITY", "true")
                    .trim()
                    .to_lowercase()
                    .as_str(),
                "1" | "true" | "yes" | "on"
            ),
            jobs_instance: env_var("JOBS_INSTANCE")
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| {
                    env_str("JOBS_ESTATE", "")
                        .split(',')
                        .map(str::trim)
                        .find(|s| !s.is_empty())
                        .unwrap_or("")
                        .to_string()
                }),
            sync_target_url: env_str("SYNC_TARGET_URL", "").trim_end_matches('/').to_string(),
            sync_target_token: env_str("SYNC_TARGET_TOKEN", ""),
            sync_peer_id: env_str("SYNC_PEER_ID", ""),
            sync_peer_labels: env_str("SYNC_PEER_LABELS", "")
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
            sync_batch_rows: env_u64("SYNC_BATCH_ROWS", 1000),
            sync_max_attempts: env_u32("SYNC_MAX_ATTEMPTS", 5),
            sync_backoff_ms: env_u64("SYNC_BACKOFF_MS", 500),
            hub_sync_peers_json: env_str("HUB_SYNC_PEERS", ""),
            hub_sync_interval_s: parse_interval_s(&env_str("SYNC_INTERVAL", "30"), 30),
            hub_sync_overlap_s: env_u64("HUB_SYNC_OVERLAP_SECS", 120),
            hub_small_max: env_u64("HUB_SMALL_MAX", 64 * 1024 * 1024),
            hub_peer_ids: env_str("HUB_PEER_IDS", "")
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
            hub_sync_confine: !matches!(
                env_str("HUB_SYNC_CONFINE", "true").to_lowercase().as_str(),
                "0" | "false" | "no"
            ),
            hub_catalog_refresh_s: env_u64("HUB_CATALOG_REFRESH_SECS", 600),
            instance_id: env_str("INSTANCE_ID", "local"),
            app_id: env_str("APP_ID", "findata"),
            peers: parse_peers(&env_str("PEERS", ""), &|name| env_var(name)),
            read_federate: env_var("READ_FEDERATE")
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            llm_federate: env_var("LLM_FEDERATE")
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            shadow_cache_ttl_s: env_u64("SHADOW_CACHE_TTL_S", 30),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_peers_basic() {
        let env = |name: &str| match name {
            "PEER_PRIMARY_TOKEN" => Some("tok-primary".to_string()),
            "PEER_HUB_TOKEN" => Some("tok-hub".to_string()),
            _ => None,
        };
        let peers = parse_peers(
            "primary=http://findata-primary:8088;hub=https://hub.example/",
            &env,
        );
        assert_eq!(peers.len(), 2);
        assert_eq!(peers[0].id, "primary");
        // Trailing slash stripped.
        assert_eq!(peers[0].base_url, "http://findata-primary:8088");
        assert_eq!(peers[0].token, "tok-primary");
        assert_eq!(peers[1].id, "hub");
        assert_eq!(peers[1].base_url, "https://hub.example");
        assert_eq!(peers[1].token, "tok-hub");
    }

    #[test]
    fn parse_peers_missing_token_is_empty_not_dropped() {
        let peers = parse_peers("primary=http://p:8088", &|_| None);
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].token, "");
    }

    #[test]
    fn parse_peers_non_alnum_id_uppercased_for_token_var() {
        // id `us-east` → token var PEER_US_EAST_TOKEN.
        let env = |name: &str| {
            if name == "PEER_US_EAST_TOKEN" {
                Some("t".to_string())
            } else {
                None
            }
        };
        let peers = parse_peers("us-east=http://p:8088", &env);
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].id, "us-east");
        assert_eq!(peers[0].token, "t");
    }

    #[test]
    fn parse_peers_skips_malformed_and_empty() {
        let peers = parse_peers("  ;=http://x;id=;good=http://g:1;garbage", &|_| None);
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].id, "good");
        assert_eq!(peers[0].base_url, "http://g:1");
    }

    #[test]
    fn interval_accepts_bare_seconds_and_humantime() {
        assert_eq!(parse_interval_s("30", 7), 30);
        assert_eq!(parse_interval_s("45s", 7), 45);
        assert_eq!(parse_interval_s("2m", 7), 120);
        assert_eq!(parse_interval_s("soon", 7), 7);
        assert_eq!(parse_interval_s("0", 7), 1);
    }

    #[test]
    fn parse_peers_empty_input() {
        assert!(parse_peers("", &|_| None).is_empty());
    }
}

#[cfg(test)]
mod llm_body_limit_tests {
    use super::*;

    // The LLM proxy must accept more than axum's 2 MiB default. Large-context
    // Claude Code turns measured p99 2.08 MB / max 2.16 MB on this path and were
    // being rejected with HTTP 413.
    #[test]
    fn default_llm_body_limit_clears_observed_traffic() {
        const AXUM_DEFAULT: u64 = 2 * 1024 * 1024;
        const OBSERVED_MAX: u64 = 2_156_555;
        let s = Settings::from_env();
        assert!(
            s.llm_max_body_bytes > AXUM_DEFAULT,
            "must exceed axum's 2 MiB default, got {}",
            s.llm_max_body_bytes
        );
        assert!(
            s.llm_max_body_bytes > OBSERVED_MAX * 2,
            "want real headroom over the observed max {OBSERVED_MAX}, got {}",
            s.llm_max_body_bytes
        );
        // Bounded: the body is parsed into a serde_json::Value (several times the
        // raw size) and multiplies by backend concurrency, so an unbounded value
        // trades a 413 for an OOM.
        assert!(
            s.llm_max_body_bytes <= 32 * 1024 * 1024,
            "limit is unbounded enough to risk OOM: {}",
            s.llm_max_body_bytes
        );
    }
}
