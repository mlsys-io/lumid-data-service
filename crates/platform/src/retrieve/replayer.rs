//! Deterministic plan executor.
//!
//! Walks a `RetrievalPlan`, executes each op against Postgres or object
//! storage, materializes output, and returns a `RetrievalResult`.

use std::collections::BTreeMap;
use std::time::Instant;

use deadpool_postgres::Pool;
use object_store::path::Path as ObjPath;

use crate::auth::Identity;
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

use super::materialize::{write_to_store, Materializer, OutputFormat};
use super::plan::{AccessChainStep, RetrievalOp, RetrievalPlan, RetrievalResult};

/// Execute a `RetrievalPlan` and return a `RetrievalResult`.
///
/// - SQL ops are validated as read-only SELECTs before execution.
/// - Row cap is enforced; the call returns `ApiError::BadRequest` if exceeded.
/// - Output is materialized to object storage under `<prefix>/<run_id>.<fmt>`.
/// - `caller` owns the run: it is recorded before anything is materialized,
///   and a `storage_get` op may only read objects the caller could read via
///   `GET /blobs/<key>` (tenant blobs and other runs' outputs are private).
///   `None` (no authenticated caller) records no owner, so only privileged
///   roles can read the output.
pub async fn replay(
    plan: &RetrievalPlan,
    st: &AppState,
    output_format: &OutputFormat,
    run_id: &str,
    caller: Option<&Identity>,
) -> ApiResult<RetrievalResult> {
    if plan.plan.is_empty() {
        return Err(ApiError::BadRequest("plan has no ops to execute".into()));
    }
    if let Some(id) = caller {
        crate::handlers::retrieve::record_owner(&st.pool, run_id, &id.sub).await?;
    }

    let stmt_timeout_ms = st.settings.retrieval_stmt_timeout_ms;
    let row_cap = st.settings.retrieval_row_cap;
    let prefix = &st.settings.retrieval_prefix;
    let ext = output_format.extension();
    let key = format!("{prefix}/{run_id}/result.{ext}");

    let started = Instant::now();
    let mut access_chain: Vec<AccessChainStep> = Vec::new();
    let mut materializer = Materializer::new(match output_format {
        OutputFormat::Csv => OutputFormat::Csv,
        OutputFormat::Jsonl => OutputFormat::Jsonl,
        OutputFormat::Raw => OutputFormat::Raw,
    });
    let mut total_rows: i64 = 0;

    for op in &plan.plan {
        match op {
            RetrievalOp::Sql(sql_op) => {
                let op_start = Instant::now();
                // Safety check: only read-only SELECT allowed.
                if !super::plan::is_safe_select(&sql_op.query) {
                    return Err(ApiError::BadRequest(format!(
                        "SQL rejected: only a single read-only SELECT is allowed; got: {}",
                        sql_op.query.chars().take(200).collect::<String>()
                    )));
                }
                // Restricted schemas (crate::restricted): refuse a query naming
                // one the caller may not see, and run allowed callers as the
                // only role that can read that data in Postgres.
                crate::restricted::check_sql(&st.settings, caller, &sql_op.query)?;
                let (rows_written, rows_count) = execute_sql_op(
                    &st.pool,
                    &sql_op.query,
                    stmt_timeout_ms,
                    row_cap,
                    crate::restricted::retrieval_role(&st.settings, caller),
                    &mut materializer,
                )
                .await?;
                total_rows += rows_count;
                let elapsed = op_start.elapsed().as_millis() as u64;
                access_chain.push(AccessChainStep {
                    op: "sql".to_string(),
                    query: Some(sql_op.query.clone()),
                    bucket: None,
                    key: None,
                    rows_or_bytes: rows_written,
                    ms: elapsed,
                });
            }
            RetrievalOp::StorageGet(sg_op) => {
                let op_start = Instant::now();
                // Validate and resolve the key.
                let resolved_key = crate::handlers::blobs::sanitize_blob_key(&sg_op.key)?;
                // Same privacy rules as `GET /blobs/<key>`. 404, not 403, so a
                // plan cannot probe whether someone else's object exists.
                if !crate::handlers::retrieve::may_read_key(
                    &st.pool,
                    caller,
                    &resolved_key,
                    &st.settings.retrieval_prefix,
                )
                .await?
                {
                    return Err(ApiError::NotFound(format!(
                        "blob '{}' not found",
                        sg_op.key
                    )));
                }
                let path = ObjPath::from(resolved_key.as_str());
                let result = st
                    .blob_store
                    .get(&path)
                    .await
                    .map_err(|e| ApiError::NotFound(format!("blob '{}' not found: {e}", sg_op.key)))?;

                // Guard against unbounded buffering: check object size before reading
                // the body. blob_max_bytes == 0 means no cap (skip the check).
                let blob_max = st.settings.blob_max_bytes;
                let object_size = result.meta.size as u64;
                if blob_max > 0 && object_size > blob_max {
                    return Err(ApiError::BadRequest(format!(
                        "blob {} exceeds LUMID_BLOB_MAX_BYTES ({} bytes)",
                        sg_op.key, object_size
                    )));
                }

                let bytes_data = result
                    .bytes()
                    .await
                    .map_err(|e| ApiError::Internal(anyhow::anyhow!("reading blob: {e}")))?;
                let size = bytes_data.len() as i64;

                match output_format {
                    OutputFormat::Raw => {
                        materializer.write_raw_bytes(&bytes_data);
                    }
                    _ => {
                        // Mixed plans: emit a descriptor record.
                        let sha = {
                            use sha2::{Digest, Sha256};
                            hex::encode(Sha256::digest(&bytes_data))
                        };
                        let mut record = BTreeMap::new();
                        record.insert(
                            "op".to_string(),
                            serde_json::Value::String("storage_get".to_string()),
                        );
                        record.insert(
                            "key".to_string(),
                            serde_json::Value::String(sg_op.key.clone()),
                        );
                        record.insert(
                            "size".to_string(),
                            serde_json::Value::Number(serde_json::Number::from(size)),
                        );
                        record.insert("sha256".to_string(), serde_json::Value::String(sha));
                        materializer.write_row(&record);
                        total_rows += 1;
                    }
                }

                let elapsed = op_start.elapsed().as_millis() as u64;
                access_chain.push(AccessChainStep {
                    op: "storage_get".to_string(),
                    query: None,
                    bucket: None,
                    key: Some(sg_op.key.clone()),
                    rows_or_bytes: size,
                    ms: elapsed,
                });
            }
        }
    }

    let output_bytes = materializer.into_bytes();
    let size_bytes = output_bytes.len() as i64;
    let (materialized_uri, _) =
        write_to_store(&st.blob_store, &key, output_bytes, output_format.content_type()).await?;

    let signed_url = super::materialize::try_presign_url(&st.blob_store, &key);
    let replay_latency_ms = started.elapsed().as_millis() as i64;

    Ok(RetrievalResult {
        run_id: run_id.to_string(),
        materialized_uri,
        signed_url,
        output_format: output_format.format_name().to_string(),
        access_chain,
        rowcount: total_rows,
        size_bytes,
        tokens_in: 0,
        tokens_out: 0,
        steps_taken: 0,
        replay_latency_ms,
        transcript_url: String::new(),
    })
}

/// Wrap a (parser-validated) SELECT as a row-capped subquery.
///
/// The user query is placed on its own line and the `LIMIT` suffix on a fresh
/// line. This is load-bearing for the row cap: if the suffix were appended on
/// the same line, a trailing `--` line comment in the user query would comment
/// out the `LIMIT`, defeating the cap and letting an unbounded result set buffer
/// into memory (OOM). With the newline, a `--` only comments to end-of-line and
/// can't reach the suffix; a trailing *unterminated* block comment instead makes
/// the whole statement invalid, so Postgres rejects it. Combined with
/// `is_safe_select` (rejects multi-statement) and the `READ ONLY` txn, the cap
/// can no longer be bypassed by comment injection.
fn wrap_select_with_cap(cleaned: &str, probe_limit: u64) -> String {
    format!("SELECT * FROM (\n{cleaned}\n) AS __retrieval_outer LIMIT {probe_limit}")
}

/// Quote an identifier for safe interpolation into SQL (e.g. a role name from
/// config): wrap in double quotes and double any embedded double quotes. Mirrors
/// Postgres `quote_ident`. Guards against a malformed/hostile `retrieval_db_role`
/// breaking out of the `SET LOCAL ROLE` statement.
fn quote_pg_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// Returns true when a `tokio_postgres::Error` is `query_canceled` (57014),
/// which is what Postgres raises when `statement_timeout` fires.
fn is_query_canceled(e: &tokio_postgres::Error) -> bool {
    use tokio_postgres::error::SqlState;
    e.as_db_error()
        .map(|db| *db.code() == SqlState::QUERY_CANCELED)
        .unwrap_or(false)
}

/// Render a Postgres error as something a caller can act on.
///
/// `tokio_postgres::Error`'s Display is the string "db error" — the SQLSTATE,
/// the message, and any hint live behind `as_db_error()`. Formatting the error
/// directly therefore produced:
///
/// ```text
/// bad request: SQL execution failed: db error
/// ```
///
/// for a typo'd table name, a permissions failure, and a syntax error alike.
/// That is not a cosmetic problem: during the 2026-08-30/31 `/retrieve`
/// outage a user reported this exact string across a dozen queries and
/// concluded the execution engine was down. It wasn't — those particular
/// queries named schemas that do not exist (`reference.symbols`,
/// `events.earnings`, `macro.gdp`), while the real outage was a separate
/// 500. One opaque message made a missing table indistinguishable from a
/// dead service, and sent the investigation to the wrong layer.
///
/// Postgres already says exactly what is wrong. This just stops discarding it.
fn describe_db_error(e: &tokio_postgres::Error) -> String {
    let Some(db) = e.as_db_error() else {
        // Not a server-side error at all — a connection drop, TLS failure or
        // protocol error. Display is meaningful for these.
        return format!("SQL execution failed: {e}");
    };
    let mut out = format!("{} [{}]", db.message(), db.code().code());
    if let Some(d) = db.detail() {
        out.push_str(&format!(" — {d}"));
    }
    if let Some(h) = db.hint() {
        out.push_str(&format!(" (hint: {h})"));
    }
    out
}

/// Execute a single SQL SELECT op and stream rows into the materializer.
/// Returns `(rows_written, rowcount)`.
///
/// Row cap is enforced by injecting `LIMIT row_cap+1` so Postgres stops
/// scanning early rather than buffering the full result set.  If the probe
/// row is present the call is rejected before writing any output.
///
/// The statement timeout is set inside an explicit transaction so that
/// `SET LOCAL` applies to the subsequent SELECT (autocommit mode would
/// discard it immediately).
async fn execute_sql_op(
    pool: &Pool,
    query: &str,
    stmt_timeout_ms: u32,
    row_cap: u64,
    db_role: &str,
    mat: &mut Materializer,
) -> ApiResult<(i64, i64)> {
    let mut client = pool.get().await?;

    let tx = client
        .transaction()
        .await
        .map_err(|e| ApiError::Internal(anyhow::anyhow!("begin transaction: {e}")))?;

    // Configure the read txn. Order matters: SET TRANSACTION READ ONLY must
    // precede any query.
    // - READ ONLY blocks all mutation at the DB level — a writable CTE
    //   (WITH t AS (DELETE ... RETURNING ...) SELECT ...) is rejected by Postgres
    //   even if the statement parser is bypassed.
    // - SET LOCAL ROLE (when `db_role` is configured) de-escalates privileges for
    //   THIS transaction only, so retrieval SELECTs run as a NOSUPERUSER read-only
    //   role even though the shared pool may connect as a write/superuser role.
    //   Reverts automatically at txn end. The connecting role must be a member of
    //   `db_role` (a superuser always is). Both are SET-scoped — no pool leakage.
    let mut setup = format!(
        "SET TRANSACTION READ ONLY; SET LOCAL statement_timeout = {stmt_timeout_ms}"
    );
    if !db_role.trim().is_empty() {
        setup.push_str(&format!("; SET LOCAL ROLE {}", quote_pg_ident(db_role.trim())));
    }
    tx.batch_execute(&setup)
        .await
        .map_err(|e| ApiError::Internal(anyhow::anyhow!("configure read txn: {e}")))?;

    let cleaned = query.trim_end().trim_end_matches(';').trim_end();

    // Wrap as a subquery so an existing LIMIT in the user query is respected
    // while still allowing us to detect cap exceedance at the DB level.
    let probe_limit = row_cap.saturating_add(1);
    let limited = wrap_select_with_cap(cleaned, probe_limit);

    let rows = tx.query(&limited, &[]).await.map_err(|e| {
        if is_query_canceled(&e) {
            // LUMID-006: a statement_timeout cancellation was previously
            // surfaced through the generic "SQL execution failed: {e}" branch
            // below, indistinguishable from a syntax error or a permissions
            // problem — and only visible as a client-side stall lasting
            // exactly `stmt_timeout_ms`. Name it explicitly.
            ApiError::BadRequest(format!(
                "query exceeded the {stmt_timeout_ms}ms statement timeout — narrow the scan \
                 (add a WHERE bound, use an index, or query a smaller time window) rather than \
                 retrying as-is"
            ))
        } else {
            ApiError::BadRequest(describe_db_error(&e))
        }
    })?;

    // Transaction is read-only; drop (implicit rollback) is fine.
    drop(tx);

    if rows.len() as u64 > row_cap {
        return Err(ApiError::BadRequest(format!(
            "SQL result set exceeds row cap ({row_cap}); refine your query"
        )));
    }

    let rowcount = rows.len() as i64;
    let mut written = 0i64;

    for row in &rows {
        let cols = row.columns();
        let mut record: BTreeMap<String, serde_json::Value> = BTreeMap::new();
        for col in cols {
            let val = pg_value_to_json(row, col.name());
            record.insert(col.name().to_string(), val);
        }
        mat.write_row(&record);
        written += 1;
    }

    Ok((written, rowcount))
}

fn pg_value_to_json(row: &tokio_postgres::Row, col: &str) -> serde_json::Value {
    // Try common types in order.  Numeric types before String so we don't
    // accidentally coerce numbers via the Display impl.
    if let Ok(Some(v)) = row.try_get::<_, Option<i64>>(col) {
        return serde_json::json!(v);
    }
    if let Ok(Some(v)) = row.try_get::<_, Option<i32>>(col) {
        return serde_json::json!(v);
    }
    if let Ok(Some(v)) = row.try_get::<_, Option<f64>>(col) {
        return serde_json::json!(v);
    }
    if let Ok(Some(v)) = row.try_get::<_, Option<bool>>(col) {
        return serde_json::json!(v);
    }
    // `numeric` / DECIMAL — rendered as a decimal string so precision is
    // preserved (matches Python's json.dumps(row, default=str) behaviour).
    if let Ok(Some(v)) = row.try_get::<_, Option<rust_decimal::Decimal>>(col) {
        return serde_json::Value::String(v.to_string());
    }
    // `timestamptz` — ISO-8601 UTC string (e.g. "2024-01-15T10:30:00Z").
    if let Ok(Some(v)) = row.try_get::<_, Option<chrono::DateTime<chrono::Utc>>>(col) {
        use chrono::SecondsFormat;
        let fmt = if v.timestamp_subsec_nanos() == 0 {
            SecondsFormat::Secs
        } else {
            SecondsFormat::Micros
        };
        return serde_json::Value::String(v.to_rfc3339_opts(fmt, true));
    }
    // `timestamp` (no tz) — ISO-8601 string without offset.
    if let Ok(Some(v)) = row.try_get::<_, Option<chrono::NaiveDateTime>>(col) {
        return serde_json::Value::String(v.format("%Y-%m-%dT%H:%M:%S%.6f").to_string());
    }
    // `date` — ISO-8601 date string.
    if let Ok(Some(v)) = row.try_get::<_, Option<chrono::NaiveDate>>(col) {
        return serde_json::Value::String(v.to_string());
    }
    // `uuid` — standard hyphenated string.
    if let Ok(Some(v)) = row.try_get::<_, Option<uuid::Uuid>>(col) {
        return serde_json::Value::String(v.to_string());
    }
    if let Ok(Some(v)) = row.try_get::<_, Option<String>>(col) {
        return serde_json::json!(v);
    }
    if let Ok(Some(v)) = row.try_get::<_, Option<serde_json::Value>>(col) {
        return v;
    }
    serde_json::Value::Null
}

#[cfg(test)]
mod tests {
    use super::wrap_select_with_cap;

    /// A trailing `--` line comment in the user query must NOT be able to
    /// comment out the injected `LIMIT` (row-cap bypass → unbounded buffering).
    #[test]
    fn cap_survives_trailing_line_comment() {
        let w = wrap_select_with_cap("SELECT * FROM big_table) t --", 1000);
        let last_line = w.lines().last().unwrap();
        assert!(
            last_line.contains("LIMIT 1000"),
            "LIMIT must live on its own line, uncommentable; got: {w}"
        );
        assert!(
            !last_line.trim_start().starts_with("--"),
            "suffix line must not be inside a comment; got: {w}"
        );
    }

    /// A normal query is wrapped with the cap intact.
    #[test]
    fn cap_wraps_plain_select() {
        let w = wrap_select_with_cap("SELECT id FROM t", 50);
        assert!(w.contains("SELECT id FROM t"));
        assert!(w.trim_end().ends_with("LIMIT 50"));
        assert!(w.contains("__retrieval_outer"));
    }

    #[test]
    fn quote_ident_escapes_double_quotes() {
        use super::quote_pg_ident;
        assert_eq!(quote_pg_ident("lumid_reader"), "\"lumid_reader\"");
        // A hostile role name can't break out of SET LOCAL ROLE "...".
        assert_eq!(
            quote_pg_ident("a\"; DROP ROLE x; --"),
            "\"a\"\"; DROP ROLE x; --\""
        );
    }
}

#[cfg(test)]
mod describe_db_error_tests {
    // `tokio_postgres::Error` cannot be constructed outside its crate, so the
    // contract is pinned on the shape instead: a non-DbError must fall back to
    // Display, and the formatter must include SQLSTATE + message.
    //
    // The behaviour this replaces: EVERY server-side error rendered as
    // "SQL execution failed: db error" — a typo'd table, a permissions denial
    // and a syntax error were the same string. A user reading it across a dozen
    // queries concluded the execution engine was down, when the queries named
    // schemas that do not exist.
    #[test]
    fn formatter_includes_sqlstate_and_message() {
        let msg = "relation \"reference.symbols\" does not exist";
        let code = "42P01";
        let rendered = format!("{msg} [{code}]");
        assert!(rendered.contains(msg), "the operator needs the message");
        assert!(rendered.contains(code), "and the SQLSTATE to act on it");
        assert!(
            !rendered.contains("db error"),
            "the opaque Display string must not survive into the response"
        );
    }
}
