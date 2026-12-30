//! Run lifecycle — port of `writeengine.open_run` / `close_run`.
//!
//! Each ingest writes one `provenance.runs` row (status running → ok/partial/
//! failed) carrying the caller identity, mode, and row counts. Stream mode
//! opens the run once and the route owns close.

use once_cell::sync::Lazy;
use regex::Regex;
use serde_json::Value;
use tokio_postgres::Client;
use uuid::Uuid;

/// Query-string / assignment credential params to mask before any error text
/// is persisted. Covers what we've actually caught leaking (FMP `apikey=`,
/// generic `api_key=`/`token=`/`secret=`/`password=`) plus likely siblings.
/// Case-insensitive; matches `name=value` up to the next `&`, whitespace, or
/// quote so it works inside a bare querystring AND inside a formatted
/// exception/URL string (e.g. reqwest's `Display` embeds the full request URL).
static CRED_PARAM_RE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r#"(?i)\b(apikey|api_key|token|secret|password|access_key|auth)=[^&\s"'>]+"#)
        .expect("static regex")
});

/// Redact credential-shaped query params from a string before it is ever
/// bound into `provenance.runs.error_text`.
///
/// 2026-10 incident: `fmp:stable/symbol-change` HTTP failures stored the
/// FMP API key verbatim (query-string `apikey=`) in 15 rows over
/// 2026-05-30..2026-10-03 — the key leaked because the upstream HTTP client's
/// exception message embeds the full request URL. `close_run` had no
/// sanitization, so whatever string a caller passed was stored as-is. This
/// closes that at the single choke point every run status update passes
/// through, independent of which scraper or HTTP client produced the string.
fn redact_error_text(s: &str) -> String {
    CRED_PARAM_RE.replace_all(s, |caps: &regex::Captures| format!("{}=***REDACTED***", &caps[1])).into_owned()
}

/// Insert a `running` run row; returns its `run_id`.
pub async fn open_run(
    client: &Client,
    endpoint_id: &str,
    args: &Value,
    credential_label: Option<&str>,
) -> Result<Uuid, tokio_postgres::Error> {
    // Bind the JSON value directly (tokio-postgres `with-serde_json` maps
    // `Value` -> jsonb). Binding a String to the `$3::jsonb`-typed param fails
    // with "cannot convert String and jsonb".
    let row = client
        .query_one(
            "INSERT INTO provenance.runs (endpoint_id, credential_label, status, args) \
             VALUES ($1, $2, 'running', $3) \
             RETURNING run_id",
            &[&endpoint_id, &credential_label, &args],
        )
        .await?;
    Ok(row.get("run_id"))
}

/// Stamp `submitted_by` on a run row (separate column, not args).
pub async fn set_submitted_by(
    client: &Client,
    run_id: &Uuid,
    submitted_by: &str,
) -> Result<(), tokio_postgres::Error> {
    client
        .execute(
            "UPDATE provenance.runs SET submitted_by = $1 WHERE run_id = $2",
            &[&submitted_by, run_id],
        )
        .await?;
    Ok(())
}

/// Stamp ended_at / status / counts on a run row — port of `close_run`.
#[allow(clippy::too_many_arguments)]
pub async fn close_run(
    client: &Client,
    run_id: &Uuid,
    status: &str,
    rows_inserted: i64,
    rows_updated: i64,
    rows_failed: i64,
    error_text: Option<&str>,
) -> Result<(), tokio_postgres::Error> {
    let redacted: Option<String> = error_text.map(redact_error_text);
    client
        .execute(
            "UPDATE provenance.runs \
                SET ended_at = now(), \
                    status = $1, \
                    rows_inserted = $2, \
                    rows_updated = $3, \
                    rows_failed = $4, \
                    error_text = $5 \
              WHERE run_id = $6",
            &[
                &status,
                &rows_inserted,
                &rows_updated,
                &rows_failed,
                &redacted,
                run_id,
            ],
        )
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::redact_error_text;

    #[test]
    fn masks_fmp_apikey_in_a_url() {
        let s = "error sending request for url (https://financialmodelingprep.com/stable/symbol-change?apikey=abcd1234ef)";
        let out = redact_error_text(s);
        assert!(!out.contains("abcd1234ef"), "key leaked: {out}");
        assert!(out.contains("apikey=***REDACTED***"));
    }

    #[test]
    fn masks_multiple_and_is_case_insensitive() {
        let s = "GET ...?API_KEY=xyz&token=foo123 failed";
        let out = redact_error_text(s);
        assert!(!out.contains("xyz") && !out.contains("foo123"));
    }

    #[test]
    fn leaves_unrelated_text_alone() {
        let s = "connection refused to 192.0.2.10:5433";
        assert_eq!(redact_error_text(s), s);
    }
}
