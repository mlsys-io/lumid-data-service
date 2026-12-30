//! Generic ack-apply worker — advance an inbox row's status from an ack that
//! landed in an outbox.
//!
//! # Why this exists
//!
//! A mailbox pattern has two halves: something writes a message, something else
//! writes an ACK for it. The row's own `status` is supposed to advance
//! (`pending → read → acked`) when the ack arrives. That advance is easy to
//! declare in DDL and easy to forget to implement — and when it is missing
//! nothing errors, the rows simply never move.
//!
//! Measured on LQT 2026-08-27: 140 `deployed` acks queued in
//! `mailbox.lqt_outbox` while `xpio.strategies` read `sent 64 / rejected 7 /
//! deployed 0`. Every surface filtering on that status — the app's own
//! "Sessions" and "Backtests" widgets, `/xpio/stats` — was therefore
//! permanently empty, and read as "no data yet" rather than "nothing applies
//! acks". The `pending → read → acked` comment in `ddl/02_mailbox.sql` had been
//! aspirational for two months.
//!
//! # Why it is generic
//!
//! This crate is deliberately DE-DOMAINED (see the `FINDATA_* → LUMID_*`
//! migration): apps contribute their domain via config, the platform contributes
//! mechanism. So no table, topic or column name is hardcoded here — an
//! unconfigured deployment spawns nothing and is byte-equivalent to before.
//!
//! # Configuration (all required; any missing ⇒ DISABLED)
//!
//! ```text
//! LUMID_ACK_APPLY_SOURCE_TABLE   e.g. mailbox.lqt_outbox
//! LUMID_ACK_APPLY_SOURCE_TOPIC   e.g. strategy.ack
//! LUMID_ACK_APPLY_TARGET_TABLE   e.g. xpio.strategies
//! LUMID_ACK_APPLY_MATCH_KEY      JSON key on the ack naming the target row, e.g. ack_of
//! LUMID_ACK_APPLY_TARGET_KEY     column on the target row it matches, e.g. msg_id
//! LUMID_ACK_APPLY_INTERVAL_S     optional, default 15
//! ```
//!
//! Identifiers are validated against a strict allowlist before interpolation —
//! they cannot be parameterised by the driver, so they are checked instead.

use std::time::Duration;

use deadpool_postgres::Pool;
use tracing::{info, warn};

const DEFAULT_INTERVAL_S: u64 = 15;

/// A resolved, validated ack-apply configuration.
#[derive(Clone, Debug)]
pub struct AckApplyConfig {
    pub source_table: String,
    pub source_topic: String,
    pub target_table: String,
    pub match_key: String,
    pub target_key: String,
    pub interval: Duration,
}

/// `schema.table` / bare column, conservative on purpose.
///
/// These land in SQL by interpolation — a driver cannot parameterise an
/// identifier — so anything not matching is REFUSED rather than escaped. Refusing
/// is the safe failure: the worker stays off and says why.
fn valid_ident(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.split('.').count() <= 2
        && s.split('.').all(|part| {
            !part.is_empty()
                && part.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        })
}

impl AckApplyConfig {
    /// Read from env. `None` ⇒ not configured ⇒ no worker, no behaviour change.
    pub fn from_env() -> Option<Self> {
        let get = |k: &str| std::env::var(k).ok().filter(|v| !v.trim().is_empty());

        let source_table = get("LUMID_ACK_APPLY_SOURCE_TABLE")?;
        let source_topic = get("LUMID_ACK_APPLY_SOURCE_TOPIC")?;
        let target_table = get("LUMID_ACK_APPLY_TARGET_TABLE")?;
        let match_key = get("LUMID_ACK_APPLY_MATCH_KEY")?;
        let target_key = get("LUMID_ACK_APPLY_TARGET_KEY")?;

        // Identifiers are interpolated; the topic and match_key are bound as
        // parameters, so only these three need the allowlist.
        for (label, ident) in [
            ("SOURCE_TABLE", &source_table),
            ("TARGET_TABLE", &target_table),
            ("TARGET_KEY", &target_key),
        ] {
            if !valid_ident(ident) {
                warn!(
                    target: "ack_apply",
                    "ack_apply DISABLED: LUMID_ACK_APPLY_{label} = {ident:?} is not a valid identifier"
                );
                return None;
            }
        }

        let interval = get("LUMID_ACK_APPLY_INTERVAL_S")
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|s| *s > 0)
            .unwrap_or(DEFAULT_INTERVAL_S);

        Some(Self {
            source_table,
            source_topic,
            target_table,
            match_key,
            target_key,
            interval: Duration::from_secs(interval),
        })
    }

    /// The apply statement.
    ///
    /// Three properties this depends on, each learned the hard way:
    ///
    /// * **Idempotency is a PREDICATE (`acked_at IS NULL`), not a stored cursor.**
    ///   A cursor drifts and silently skips; a predicate is self-healing and makes
    ///   the backfill and the steady state the same statement.
    /// * **Newest ack wins** (`DISTINCT ON … ORDER BY created_at DESC`). Without
    ///   it a row with two acks flaps depending on join order.
    /// * **Every terminal status applies, not just the happy one.** A `rejected`
    ///   ack must move the row too, or a rejected submission sits at its initial
    ///   status forever — indistinguishable from one still in flight, which is
    ///   the exact failure this worker exists to end.
    fn sql(&self) -> String {
        format!(
            "UPDATE {target} AS t
                SET status      = a.status,
                    acked_at    = now(),
                    ack_payload = a.payload
               FROM (
                    SELECT DISTINCT ON (o.payload->>$1)
                           o.payload->>$1        AS match_val,
                           o.payload->>'status'  AS status,
                           o.payload             AS payload
                      FROM {source} o
                     WHERE o.topic = $2
                       AND o.payload->>$1 IS NOT NULL
                       AND o.payload->>'status' IS NOT NULL
                     ORDER BY o.payload->>$1, o.created_at DESC
               ) AS a
              WHERE t.{target_key} = a.match_val
                AND t.acked_at IS NULL",
            target = self.target_table,
            source = self.source_table,
            target_key = self.target_key,
        )
    }

    /// One pass. Returns rows advanced.
    pub async fn apply_once(&self, pool: &Pool) -> anyhow::Result<u64> {
        let client = pool.get().await?;
        let n = client
            .execute(self.sql().as_str(), &[&self.match_key, &self.source_topic])
            .await?;
        Ok(n)
    }

    /// Poll forever. Errors are logged and retried — a transient DB blip must not
    /// kill the task, because a dead applier looks exactly like an empty queue.
    pub async fn run(self, pool: Pool) {
        info!(
            target: "ack_apply",
            source = %self.source_table, topic = %self.source_topic,
            target = %self.target_table, every_s = self.interval.as_secs(),
            "ack_apply.start"
        );
        loop {
            match self.apply_once(&pool).await {
                // Only log work. A silent loop is correct here; the start line
                // above is what proves the worker is alive.
                Ok(n) if n > 0 => info!(target: "ack_apply", applied = n, "ack_apply.advanced"),
                Ok(_) => {}
                Err(e) => warn!(target: "ack_apply", error = %e, "ack_apply.pass_failed"),
            }
            tokio::time::sleep(self.interval).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_identifiers_that_could_carry_sql() {
        assert!(valid_ident("xpio.strategies"));
        assert!(valid_ident("msg_id"));
        assert!(!valid_ident("x; DROP TABLE y"));
        assert!(!valid_ident("a.b.c"));
        assert!(!valid_ident("1bad"));
        assert!(!valid_ident(""));
        assert!(!valid_ident("has-dash"));
    }

    #[test]
    fn sql_names_the_configured_objects_and_guards_idempotency() {
        let c = AckApplyConfig {
            source_table: "mailbox.lqt_outbox".into(),
            source_topic: "strategy.ack".into(),
            target_table: "xpio.strategies".into(),
            match_key: "ack_of".into(),
            target_key: "msg_id".into(),
            interval: Duration::from_secs(15),
        };
        let s = c.sql();
        assert!(s.contains("UPDATE xpio.strategies"));
        assert!(s.contains("FROM mailbox.lqt_outbox"));
        assert!(s.contains("t.msg_id = a.match_val"));
        assert!(s.contains("t.acked_at IS NULL"), "idempotency guard must be present");
        assert!(s.contains("DISTINCT ON"), "newest-ack-wins must be present");
        // topic + match key are BOUND, never interpolated
        assert!(!s.contains("strategy.ack"));
        assert!(!s.contains("ack_of"));
    }
}
