//! Proposing the same new table twice.
//!
//!   DATABASE_URL=postgres://... cargo test -p lumid-platform --test proposals_tests -- --ignored --test-threads=1
use lumid_platform::error::ApiError;
use lumid_platform::ingest::proposals::create;
use lumid_platform::{config::Settings, db, platform_tables};
use serde_json::json;

async fn pool() -> deadpool_postgres::Pool {
    let url = reqwest::Url::parse(&std::env::var("DATABASE_URL").expect("DATABASE_URL")).unwrap();
    let mut s = Settings::from_env();
    s.db_host = url.host_str().unwrap().into();
    s.db_port = url.port().unwrap_or(5432);
    s.db_user = url.username().into();
    s.db_password = url.password().unwrap_or("").into();
    s.db_name = url.path().trim_start_matches('/').into();
    let p = db::build_pool(&s).unwrap();
    platform_tables::migrate(&p).await.unwrap();
    p
}

fn conflict<T>(r: Result<T, ApiError>) -> bool {
    matches!(r, Err(ApiError::Conflict(_)))
}

#[tokio::test]
#[ignore = "needs DATABASE_URL"]
async fn one_review_per_table_with_and_without_the_old_constraint() {
    let p = pool().await;
    let c = p.get().await.unwrap();
    c.batch_execute("DELETE FROM provenance.ingress_proposals WHERE declared_schema='propose_test'")
        .await
        .unwrap();
    let recs = [json!({"a": 1})];
    for t in ["fresh_db", "old_db"] {
        if t == "old_db" {
            c.batch_execute(
                "ALTER TABLE provenance.ingress_proposals \
                 ADD CONSTRAINT propose_test_uq UNIQUE (declared_schema, declared_table)",
            )
            .await
            .unwrap();
        }
        let first = create(&p, "propose_test", t, "user", "alice", &recs).await.unwrap();
        let again = create(&p, "propose_test", t, "user", "alice", &[json!({"b": "x"})]).await.unwrap();
        assert_eq!(again["proposal_id"], first["proposal_id"]);
        assert_eq!(again["suggested_columns"], first["suggested_columns"], "the one under review");
        assert_eq!(again["already_proposed"], true);
        assert!(first.get("already_proposed").is_none());
        assert!(conflict(create(&p, "propose_test", t, "user", "bob", &recs).await));
        let n: i64 = c
            .query_one("SELECT count(*) FROM provenance.ingress_proposals WHERE declared_table=$1", &[&t])
            .await
            .unwrap()
            .get(0);
        assert_eq!(n, 1);
    }
    // Reviewed before: the old constraint keeps its single row, so the answer is a clear no.
    c.batch_execute("UPDATE provenance.ingress_proposals SET status='rejected' WHERE declared_schema='propose_test'")
        .await
        .unwrap();
    assert!(conflict(create(&p, "propose_test", "old_db", "user", "alice", &recs).await));
    c.batch_execute(
        "ALTER TABLE provenance.ingress_proposals DROP CONSTRAINT propose_test_uq; \
         DELETE FROM provenance.ingress_proposals WHERE declared_schema='propose_test'",
    )
    .await
    .unwrap();
}
