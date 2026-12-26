//! Users, access keys and rule ownership, against Postgres from docker compose.
#![allow(clippy::expect_used)]

use chrono::TimeDelta;
use sqlx::PgPool;
use ventus_core::{Direction, Metric, RuleId, RuleSpec, StationId, ThresholdSpec, UserName};
use ventus_storage::{CreateOutcome, KeyHash, NewUserRule, Storage, UpdateOutcome, UserRulePatch};

const HASH: KeyHash = [7; 32];

const DAY: TimeDelta = TimeDelta::days(1);

fn user(name: &str) -> UserName {
    UserName::new(name).expect("valid name")
}

fn rule(owner: &UserName, slug: &str) -> NewUserRule {
    NewUserRule {
        id: RuleId::for_user(owner, slug).expect("valid slug"),
        name: "Шторм".into(),
        description: None,
        enabled: true,
        definition: RuleSpec::Threshold(ThresholdSpec {
            metric: Metric::WindSpeed,
            direction: Direction::Above,
            threshold: 20.0,
            hysteresis: 2.0,
            debounce_secs: 0,
            cooldown_secs: 0,
            stations: None,
        }),
    }
}

#[sqlx::test(migrations = "../../migrations")]
async fn key_identifies_its_user_until_it_expires_or_is_revoked(pool: PgPool) {
    let db = Storage::from_pool(pool.clone());
    let alice = user("alice");
    assert_eq!(db.add_key(&alice, &HASH, DAY).await.expect("add"), None);
    assert!(db.add_user(&alice).await.expect("add"));
    assert!(!db.add_user(&alice).await.expect("add"), "already exists");
    assert!(db.add_user(&user("bob")).await.expect("add"));

    assert_eq!(db.user_by_key(&HASH).await.expect("lookup"), None);
    let issued = db.add_key(&alice, &HASH, DAY).await.expect("add");
    let issued = issued.expect("user exists");
    assert_eq!(issued.expires_at - issued.created_at, DAY);
    let id = issued.id;
    let other = db.add_key(&alice, &[8; 32], DAY).await.expect("add");
    let other = other.expect("user exists").id;
    let found = db.user_by_key(&HASH).await.expect("lookup");
    assert_eq!(found, Some(alice.clone()));
    assert_eq!(db.user_by_key(&[9; 32]).await.expect("lookup"), None);

    assert!(db.revoke_key(id).await.expect("revoke"));
    assert!(!db.revoke_key(id).await.expect("revoke"), "already revoked");
    assert!(
        !db.revoke_key(id + 100).await.expect("revoke"),
        "no such key"
    );
    assert_eq!(db.user_by_key(&HASH).await.expect("lookup"), None);
    let found = db.user_by_key(&[8; 32]).await.expect("lookup");
    assert_eq!(found, Some(alice.clone()), "the other key still works");

    let keys = db.keys(Some(&alice)).await.expect("list");
    let summary: Vec<_> = keys
        .iter()
        .map(|k| (k.id, k.revoked_at.is_some()))
        .collect();
    assert_eq!(summary, [(id, true), (other, false)]);
    assert!(db.keys(Some(&user("bob"))).await.expect("list").is_empty());
    assert_eq!(db.keys(None).await.expect("list"), keys);

    // Logout revokes by the key itself; an expired key does not work, and one cannot "log out" with
    // it.
    assert!(!db.revoke_key_by_hash(&HASH).await.expect("revoke"));
    assert!(db.revoke_key_by_hash(&[8; 32]).await.expect("revoke"));
    assert_eq!(db.user_by_key(&[8; 32]).await.expect("lookup"), None);
    db.add_key(&alice, &[9; 32], DAY).await.expect("add");
    age_keys(&pool, "1 day").await;
    assert_eq!(db.user_by_key(&[9; 32]).await.expect("lookup"), None);
    assert!(!db.revoke_key_by_hash(&[9; 32]).await.expect("revoke"));
}

/// Moves all keys into the past, as if that much time had passed.
async fn age_keys(pool: &PgPool, interval: &str) {
    sqlx::query(
        "UPDATE api_key SET created_at = created_at - $1::interval,
                            expires_at = expires_at - $1::interval,
                            revoked_at = revoked_at - $1::interval",
    )
    .bind(interval.to_owned())
    .execute(pool)
    .await
    .expect("keys aged");
}

/// Without a valid key the owner's rules are checked for another half hour, and then no more until
/// the owner comes back.
#[sqlx::test(migrations = "../../migrations")]
async fn rules_are_checked_while_their_owner_has_a_key_and_half_an_hour_after(pool: PgPool) {
    let db = Storage::from_pool(pool.clone());
    let (alice, bob) = (user("alice"), user("bob"));
    for (name, hash) in [(&alice, [1; 32]), (&bob, [2; 32])] {
        db.add_user(name).await.expect("add");
        db.create_user_rule(name, &rule(name, "gale"), 20)
            .await
            .expect("rule");
        // A broken rule whose owner has left is "disabled", not "broken".
        db.create_user_rule(name, &rule(name, "typo"), 20)
            .await
            .expect("rule");
        let key = db.add_key(name, &hash, DAY).await.expect("key");
        assert!(key.is_some());
    }
    sqlx::query("UPDATE rule SET definition = definition || '{\"x\": 1}' WHERE id LIKE '%-typo'")
        .execute(&pool)
        .await
        .expect("broken by hand");
    let checked = async || {
        let set = db.rules().await.expect("rules");
        let rules = set.rules.into_iter().map(|r| r.id);
        let ids = rules.chain(set.broken.into_iter().map(|r| r.id));
        let of_users = ids.filter(|id| id.owner().is_some());
        of_users.map(|id| id.to_string()).collect::<Vec<_>>()
    };
    let both = ["alice-gale", "bob-gale", "alice-typo", "bob-typo"];
    let only_bob = ["bob-gale", "bob-typo"];
    assert_eq!(checked().await, both);

    // Logout: the count starts from it, not from the end of the key's lifetime.
    assert!(db.revoke_key_by_hash(&[1; 32]).await.expect("logout"));
    age_keys(&pool, "29 minutes").await;
    assert_eq!(checked().await, both);
    age_keys(&pool, "2 minutes").await;
    assert_eq!(checked().await, only_bob);
    let system = db.rules().await.expect("rules").rules;
    assert!(system.iter().any(|r| r.id.as_str() == "frost"));
    // The user's choice is untouched: the rule is enabled, it is just not checked.
    let paused = db.user_rule(&alice, &rule(&alice, "gale").id).await;
    assert!(paused.expect("get").expect("exists").enabled);

    // Came back with a new key: the rules are checked again.
    db.add_key(&alice, &[3; 32], DAY).await.expect("key");
    assert_eq!(checked().await, both);

    // Lifetime: bob's old key expired 1 h 29 min ago, but there is a second, valid one.
    age_keys(&pool, "1 day").await;
    db.add_key(&bob, &[4; 32], DAY).await.expect("key");
    assert_eq!(checked().await, both, "alice's key expired just now");
    age_keys(&pool, "31 minutes").await;
    assert_eq!(checked().await, only_bob);
}

/// The privacy of events rests on the id matching the owner, so the table itself checks it.
#[sqlx::test(migrations = "../../migrations")]
async fn rule_id_always_shows_its_owner(pool: PgPool) {
    let db = Storage::from_pool(pool.clone());
    db.add_user(&user("alice")).await.expect("add");
    let insert = async |id: &str, owner: Option<&str>| {
        sqlx::query(
            r#"INSERT INTO rule (id, owner, name, definition)
               VALUES ($1, $2, 'x', '{"kind": "threshold"}')"#,
        )
        .bind(id.to_owned())
        .bind(owner.map(str::to_owned))
        .execute(&pool)
        .await
        .is_ok()
    };
    for (id, owner) in [
        ("alice-gale", None),
        ("system-gale", None),
        ("gale", Some("alice")),
        ("alice", Some("alice")),
        ("alice-", Some("alice")),
        ("alic-gale", Some("alice")),
        ("alice2-gale", Some("alice")),
        ("carol-gale", Some("carol")),
    ] {
        assert!(!insert(id, owner).await, "{id} of {owner:?}");
    }
    assert!(insert("heat", None).await);
    assert!(insert("alice-gale", Some("alice")).await);

    // Giving a rule to someone else or making it a system one is not possible either.
    db.add_user(&user("bob")).await.expect("add");
    for owner in ["'bob'", "NULL"] {
        let sql = format!("UPDATE rule SET owner = {owner} WHERE id = 'alice-gale'");
        let result = sqlx::query(sqlx::AssertSqlSafe(sql)).execute(&pool).await;
        assert!(result.is_err(), "{owner}");
    }
    for name in ["weatherd", "system", "test_alice", "a-b", "A", ""] {
        let sql = format!("INSERT INTO api_user (name) VALUES ('{name}')");
        let result = sqlx::query(sqlx::AssertSqlSafe(sql)).execute(&pool).await;
        assert!(result.is_err(), "{name:?}");
    }
}

#[sqlx::test(migrations = "../../migrations")]
async fn rules_exist_only_for_their_owner(pool: PgPool) {
    let db = Storage::from_pool(pool);
    let (alice, bob) = (user("alice"), user("bob"));
    for name in [&alice, &bob] {
        db.add_user(name).await.expect("add");
    }
    let new = rule(&alice, "gale");
    let CreateOutcome::Created(created) = db.create_user_rule(&alice, &new, 1).await.expect("add")
    else {
        panic!("rule is created");
    };
    assert_eq!(created.definition, Ok(new.definition.clone()));
    let taken = db.create_user_rule(&alice, &new, 1).await.expect("add");
    assert_eq!(taken, CreateOutcome::IdTaken, "reported before the limit");
    let another = rule(&alice, "storm");
    let limited = db.create_user_rule(&alice, &another, 1).await.expect("add");
    assert_eq!(limited, CreateOutcome::LimitReached);

    let off = UserRulePatch {
        enabled: Some(false),
        ..UserRulePatch::default()
    };
    let id = &new.id;
    assert_eq!(db.user_rule(&bob, id).await.expect("get"), None);
    assert!(db.user_rules(&bob).await.expect("list").is_empty());
    assert_eq!(
        db.update_user_rule(&bob, id, &off).await.expect("update"),
        UpdateOutcome::NotFound
    );
    assert!(!db.delete_user_rule(&bob, id).await.expect("delete"));
    assert_eq!(
        db.user_rule(&alice, id).await.expect("get"),
        Some(created),
        "untouched"
    );

    // The engine gets the rules of all owners who have a key.
    db.add_key(&alice, &HASH, DAY).await.expect("key");
    let set = db.rules().await.expect("rules");
    assert!(set.rules.iter().any(|r| r.id == new.id));
}

#[sqlx::test(migrations = "../../migrations")]
async fn unknown_stations_are_those_never_seen(pool: PgPool) {
    let db = Storage::from_pool(pool.clone());
    sqlx::query(
        "INSERT INTO station (id, source, name, lat, lon, updated_at)
         VALUES ('msc-a', 'msc-swob', 'A', 45, -75, now())",
    )
    .execute(&pool)
    .await
    .expect("station");
    let ids = ["msc-a", "msc-zzz"].map(|id| StationId::from(id.to_owned()));
    let unknown = db.unknown_stations(&ids).await.expect("query");
    assert_eq!(unknown.into_iter().collect::<Vec<_>>(), [ids[1].clone()]);
    assert!(db.unknown_stations(&[]).await.expect("query").is_empty());
}
