use super::*;

#[test]
fn lock_key_is_stable_and_per_schema() {
    assert_eq!(lock_key("notifykit"), lock_key("notifykit"));
    assert_ne!(lock_key("notifykit"), lock_key("notifykit_staging"));
}

#[test]
fn debug_never_prints_the_url() {
    let config = PostgresConfig {
        url: "postgres://app:s3cret@db/app".into(),
        ..PostgresConfig::default()
    };
    assert!(!format!("{config:?}").contains("s3cret"));
}

/// The relay lock's session must notice a vanished leader whether it was
/// idle (keepalives) or sending (`tcp_user_timeout`).
#[test]
fn the_lock_connection_detects_a_vanished_leader() {
    let base: PgConnectOptions = "postgres://localhost/notifykit".parse().unwrap();
    let options = outbox::lock_options(&base.options([("statement_timeout", "5000ms")]));
    let startup = options.get_options().unwrap_or_default();
    assert!(startup.contains("statement_timeout=5000ms"), "{startup:?}");
    for setting in [
        "tcp_keepalives_idle=10",
        "tcp_keepalives_interval=5",
        "tcp_keepalives_count=3",
        "tcp_user_timeout=25000",
    ] {
        assert!(
            startup.contains(setting),
            "{setting} missing from {startup:?}"
        );
    }
}

/// `connect` and `migrate` must stay usable where a `Send` future is
/// required (spawned tasks, a server's backend registry).
mod send_futures {
    use super::*;

    fn is_send<T: Send>(_: &T) {}

    #[test]
    fn connect_and_migrate_are_send() {
        is_send(&PostgresStore::connect(PostgresConfig::default()));
        let migrate = |store: &'static PostgresStore| store.migrate();
        let _ = |store: &'static PostgresStore| is_send(&migrate(store));
    }
}
