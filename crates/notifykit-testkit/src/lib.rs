//! Contract tests for NotifyKit backends.
//!
//! The engine relies on promises its backends make: per-tenant cursor
//! order, idempotency, read state, leases, and, for brokers, ordered
//! delivery and honest gap reports. They are written down in the traits'
//! docs ([`NotificationStore`], [`Outbox`], [`DeliveryQueue`],
//! [`WebhookEndpoints`], [`EventBroker`]); this crate checks them, so a new
//! backend (MySQL, MongoDB, RabbitMQ, …) proves itself with one line:
//!
//! ```ignore
//! // tests/contract.rs of a store crate
//! notifykit_testkit::store_contract_tests!(MyStore::connect(test_url()).await.unwrap());
//!
//! // tests/contract.rs of a broker crate: a fixture whose nodes share one deployment
//! notifykit_testkit::broker_contract_tests!(MyCluster::start().await);
//! ```
//!
//! Each macro expands to one `#[tokio::test]` per check, in a module named
//! `store_contract` / `broker_contract`, so failures name the promise that
//! broke. The test crate needs `tokio` with the `macros` and
//! `rt-multi-thread` features.
//!
//! The expression is evaluated afresh for every check, and its temporaries
//! (a container handle, say) live until the check ends. Checks use their own
//! random tenants, so a store or broker shared between checks works too.
//!
//! Optional parts are checked when the store provides them: the outbox
//! ([`NotificationStore::outbox`]), delivery queues
//! ([`NotificationStore::deliveries`]) and tenant webhook endpoints
//! ([`NotificationStore::webhook_endpoints`]). A check of a missing part
//! passes without doing anything.
//!
//! The checks the engine needs but a kit can't provoke stay with each
//! backend's own tests: outages (except through
//! [`BrokerCluster::interrupt`]), retention by size, decoding foreign
//! messages, connection errors.
//!
//! [`NotificationStore`]: notifykit_core::NotificationStore
//! [`NotificationStore::outbox`]: notifykit_core::NotificationStore::outbox
//! [`NotificationStore::deliveries`]: notifykit_core::NotificationStore::deliveries
//! [`NotificationStore::webhook_endpoints`]: notifykit_core::NotificationStore::webhook_endpoints
//! [`Outbox`]: notifykit_core::Outbox
//! [`DeliveryQueue`]: notifykit_core::DeliveryQueue
//! [`WebhookEndpoints`]: notifykit_core::webhooks::WebhookEndpoints
//! [`EventBroker`]: notifykit_core::EventBroker

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "a test kit: a broken promise fails the check, like assert!"
)]

pub mod broker;
pub mod store;
mod support;

pub use broker::BrokerCluster;
pub use notifykit_core::async_trait;

/// One `#[tokio::test]` per store check, in a module `store_contract`.
///
/// The argument is an expression, evaluated in each test, that yields a
/// [`NotificationStore`](notifykit_core::NotificationStore); it may `.await`,
/// and may use items of the calling module. To check several configurations
/// in one file, name each module: `store_contract_tests!(small_batches,
/// expr)`.
#[macro_export]
macro_rules! store_contract_tests {
    ($store:expr) => {
        $crate::store_contract_tests!(store_contract, $store);
    };
    ($module:ident, $store:expr) => {
        $crate::__contract_tests!(
            $module,
            store,
            $store,
            [
                cursors_increase_per_tenant,
                concurrent_writes_get_distinct_cursors_and_readers_see_a_prefix,
                idempotency_keys_are_per_tenant,
                concurrent_duplicates_store_once,
                replay_returns_what_the_recipient_may_see,
                head_is_below_every_later_cursor,
                inbox_is_newest_first_and_pages,
                read_state_is_per_user,
                read_all_is_capped_at_the_head,
                prune_removes_old_notifications_and_their_keys,
                outbox_relays_each_tenant_in_cursor_order_and_resumes,
                outbox_lease_is_exclusive,
                dispatches_are_queued_with_the_notification_and_leased,
                deliveries_complete_once_per_attempt,
                device_destinations_expand_and_tokens_have_one_owner,
                webhook_endpoints_stay_in_their_tenant_and_limit,
            ]
        );
    };
}

/// One `#[tokio::test]` per broker check, in a module `broker_contract`.
///
/// The argument is an expression, evaluated in each test, that yields a
/// [`BrokerCluster`]: a deployment whose nodes reach each other. As with
/// [`store_contract_tests!`], a module name may come first.
#[macro_export]
macro_rules! broker_contract_tests {
    ($cluster:expr) => {
        $crate::broker_contract_tests!(broker_contract, $cluster);
    };
    ($module:ident, $cluster:expr) => {
        $crate::__contract_tests!(
            $module,
            broker,
            $cluster,
            [
                delivers_by_pattern_between_nodes,
                keeps_each_tenants_order,
                events_arrive_intact,
                watch_delivers_only_watched_keys,
                reports_a_gap_when_events_may_be_lost,
            ]
        );
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __contract_tests {
    ($module:ident, $kind:ident, $make:expr, [$($check:ident),* $(,)?]) => {
        mod $module {
            #[allow(unused_imports, reason = "for `$make`, which may need none of the caller's items")]
            use super::*;
            $(
                #[::tokio::test(flavor = "multi_thread", worker_threads = 4)]
                async fn $check() {
                    $crate::$kind::$check($make).await;
                }
            )*
        }
    };
}
