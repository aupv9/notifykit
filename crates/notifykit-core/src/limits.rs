//! Per-tenant limits: how fast a tenant may send, and how many live
//! connections it may hold.
//!
//! Each node enforces them on its own, without coordinating: behind a load
//! balancer spreading a tenant over `n` nodes, the tenant gets up to `n`
//! times these. Size them per node (the cluster-wide budget divided by the
//! replicas that serve it).

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use dashmap::DashMap;
use notifykit_types::TenantId;
use serde::{Deserialize, Serialize};

/// Per-tenant limits on one node. `0` means no limit.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TenantLimits {
    /// Notifications per second a tenant may send through
    /// [`NotifyKit::send`](crate::NotifyKit::send). Beyond it, `send`
    /// returns [`SendError::RateLimited`](crate::SendError::RateLimited).
    pub publish_per_sec: u32,
    /// Notifications a tenant may send at once after a quiet spell, above
    /// the steady rate. `0`: one second's worth (`publish_per_sec`).
    pub publish_burst: u32,
    /// Live connections (SSE, WebSocket, gRPC streams) a tenant may hold.
    /// Beyond it, [`NotifyKit::connect`](crate::NotifyKit::connect) returns
    /// [`ConnectError::TooManyConnections`](crate::ConnectError::TooManyConnections).
    pub connections: u32,
    /// Tenants with limits of their own. A field left out falls back to the
    /// limit above; `0` lifts it for that tenant.
    pub overrides: Vec<TenantOverride>,
}

/// One tenant's own limits, see [`TenantLimits`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TenantOverride {
    pub tenant: TenantId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publish_per_sec: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publish_burst: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connections: Option<u32>,
}

/// One tenant's limits, resolved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Limits {
    publish_per_sec: u32,
    publish_burst: u32,
    connections: u32,
}

impl Limits {
    fn burst(self) -> f64 {
        let burst = if self.publish_burst == 0 {
            self.publish_per_sec
        } else {
            self.publish_burst
        };
        f64::from(burst.max(1))
    }
}

/// A token bucket: `tokens` grow at the tenant's rate up to its burst, and
/// each notification takes one.
struct Bucket {
    tokens: f64,
    refilled: Instant,
}

impl Bucket {
    fn refill(&mut self, limits: Limits, now: Instant) {
        let elapsed = now.saturating_duration_since(self.refilled).as_secs_f64();
        self.tokens =
            (self.tokens + elapsed * f64::from(limits.publish_per_sec)).min(limits.burst());
        self.refilled = now;
    }
}

/// Buckets kept before idle ones (full again) are dropped.
const SWEEP_FLOOR: usize = 1024;

/// Enforces [`TenantLimits`] on this node.
pub(crate) struct Limiter {
    defaults: Limits,
    overrides: HashMap<TenantId, Limits>,
    buckets: DashMap<TenantId, Bucket>,
    sweep_at: AtomicUsize,
    connections: DashMap<TenantId, u32>,
}

impl Limiter {
    pub(crate) fn new(config: &TenantLimits) -> Self {
        let defaults = Limits {
            publish_per_sec: config.publish_per_sec,
            publish_burst: config.publish_burst,
            connections: config.connections,
        };
        let overrides = config
            .overrides
            .iter()
            .map(|o| {
                let limits = Limits {
                    publish_per_sec: o.publish_per_sec.unwrap_or(defaults.publish_per_sec),
                    publish_burst: o.publish_burst.unwrap_or(defaults.publish_burst),
                    connections: o.connections.unwrap_or(defaults.connections),
                };
                (o.tenant.clone(), limits)
            })
            .collect();
        Self {
            defaults,
            overrides,
            buckets: DashMap::new(),
            sweep_at: AtomicUsize::new(SWEEP_FLOOR),
            connections: DashMap::new(),
        }
    }

    fn limits(&self, tenant: &TenantId) -> Limits {
        self.overrides.get(tenant).copied().unwrap_or(self.defaults)
    }

    /// Takes one notification from `tenant`'s budget, or says how long until
    /// the next one fits.
    pub(crate) fn try_send(&self, tenant: &TenantId) -> Result<(), Duration> {
        let limits = self.limits(tenant);
        if limits.publish_per_sec == 0 {
            return Ok(());
        }
        let now = Instant::now();
        let result = {
            let mut bucket = self
                .buckets
                .entry(tenant.clone())
                .or_insert_with(|| Bucket {
                    tokens: limits.burst(),
                    refilled: now,
                });
            bucket.refill(limits, now);
            if bucket.tokens >= 1.0 {
                bucket.tokens -= 1.0;
                Ok(())
            } else {
                let wait = (1.0 - bucket.tokens) / f64::from(limits.publish_per_sec);
                Err(Duration::from_secs_f64(wait))
            }
        };
        self.sweep(now);
        result
    }

    /// Drops the buckets of tenants that have been quiet long enough to be
    /// full again (a new bucket starts full, so nothing changes for them),
    /// once there are twice as many as after the last sweep.
    fn sweep(&self, now: Instant) {
        let sweep_at = self.sweep_at.load(Ordering::Relaxed);
        if self.buckets.len() < sweep_at {
            return;
        }
        self.buckets.retain(|tenant, bucket| {
            let limits = self.limits(tenant);
            bucket.refill(limits, now);
            bucket.tokens < limits.burst()
        });
        let next = (self.buckets.len() * 2).max(SWEEP_FLOOR);
        self.sweep_at.store(next, Ordering::Relaxed);
    }

    /// Counts a new connection of `tenant`, or returns its limit if it has
    /// reached it. The connection counts until the permit is dropped.
    pub(crate) fn try_connect(
        self: &Arc<Self>,
        tenant: &TenantId,
    ) -> Result<Option<ConnectionPermit>, u32> {
        let limit = self.limits(tenant).connections;
        if limit == 0 {
            return Ok(None);
        }
        let mut open = self.connections.entry(tenant.clone()).or_insert(0);
        if *open >= limit {
            return Err(limit);
        }
        *open += 1;
        Ok(Some(ConnectionPermit {
            limiter: Arc::clone(self),
            tenant: tenant.clone(),
        }))
    }

    #[cfg(test)]
    fn open_connections(&self, tenant: &TenantId) -> u32 {
        self.connections.get(tenant).map_or(0, |open| *open)
    }
}

/// One counted connection; see [`Limiter::try_connect`].
pub(crate) struct ConnectionPermit {
    limiter: Arc<Limiter>,
    tenant: TenantId,
}

impl Drop for ConnectionPermit {
    fn drop(&mut self) {
        if let Some(mut open) = self.limiter.connections.get_mut(&self.tenant) {
            *open = open.saturating_sub(1);
        }
        // Under the shard lock: a connection counted in between keeps it.
        self.limiter
            .connections
            .remove_if(&self.tenant, |_, open| *open == 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tenant(id: &str) -> TenantId {
        TenantId::new(id)
    }

    fn limiter(config: TenantLimits) -> Arc<Limiter> {
        Arc::new(Limiter::new(&config))
    }

    #[test]
    fn no_limits_by_default() {
        let limiter = limiter(TenantLimits::default());
        for _ in 0..10_000 {
            limiter.try_send(&tenant("t")).unwrap();
        }
        let permits: Vec<_> = (0..1000)
            .map(|_| limiter.try_connect(&tenant("t")).unwrap())
            .collect();
        assert!(permits.iter().all(Option::is_none));
    }

    #[test]
    fn a_tenant_may_send_its_burst_then_its_rate() {
        let limiter = limiter(TenantLimits {
            publish_per_sec: 10,
            publish_burst: 5,
            ..TenantLimits::default()
        });
        for _ in 0..5 {
            limiter.try_send(&tenant("t")).unwrap();
        }
        let wait = limiter.try_send(&tenant("t")).unwrap_err();
        assert!(
            wait > Duration::from_millis(50) && wait <= Duration::from_millis(100),
            "one token every 100 ms: {wait:?}"
        );
        // Other tenants have their own budget.
        limiter.try_send(&tenant("other")).unwrap();

        std::thread::sleep(wait);
        limiter.try_send(&tenant("t")).unwrap();
        limiter.try_send(&tenant("t")).unwrap_err();
    }

    #[test]
    fn the_burst_defaults_to_one_second_of_the_rate() {
        let limiter = limiter(TenantLimits {
            publish_per_sec: 20,
            ..TenantLimits::default()
        });
        let accepted = (0..100)
            .filter(|_| limiter.try_send(&tenant("t")).is_ok())
            .count();
        assert_eq!(accepted, 20);
    }

    #[test]
    fn overrides_replace_some_limits_and_lift_others() {
        let limiter = limiter(TenantLimits {
            publish_per_sec: 2,
            connections: 1,
            overrides: vec![
                TenantOverride {
                    tenant: tenant("big"),
                    publish_per_sec: Some(50),
                    publish_burst: None,
                    connections: None,
                },
                TenantOverride {
                    tenant: tenant("internal"),
                    publish_per_sec: Some(0),
                    publish_burst: None,
                    connections: Some(0),
                },
            ],
            ..TenantLimits::default()
        });
        let accepted = |name: &str| {
            (0..1000)
                .filter(|_| limiter.try_send(&tenant(name)).is_ok())
                .count()
        };
        assert_eq!(accepted("small"), 2);
        assert_eq!(accepted("big"), 50);
        assert_eq!(accepted("internal"), 1000);

        // "big" keeps the default connection limit; "internal" has none.
        let _big = limiter.try_connect(&tenant("big")).unwrap();
        assert_eq!(limiter.try_connect(&tenant("big")).err(), Some(1));
        let internal: Vec<_> = (0..100)
            .map(|_| limiter.try_connect(&tenant("internal")).unwrap())
            .collect();
        assert!(internal.iter().all(Option::is_none));
    }

    #[test]
    fn a_closed_connection_frees_its_place() {
        let limiter = limiter(TenantLimits {
            connections: 2,
            ..TenantLimits::default()
        });
        let first = limiter.try_connect(&tenant("t")).unwrap();
        let _second = limiter.try_connect(&tenant("t")).unwrap();
        assert_eq!(limiter.try_connect(&tenant("t")).err(), Some(2));
        let _other = limiter.try_connect(&tenant("other")).unwrap();

        drop(first);
        assert_eq!(limiter.open_connections(&tenant("t")), 1);
        let _third = limiter.try_connect(&tenant("t")).unwrap();
        assert_eq!(limiter.try_connect(&tenant("t")).err(), Some(2));
    }

    #[test]
    fn counts_go_away_with_the_last_connection() {
        let limiter = limiter(TenantLimits {
            connections: 3,
            ..TenantLimits::default()
        });
        let permits: Vec<_> = (0..3)
            .map(|_| limiter.try_connect(&tenant("t")).unwrap())
            .collect();
        drop(permits);
        assert!(limiter.connections.is_empty());
    }

    #[test]
    fn quiet_tenants_buckets_are_swept() {
        let limiter = limiter(TenantLimits {
            publish_per_sec: 1_000_000,
            ..TenantLimits::default()
        });
        for i in 0..SWEEP_FLOOR * 3 {
            limiter.try_send(&tenant(&format!("t{i}"))).unwrap();
        }
        // At a million per second, each bucket is full again within a
        // microsecond, so every sweep empties the map.
        assert!(
            limiter.buckets.len() <= SWEEP_FLOOR,
            "{} buckets",
            limiter.buckets.len()
        );
    }

    #[test]
    fn parses_from_config() {
        let limits: TenantLimits = serde_json::from_value(serde_json::json!({
            "publish_per_sec": 100,
            "connections": 500,
            "overrides": [{"tenant": "acme", "publish_per_sec": 1000}],
        }))
        .unwrap();
        assert_eq!(limits.publish_burst, 0);
        assert_eq!(limits.overrides[0].tenant, tenant("acme"));
        assert_eq!(limits.overrides[0].connections, None);
    }
}
