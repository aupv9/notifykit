//! A bearer token shared by every delivery, refreshed by one of them.

use std::time::{Duration, Instant};

use tokio::sync::Mutex;

struct Cached {
    token: String,
    refresh_at: Instant,
}

/// Holds the current token. While one delivery refreshes it, the others
/// wait for that refresh instead of starting their own.
#[derive(Default)]
pub(crate) struct TokenCache {
    current: Mutex<Option<Cached>>,
}

impl TokenCache {
    /// The cached token, or a new one from `refresh`, which returns the token
    /// and how long to keep using it.
    pub(crate) async fn get<F, Fut>(&self, refresh: F) -> Result<String, String>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(String, Duration), String>>,
    {
        let mut current = self.current.lock().await;
        if let Some(cached) = current.as_ref()
            && cached.refresh_at > Instant::now()
        {
            return Ok(cached.token.clone());
        }
        let (token, keep_for) = refresh().await?;
        *current = Some(Cached {
            token: token.clone(),
            refresh_at: Instant::now() + keep_for,
        });
        Ok(token)
    }

    /// The provider rejected `token`: forget it, unless a newer one has
    /// already replaced it.
    pub(crate) async fn reject(&self, token: &str) {
        let mut current = self.current.lock().await;
        if current.as_ref().is_some_and(|cached| cached.token == token) {
            *current = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use super::*;

    #[tokio::test]
    async fn concurrent_callers_share_one_refresh() {
        let cache = Arc::new(TokenCache::default());
        let refreshes = Arc::new(AtomicUsize::new(0));
        let calls = (0..20).map(|_| {
            let (cache, refreshes) = (Arc::clone(&cache), Arc::clone(&refreshes));
            tokio::spawn(async move {
                cache
                    .get(|| async move {
                        refreshes.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        Ok(("t1".into(), Duration::from_secs(60)))
                    })
                    .await
            })
        });
        for call in calls {
            assert_eq!(call.await.unwrap().unwrap(), "t1");
        }
        assert_eq!(refreshes.load(Ordering::SeqCst), 1);

        // A stale rejection doesn't drop a newer token; a current one does.
        cache.reject("t0").await;
        let again = cache
            .get(|| async { Ok(("t2".into(), Duration::from_secs(60))) })
            .await;
        assert_eq!(again.unwrap(), "t1");
        cache.reject("t1").await;
        let fresh = cache
            .get(|| async { Ok(("t2".into(), Duration::from_secs(60))) })
            .await;
        assert_eq!(fresh.unwrap(), "t2");
        // Expired: refreshed.
        let cache = TokenCache::default();
        cache
            .get(|| async { Ok(("a".into(), Duration::ZERO)) })
            .await
            .unwrap();
        let next = cache
            .get(|| async { Ok(("b".into(), Duration::from_secs(60))) })
            .await;
        assert_eq!(next.unwrap(), "b");
        // A failed refresh leaves nothing cached and reports the error.
        let failed = TokenCache::default()
            .get(|| async { Err::<(String, Duration), _>("down".into()) })
            .await;
        assert_eq!(failed.unwrap_err(), "down");
    }
}
