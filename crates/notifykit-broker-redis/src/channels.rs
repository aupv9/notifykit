use notifykit_core::{RoutingKey, RoutingPattern};

/// Maps routing keys and patterns to Redis channel names.
#[derive(Clone, Debug)]
pub(crate) struct Channels {
    prefix: String,
}

/// What to SUBSCRIBE (exact channels) and PSUBSCRIBE (glob patterns) to.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Subscription {
    pub channels: Vec<String>,
    pub patterns: Vec<String>,
}

impl Channels {
    pub fn new(prefix: &str) -> Self {
        Self {
            prefix: prefix.to_owned(),
        }
    }

    pub fn channel(&self, key: &RoutingKey) -> String {
        format!("{}:{key}", self.prefix)
    }

    pub fn subscription(&self, pattern: &RoutingPattern) -> Subscription {
        let prefix = escape_glob(&self.prefix);
        match pattern {
            RoutingPattern::All => Subscription {
                channels: Vec::new(),
                patterns: vec![format!("{prefix}:t:*")],
            },
            // `t:{tenant}:*` alone would miss the tenant channel itself, and
            // `t:{tenant}*` would also match tenants that merely share a prefix.
            RoutingPattern::Tenant(tenant) => Subscription {
                channels: vec![self.channel(&RoutingKey::tenant(tenant.clone()))],
                patterns: vec![format!("{prefix}:t:{}:*", escape_glob(tenant.as_str()))],
            },
            RoutingPattern::Key(key) => Subscription {
                channels: vec![self.channel(key)],
                patterns: Vec::new(),
            },
            // Starts empty; channels are added through `watch`.
            RoutingPattern::Watched => Subscription::default(),
        }
    }
}

/// Escapes Redis glob metacharacters. Validated ids cannot contain them, but
/// the prefix is free-form and patterns may be built from unvalidated input.
fn escape_glob(input: &str) -> String {
    let mut escaped = String::with_capacity(input.len());
    for ch in input.chars() {
        if matches!(ch, '*' | '?' | '[' | ']' | '\\') {
            escaped.push('\\');
        }
        escaped.push(ch);
    }
    escaped
}

#[cfg(test)]
mod tests {
    use notifykit_types::{TenantId, UserId};

    use super::*;

    #[test]
    fn channel_names() {
        let channels = Channels::new("nk");
        let tenant = TenantId::new("acme");
        assert_eq!(
            channels.channel(&RoutingKey::tenant(tenant.clone())),
            "nk:t:acme"
        );
        assert_eq!(
            channels.channel(&RoutingKey::user(tenant, UserId::new("u1"))),
            "nk:t:acme:u:u1"
        );
    }

    #[test]
    fn subscriptions() {
        let channels = Channels::new("nk");
        assert_eq!(
            channels.subscription(&RoutingPattern::All),
            Subscription {
                channels: vec![],
                patterns: vec!["nk:t:*".into()]
            }
        );
        assert_eq!(
            channels.subscription(&RoutingPattern::Tenant(TenantId::new("acme"))),
            Subscription {
                channels: vec!["nk:t:acme".into()],
                patterns: vec!["nk:t:acme:*".into()]
            }
        );
    }

    #[test]
    fn prefix_metacharacters_are_escaped_in_patterns() {
        let channels = Channels::new("env[1]*");
        assert_eq!(
            channels.subscription(&RoutingPattern::All).patterns,
            vec![r"env\[1\]\*:t:*".to_owned()]
        );
        // Exact channel names are not patterns and stay as they are.
        assert_eq!(
            channels.channel(&RoutingKey::tenant(TenantId::new("a"))),
            "env[1]*:t:a"
        );
    }
}
