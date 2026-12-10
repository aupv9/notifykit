//! Subject names: `{prefix}.t.{tenant}` per tenant.

use notifykit_core::RoutingPattern;
use notifykit_types::TenantId;

#[derive(Clone, Debug)]
pub(crate) struct Subjects {
    prefix: String,
}

#[derive(Debug, thiserror::Error)]
#[error(
    "invalid NATS subject prefix {0:?}: dot-separated tokens, none empty, without \
     whitespace, `*` or `>`"
)]
pub(crate) struct InvalidPrefix(String);

impl Subjects {
    pub fn new(prefix: &str) -> Result<Self, InvalidPrefix> {
        let valid = !prefix.is_empty()
            && prefix.split('.').all(|token| {
                !token.is_empty()
                    && !token
                        .chars()
                        .any(|ch| ch.is_whitespace() || ch.is_control() || matches!(ch, '*' | '>'))
            });
        if !valid {
            return Err(InvalidPrefix(prefix.to_owned()));
        }
        Ok(Self {
            prefix: prefix.to_owned(),
        })
    }

    pub fn tenant(&self, tenant: &TenantId) -> String {
        format!("{}.t.{}", self.prefix, token(tenant.as_str()))
    }

    /// Static subscriptions for a pattern; `Watched` starts with none and a
    /// `Key` gets its tenant's subject (filtered locally to the key).
    pub fn subscriptions(&self, pattern: &RoutingPattern) -> Vec<String> {
        match pattern {
            RoutingPattern::All => vec![format!("{}.t.*", self.prefix)],
            RoutingPattern::Tenant(tenant) => vec![self.tenant(tenant)],
            RoutingPattern::Key(key) => vec![self.tenant(key.tenant_id())],
            RoutingPattern::Watched => Vec::new(),
        }
    }

    /// Nobody subscribes here: requests get "no responders" from the server.
    pub fn probe(&self) -> String {
        format!("{}._probe", self.prefix)
    }
}

/// One subject token for an id. Valid ids are `[A-Za-z0-9._@-]`; `.` would
/// split the token, so it (and, for robustness, anything else a token can't
/// hold, and `%` itself) is percent-encoded. Injective, so two tenants can
/// never share a subject.
fn token(id: &str) -> String {
    let mut out = String::with_capacity(id.len());
    for ch in id.chars() {
        if matches!(ch, '.' | '*' | '>' | '%') || ch.is_whitespace() || ch.is_control() {
            for byte in ch.to_string().bytes() {
                out.push_str(&format!("%{byte:02X}"));
            }
        } else {
            out.push(ch);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use notifykit_core::RoutingKey;
    use notifykit_types::UserId;

    use super::*;

    #[test]
    fn one_subject_per_tenant_whatever_the_target() {
        let subjects = Subjects::new("nk.prod").unwrap();
        let acme = TenantId::new("acme");
        assert_eq!(subjects.tenant(&acme), "nk.prod.t.acme");
        let user = RoutingKey::user(acme, UserId::new("alice"));
        assert_eq!(
            subjects.subscriptions(&RoutingPattern::Key(user)),
            ["nk.prod.t.acme"]
        );
        assert_eq!(
            subjects.subscriptions(&RoutingPattern::All),
            ["nk.prod.t.*"]
        );
        assert!(subjects.subscriptions(&RoutingPattern::Watched).is_empty());
    }

    #[test]
    fn dots_in_ids_stay_inside_one_token() {
        let subjects = Subjects::new("nk").unwrap();
        // Distinct tenants never collide, and `*` still matches each as one token.
        assert_eq!(subjects.tenant(&TenantId::new("a.b")), "nk.t.a%2Eb");
        assert_eq!(subjects.tenant(&TenantId::new("a%2Eb")), "nk.t.a%252Eb");
        assert_eq!(subjects.tenant(&TenantId::new("x@y.com")), "nk.t.x@y%2Ecom");
    }

    #[test]
    fn prefixes_are_checked() {
        for bad in ["", "a..b", ".a", "a.", "a b", "a.*", "a.>"] {
            assert!(Subjects::new(bad).is_err(), "{bad:?}");
        }
        assert!(Subjects::new("notifykit").is_ok());
        assert!(Subjects::new("org-1.notifykit_v1").is_ok());
    }
}
