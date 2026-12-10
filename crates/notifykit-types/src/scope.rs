use crate::TenantId;

/// Which tenants a caller may act on, e.g. publish to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TenantScope {
    /// Platform-level callers.
    Any,
    /// The common case: a service acting for its own tenant.
    Only(TenantId),
}

impl TenantScope {
    pub fn allows(&self, tenant: &TenantId) -> bool {
        match self {
            Self::Any => true,
            Self::Only(allowed) => allowed == tenant,
        }
    }
}
