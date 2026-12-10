//! Authentication metrics (see `notifykit_core::metrics` for conventions).

use metrics::describe_counter;

pub const AUTH_REJECTIONS_TOTAL: &str = "notifykit_auth_rejections_total";
pub const JWKS_REFRESHES_TOTAL: &str = "notifykit_auth_jwks_refreshes_total";

pub fn describe() {
    describe_counter!(
        AUTH_REJECTIONS_TOTAL,
        "Tokens rejected, by reason (expired, bad_signature, unknown_key, …). A spike in \
         bad_signature or unknown_key suggests forged tokens or a misconfigured issuer."
    );
    describe_counter!(
        JWKS_REFRESHES_TOTAL,
        "JWKS fetches after startup, by result (ok, error)."
    );
}
