//! `notifykit-server check-push`: tries the push credentials and exits.

use notifykit::{
    BoxError,
    push::{CheckOutcome, PushChannel, PushCheck},
};

use crate::config::Config;

/// Prints each provider's answer; an error unless all accepted.
pub async fn run(check: &PushCheck) -> Result<(), BoxError> {
    let config = Config::load()?;
    let Some(push) = config.channels.push_config() else {
        return Err(
            "push isn't configured: set [channels.fcm], [channels.apns] or both (or their \
             NOTIFYKIT_CHANNELS__FCM__* / NOTIFYKIT_CHANNELS__APNS__* variables)"
                .into(),
        );
    };
    let push = PushChannel::new(push)?;
    let outcomes = push.check(check).await;
    let (report, passed) = report(&outcomes);
    print!("{report}");
    if passed {
        Ok(())
    } else {
        Err("push check failed: see above".into())
    }
}

/// One line per provider, and whether every one passed.
fn report(outcomes: &[CheckOutcome]) -> (String, bool) {
    let mut text = String::new();
    for outcome in outcomes {
        let verdict = if outcome.ok { "ok" } else { "FAILED" };
        text.push_str(&format!(
            "{:<5} {verdict:<6} {}\n",
            outcome.platform, outcome.detail
        ));
    }
    let passed = !outcomes.is_empty() && outcomes.iter().all(|outcome| outcome.ok);
    (text, passed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn outcome(platform: &'static str, ok: bool) -> CheckOutcome {
        CheckOutcome {
            platform,
            ok,
            detail: format!("{platform} said so"),
        }
    }

    #[test]
    fn passes_only_when_every_provider_accepted() {
        let (text, passed) = report(&[outcome("fcm", true), outcome("apns", true)]);
        assert!(passed);
        assert_eq!(
            text,
            "fcm   ok     fcm said so\napns  ok     apns said so\n"
        );

        let (text, passed) = report(&[outcome("fcm", true), outcome("apns", false)]);
        assert!(!passed);
        assert!(text.contains("apns  FAILED apns said so"));

        assert!(!report(&[]).1, "nothing checked is not a pass");
    }
}
