//! External delivery a durable notification asks for, besides live streams
//! and the inbox: a push to the recipients' devices, an email.
//!
//! Webhooks aren't requested here: they are subscriptions configured on the
//! server, and receive matching notifications whether asked or not.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::ValidationError;

/// Most addresses one notification may email.
pub const MAX_EMAIL_RECIPIENTS: usize = 50;
/// Longest push title, in characters.
pub const MAX_PUSH_TITLE: usize = 256;
/// Longest push body, in characters.
pub const MAX_PUSH_BODY: usize = 4_000;
/// Push `data` keys and values together, in bytes (APNs and FCM allow 4 KiB
/// per message, title and body included).
pub const MAX_PUSH_DATA_BYTES: usize = 3_000;
/// Longest email subject, in characters.
pub const MAX_EMAIL_SUBJECT: usize = 900;

/// `"channels"` in a publish request: `{"push": {...}, "email": {...}}`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct Channels {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub push: Option<PushMessage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<EmailMessage>,
}

/// Sent to every registered device of every recipient.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct PushMessage {
    pub title: String,
    pub body: String,
    /// Extra key/value pairs for the app (FCM `data`, APNs custom keys).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub data: BTreeMap<String, String>,
}

/// Sent to the listed addresses, one message per address. The recipients'
/// addresses come from the publisher: NotifyKit keeps no address book.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct EmailMessage {
    pub to: Vec<String>,
    pub subject: String,
    /// Plain text body. At least one of `text` and `html` is required.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub html: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
}

impl Channels {
    pub fn is_empty(&self) -> bool {
        self.push.is_none() && self.email.is_none()
    }

    /// Names of the channels asked for: `"push"`, `"email"`.
    pub fn requested(&self) -> impl Iterator<Item = &'static str> {
        [
            self.push.as_ref().map(|_| "push"),
            self.email.as_ref().map(|_| "email"),
        ]
        .into_iter()
        .flatten()
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        if let Some(push) = &self.push {
            push.validate()?;
        }
        if let Some(email) = &self.email {
            email.validate()?;
        }
        Ok(())
    }
}

impl PushMessage {
    pub fn new(title: impl Into<String>, body: impl Into<String>) -> Self {
        Self {
            title: title.into(),
            body: body.into(),
            data: BTreeMap::new(),
        }
    }

    pub fn data(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.data.insert(key.into(), value.into());
        self
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        one_line("channels.push.title", &self.title, MAX_PUSH_TITLE)?;
        text("channels.push.body", &self.body, MAX_PUSH_BODY)?;
        let size: usize = self.data.iter().map(|(k, v)| k.len() + v.len()).sum();
        if size > MAX_PUSH_DATA_BYTES {
            return Err(invalid(
                "channels.push.data",
                format!(
                    "keys and values add up to {size} bytes; the limit is {MAX_PUSH_DATA_BYTES}"
                ),
            ));
        }
        // Reserved by the providers (FCM rejects them, APNs owns "aps").
        if let Some(key) = self.data.keys().find(|key| {
            key.is_empty()
                || *key == "aps"
                || *key == "from"
                || key.starts_with("google.")
                || key.starts_with("gcm.")
        }) {
            return Err(invalid(
                "channels.push.data",
                format!("{key:?} is reserved by FCM or APNs"),
            ));
        }
        Ok(())
    }
}

impl EmailMessage {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.to.is_empty() || self.to.len() > MAX_EMAIL_RECIPIENTS {
            return Err(invalid(
                "channels.email.to",
                format!("needs between 1 and {MAX_EMAIL_RECIPIENTS} addresses"),
            ));
        }
        for address in &self.to {
            email_address("channels.email.to", address)?;
        }
        if let Some(reply_to) = &self.reply_to {
            email_address("channels.email.reply_to", reply_to)?;
        }
        one_line("channels.email.subject", &self.subject, MAX_EMAIL_SUBJECT)?;
        if self.text.is_none() && self.html.is_none() {
            return Err(invalid("channels.email", "needs a text or an html body"));
        }
        Ok(())
    }
}

fn invalid(field: &'static str, reason: impl Into<String>) -> ValidationError {
    ValidationError::Channel {
        field,
        reason: reason.into(),
    }
}

/// Non-empty, at most `max` characters, no control characters but line
/// breaks and tabs.
fn text(field: &'static str, value: &str, max: usize) -> Result<(), ValidationError> {
    let count = value.chars().count();
    if count == 0 || count > max {
        return Err(ValidationError::Length { field, max });
    }
    if let Some(ch) = value
        .chars()
        .find(|ch| ch.is_control() && !matches!(ch, '\n' | '\r' | '\t'))
    {
        return Err(ValidationError::InvalidChar { field, ch });
    }
    Ok(())
}

/// Like [`text`], and no line breaks: these end up in mail headers.
fn one_line(field: &'static str, value: &str, max: usize) -> Result<(), ValidationError> {
    text(field, value, max)?;
    if let Some(ch) = value.chars().find(|ch| matches!(ch, '\n' | '\r')) {
        return Err(ValidationError::InvalidChar { field, ch });
    }
    Ok(())
}

/// `local@domain`, nothing that could smuggle another header or recipient.
/// The SMTP channel parses it fully when sending.
fn email_address(field: &'static str, value: &str) -> Result<(), ValidationError> {
    let well_formed = (3..=254).contains(&value.len())
        && value
            .rsplit_once('@')
            .is_some_and(|(local, domain)| !local.is_empty() && !domain.is_empty())
        && !value
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control() || "<>,;\"()[]\\".contains(ch));
    if well_formed {
        Ok(())
    } else {
        Err(invalid(field, format!("{value:?} is not an email address")))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn email(to: &[&str]) -> EmailMessage {
        EmailMessage {
            to: to.iter().map(|s| (*s).to_owned()).collect(),
            subject: "Order SO123 completed".into(),
            text: Some("It's on its way.".into()),
            html: None,
            reply_to: None,
        }
    }

    #[test]
    fn deserializes_the_documented_shape() {
        let channels: Channels = serde_json::from_value(json!({
            "push": { "title": "Order completed", "body": "SO123 is on its way", "data": { "order_id": "SO123" } },
            "email": { "to": ["alice@example.com"], "subject": "Order completed", "html": "<p>Done</p>" }
        }))
        .unwrap();
        assert_eq!(channels.validate(), Ok(()));
        assert_eq!(channels.requested().collect::<Vec<_>>(), ["push", "email"]);
        assert_eq!(channels.push.unwrap().data["order_id"], "SO123");
        assert!(serde_json::from_value::<Channels>(json!({ "sms": {} })).is_err());
        assert!(Channels::default().is_empty());
    }

    #[test]
    fn email_addresses_and_headers_stay_clean() {
        assert_eq!(
            email(&["alice@example.com", "b@localhost"]).validate(),
            Ok(())
        );
        for bad in [
            "alice",
            "@example.com",
            "alice@",
            "alice@example.com, bob@example.com",
            "Alice <alice@example.com>",
            "alice@example.com\r\nBcc: eve@example.com",
        ] {
            assert!(email(&[bad]).validate().is_err(), "{bad:?}");
        }
        assert!(email(&[]).validate().is_err());
        let many: Vec<String> = (0..=MAX_EMAIL_RECIPIENTS)
            .map(|i| format!("u{i}@example.com"))
            .collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        assert!(email(&many).validate().is_err());

        let mut injected = email(&["alice@example.com"]);
        injected.subject = "Hi\r\nBcc: eve@example.com".into();
        assert!(matches!(
            injected.validate(),
            Err(ValidationError::InvalidChar {
                field: "channels.email.subject",
                ..
            })
        ));
        let mut bodiless = email(&["alice@example.com"]);
        bodiless.text = None;
        assert!(bodiless.validate().is_err());
    }

    #[test]
    fn push_limits() {
        assert_eq!(
            PushMessage::new("Hi", "There").data("k", "v").validate(),
            Ok(())
        );
        assert!(PushMessage::new("", "body").validate().is_err());
        assert!(PushMessage::new("a\nb", "body").validate().is_err());
        assert_eq!(
            PushMessage::new("title", "line 1\nline 2").validate(),
            Ok(())
        );
        assert!(
            PushMessage::new("t", "b")
                .data("aps", "x")
                .validate()
                .is_err()
        );
        assert!(
            PushMessage::new("t", "b")
                .data("google.c", "x")
                .validate()
                .is_err()
        );
        let big = "x".repeat(MAX_PUSH_DATA_BYTES);
        assert!(
            PushMessage::new("t", "b")
                .data("k", big)
                .validate()
                .is_err()
        );
    }
}
