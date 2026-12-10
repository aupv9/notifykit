//! Email channel: sends durable notifications that ask for it
//! (`channels.email`) over SMTP, one message per address, through a pool
//! of connections.
//!
//! ```no_run
//! # fn run() -> Result<(), Box<dyn std::error::Error>> {
//! use notifykit_channel_email::{EmailChannel, EmailConfig};
//!
//! let email = EmailChannel::new(EmailConfig {
//!     // lettre's connection URL: smtps:// (TLS), smtp://…?tls=required
//!     // (STARTTLS), smtp:// (plain, for a local relay only).
//!     smtp_url: "smtps://notifications:s3cret@smtp.example.com".into(),
//!     from: "Notifications <noreply@example.com>".into(),
//!     ..EmailConfig::default()
//! })?;
//! // NotifyKit::builder()…channel(email)
//! # Ok(()) }
//! ```
//!
//! Each message has `From` (the configured mailbox), `To` (one address of
//! `channels.email.to`), `Reply-To` when asked, `Subject`, the
//! `X-NotifyKit-Notification-Id` header, and a `text/plain` or `text/html`
//! body, or `multipart/alternative` with both.
//!
//! | SMTP outcome | Delivery |
//! |---|---|
//! | accepted | delivered |
//! | `4xx` (greylisting, mailbox busy, rate limits) | retried |
//! | connection, TLS or protocol failure | retried |
//! | no answer within `timeout` (the whole attempt) | retried |
//! | `530`, `534`, `535`, `538`: our credentials refused | retried: the server's configuration, not this message, is at fault; fix it within the retry window and nothing is lost |
//! | any other `5xx` (unknown mailbox, rejected content) | failed, with the server's code and text |
//! | an address lettre can't send to | failed |
//!
//! TLS uses rustls with Mozilla's root certificates (`webpki-roots`).

use std::{fmt, str::FromStr, time::Duration};

use lettre::{
    Address, AsyncSmtpTransport, AsyncTransport, Message, Tokio1Executor,
    message::{
        Mailbox, MultiPart,
        header::{ContentType, Header, HeaderName, HeaderValue},
    },
    transport::smtp::{self, PoolConfig},
};
use notifykit_core::{Channel, DeliveryJob, DeliveryResult, Destinations, async_trait};
use notifykit_types::{EmailMessage, NotificationEvent};
use serde::{Deserialize, Serialize};
use tracing::debug;

/// The channel's name, stored with each delivery and used to route
/// `channels.email`.
pub const NAME: &str = "email";

/// Replies that mean our credentials were refused.
const CREDENTIALS_REFUSED: &[&str] = &["530", "534", "535", "538"];

#[derive(Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EmailConfig {
    /// lettre's connection URL, `scheme://user:pass@host:port?tls=…`:
    /// `smtps://` (TLS from the start, port 465), `smtp://…?tls=required`
    /// (STARTTLS, port 587), `smtp://` (unencrypted: a local relay only).
    /// Percent-encode reserved characters in the user and password.
    pub smtp_url: String,
    /// The `From` mailbox: `noreply@example.com` or
    /// `Notifications <noreply@example.com>`.
    pub from: String,
    /// One attempt: connecting, the SMTP conversation and the upload
    /// together. (lettre's own timeout only covers connecting.)
    #[serde(rename = "timeout_ms", with = "millis")]
    pub timeout: Duration,
    /// Connections kept open to the server.
    pub pool_size: u32,
}

impl Default for EmailConfig {
    fn default() -> Self {
        Self {
            smtp_url: String::new(),
            from: String::new(),
            timeout: Duration::from_secs(10),
            pool_size: 10,
        }
    }
}

impl fmt::Debug for EmailConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EmailConfig")
            .field("smtp_url", &redact(&self.smtp_url))
            .field("from", &self.from)
            .field("timeout", &self.timeout)
            .field("pool_size", &self.pool_size)
            .finish()
    }
}

/// The URL with its password replaced, for logs.
fn redact(url: &str) -> String {
    match url::Url::parse(url) {
        Ok(mut parsed) if parsed.password().is_some() => {
            let _ = parsed.set_password(Some("***"));
            parsed.to_string()
        }
        Ok(_) => url.to_owned(),
        // Unparseable: it may still contain a password somewhere.
        Err(_) => "<unparseable>".to_owned(),
    }
}

mod millis {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(value: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(u64::try_from(value.as_millis()).unwrap_or(u64::MAX))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
        u64::deserialize(deserializer).map(Duration::from_millis)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum EmailError {
    #[error("email.from {0:?} is not a mailbox like `Notifications <noreply@example.com>`")]
    InvalidFrom(String),
    /// The message never includes the URL: it may hold a password.
    #[error("email.smtp_url is not a usable SMTP URL: {0}")]
    InvalidUrl(String),
    /// The connection pool runs on Tokio: build the channel inside a runtime.
    #[error("EmailChannel::new must be called inside a Tokio runtime")]
    NoRuntime,
}

/// The email [`Channel`].
pub struct EmailChannel {
    /// `Some` until dropped.
    transport: Option<AsyncSmtpTransport<Tokio1Executor>>,
    from: Mailbox,
    timeout: Duration,
    /// Where the pool's tasks run.
    runtime: tokio::runtime::Handle,
}

/// lettre's pool spawns a cleanup task when dropped, which panics outside
/// a runtime; give it the runtime the channel was built in, wherever the
/// last reference goes away.
impl Drop for EmailChannel {
    fn drop(&mut self) {
        let _entered = self.runtime.enter();
        drop(self.transport.take());
    }
}

impl fmt::Debug for EmailChannel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EmailChannel")
            .field("from", &self.from)
            .finish_non_exhaustive()
    }
}

impl EmailChannel {
    /// Checks the configuration; connects lazily, on the first message.
    /// Call it inside a Tokio runtime, which runs the connection pool.
    pub fn new(config: EmailConfig) -> Result<Self, EmailError> {
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| EmailError::NoRuntime)?;
        let from = Mailbox::from_str(&config.from)
            .map_err(|_| EmailError::InvalidFrom(config.from.clone()))?;
        if config.smtp_url.trim().is_empty() {
            return Err(EmailError::InvalidUrl("it is empty".into()));
        }
        let transport = AsyncSmtpTransport::<Tokio1Executor>::from_url(&config.smtp_url)
            .map_err(|err| EmailError::InvalidUrl(err.to_string()))?
            .timeout(Some(config.timeout))
            .pool_config(PoolConfig::new().max_size(config.pool_size.max(1)))
            .build();
        Ok(Self {
            transport: Some(transport),
            from,
            timeout: config.timeout,
            runtime,
        })
    }

    /// The message for one address.
    fn message(&self, job: &DeliveryJob) -> Result<Message, String> {
        let email = content(&job.event).ok_or("the notification has no email content")?;
        let to = Address::from_str(&job.destination)
            .map_err(|err| format!("{:?} is not an address: {err}", job.destination))?;
        let mut builder = Message::builder()
            .from(self.from.clone())
            .to(Mailbox::new(None, to))
            .subject(email.subject.clone())
            // Generated from the hostname; spam filters penalise mail without one.
            .message_id(None)
            .header(NotificationIdHeader(job.event.id().to_string()));
        if let Some(reply_to) = &email.reply_to {
            let reply_to = Mailbox::from_str(reply_to)
                .map_err(|err| format!("reply_to {reply_to:?} is not an address: {err}"))?;
            builder = builder.reply_to(reply_to);
        }
        let message = match (&email.text, &email.html) {
            (Some(text), Some(html)) => builder.multipart(MultiPart::alternative_plain_html(
                text.clone(),
                html.clone(),
            )),
            (Some(text), None) => builder.header(ContentType::TEXT_PLAIN).body(text.clone()),
            (None, Some(html)) => builder.header(ContentType::TEXT_HTML).body(html.clone()),
            (None, None) => return Err("the email has neither a text nor an html body".into()),
        };
        message.map_err(|err| format!("could not build the message: {err}"))
    }
}

fn content(event: &NotificationEvent) -> Option<&EmailMessage> {
    event
        .channels()
        .and_then(|channels| channels.email.as_ref())
}

/// `X-NotifyKit-Notification-Id`: lets support trace a message back.
#[derive(Clone)]
struct NotificationIdHeader(String);

impl Header for NotificationIdHeader {
    fn name() -> HeaderName {
        HeaderName::new_from_ascii_str("X-NotifyKit-Notification-Id")
    }

    fn parse(s: &str) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Self(s.to_owned()))
    }

    fn display(&self) -> HeaderValue {
        HeaderValue::new(Self::name(), self.0.clone())
    }
}

/// What an SMTP failure means for the delivery.
fn outcome(err: &smtp::Error) -> DeliveryResult {
    let error = describe(err);
    match err.status() {
        Some(code)
            if err.is_permanent() && !CREDENTIALS_REFUSED.contains(&code.to_string().as_str()) =>
        {
            DeliveryResult::Failed { error }
        }
        _ if err.is_timeout() => DeliveryResult::Retry {
            error: format!("timed out: {error}"),
            after: None,
        },
        _ => DeliveryResult::Retry { error, after: None },
    }
}

/// The error and its causes, on one line.
fn describe(err: &(dyn std::error::Error + 'static)) -> String {
    let mut text = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        // lettre's Display already ends with its source.
        if !text.ends_with(&cause_text) {
            text.push_str(": ");
            text.push_str(&cause_text);
        }
        source = cause.source();
    }
    text.replace(['\r', '\n'], " ")
}

#[async_trait]
impl Channel for EmailChannel {
    fn name(&self) -> &str {
        NAME
    }

    fn accepts(&self, event: &NotificationEvent) -> bool {
        content(event).is_some()
    }

    async fn destinations(
        &self,
        event: &NotificationEvent,
    ) -> Result<Destinations, notifykit_core::BoxError> {
        Ok(match content(event) {
            Some(email) => Destinations::Fixed(email.to.clone()),
            None => Destinations::None,
        })
    }

    async fn deliver(&self, job: &DeliveryJob) -> DeliveryResult {
        let message = match self.message(job) {
            Ok(message) => message,
            Err(error) => return DeliveryResult::Failed { error },
        };
        // Taken only by Drop, which cannot run while `&self` is borrowed.
        let Some(transport) = self.transport.as_ref() else {
            return DeliveryResult::Retry {
                error: "email channel is shutting down".to_owned(),
                after: None,
            };
        };
        match tokio::time::timeout(self.timeout, transport.send(message)).await {
            // The server may have taken it after all: at least once.
            Err(_) => DeliveryResult::Retry {
                error: format!("no answer within {} ms", self.timeout.as_millis()),
                after: None,
            },
            Ok(Ok(_)) => DeliveryResult::Delivered,
            Ok(Err(err)) => {
                let result = outcome(&err);
                debug!(%err, ?result, "email not accepted");
                result
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use notifykit_types::{Channels, Cursor, EventType, NotificationId, Target, TenantId};

    use super::*;

    fn config() -> EmailConfig {
        EmailConfig {
            smtp_url: "smtp://user:p%40ss@127.0.0.1:2525".into(),
            from: "Notifications <noreply@example.com>".into(),
            ..EmailConfig::default()
        }
    }

    fn job(email: EmailMessage, destination: &str) -> DeliveryJob {
        let event = NotificationEvent::new(
            NotificationId::new(),
            TenantId::new("t"),
            Target::user("alice"),
            EventType::new("ORDER_COMPLETED"),
            chrono::Utc::now(),
            serde_json::value::RawValue::NULL.to_owned(),
        )
        .with_cursor(Cursor::new(1))
        .with_channels(Some(Arc::new(Channels {
            email: Some(email),
            push: None,
        })));
        DeliveryJob {
            id: 1,
            channel: NAME.into(),
            destination: destination.into(),
            recipient: None,
            attempt: 1,
            due_at: chrono::Utc::now(),
            event: Arc::new(event),
        }
    }

    fn email(text: Option<&str>, html: Option<&str>) -> EmailMessage {
        EmailMessage {
            to: vec!["alice@example.com".into()],
            subject: "Đơn hàng SO123 đã hoàn tất".into(),
            text: text.map(str::to_owned),
            html: html.map(str::to_owned),
            reply_to: Some("support@example.com".into()),
        }
    }

    /// The message as it goes over the wire.
    fn formatted(channel: &EmailChannel, job: &DeliveryJob) -> String {
        let message = channel.message(job).unwrap();
        String::from_utf8(message.formatted()).unwrap()
    }

    #[tokio::test]
    async fn config_reads_milliseconds_and_never_prints_the_password() {
        let parsed: EmailConfig = serde_json::from_value(serde_json::json!({
            "smtp_url": "smtps://mailer:hunter2@smtp.example.com",
            "from": "noreply@example.com",
            "timeout_ms": 2500
        }))
        .unwrap();
        assert_eq!(parsed.timeout, Duration::from_millis(2500));
        assert_eq!(parsed.pool_size, 10);
        let printed = format!("{parsed:?}");
        assert!(!printed.contains("hunter2"), "{printed}");
        assert!(
            printed.contains("smtps://mailer:***@smtp.example.com"),
            "{printed}"
        );
        assert!(serde_json::from_value::<EmailConfig>(serde_json::json!({ "smtp": "x" })).is_err());

        let channel = EmailChannel::new(parsed).unwrap();
        assert!(!format!("{channel:?}").contains("hunter2"));
    }

    #[tokio::test]
    async fn configuration_is_checked_up_front() {
        assert!(EmailChannel::new(config()).is_ok());
        let with = |change: fn(&mut EmailConfig)| {
            let mut config = config();
            change(&mut config);
            EmailChannel::new(config)
        };
        assert!(matches!(
            with(|c| c.from = "not a mailbox".into()),
            Err(EmailError::InvalidFrom(_))
        ));
        assert!(matches!(
            with(|c| c.from = String::new()),
            Err(EmailError::InvalidFrom(_))
        ));
        assert!(matches!(
            with(|c| c.smtp_url = String::new()),
            Err(EmailError::InvalidUrl(_))
        ));
        assert!(matches!(
            with(|c| c.smtp_url = "https://smtp.example.com".into()),
            Err(EmailError::InvalidUrl(_))
        ));
        let refused =
            with(|c| c.smtp_url = "ftp://user:hunter2@smtp.example.com".into()).unwrap_err();
        assert!(!refused.to_string().contains("hunter2"), "{refused}");
    }

    #[tokio::test]
    async fn messages_carry_the_headers_and_one_or_both_bodies() {
        let channel = EmailChannel::new(config()).unwrap();
        let both = job(
            email(
                Some("It's on its way."),
                Some("<p>It's on <b>its way</b>.</p>"),
            ),
            "alice@example.com",
        );
        let text = formatted(&channel, &both);
        assert!(
            text.contains("From: Notifications <noreply@example.com>\r\n"),
            "{text}"
        );
        assert!(text.contains("To: alice@example.com\r\n"), "{text}");
        assert!(text.contains("Reply-To: support@example.com\r\n"), "{text}");
        assert!(
            text.contains(&format!(
                "X-NotifyKit-Notification-Id: {}\r\n",
                both.event.id()
            )),
            "{text}"
        );
        assert!(
            text.contains("Subject: =?utf-8?"),
            "non-ASCII subjects are encoded: {text}"
        );
        assert!(
            text.contains("Message-ID: <") && text.contains("Date: "),
            "{text}"
        );
        assert!(
            text.contains("Content-Type: multipart/alternative;"),
            "{text}"
        );
        assert!(
            text.contains("Content-Type: text/plain; charset=utf-8"),
            "{text}"
        );
        assert!(
            text.contains("Content-Type: text/html; charset=utf-8"),
            "{text}"
        );
        assert!(text.contains("<b>its way</b>"), "{text}");

        let plain = formatted(
            &channel,
            &job(email(Some("Plain only"), None), "alice@example.com"),
        );
        assert!(
            plain.contains("Content-Type: text/plain; charset=utf-8")
                && !plain.contains("multipart"),
            "{plain}"
        );
        let html = formatted(
            &channel,
            &job(email(None, Some("<p>HTML only</p>")), "alice@example.com"),
        );
        assert!(
            html.contains("Content-Type: text/html; charset=utf-8") && !html.contains("multipart"),
            "{html}"
        );
    }

    #[tokio::test]
    async fn nothing_smuggles_extra_headers_or_recipients() {
        let channel = EmailChannel::new(config()).unwrap();
        // Validation refuses these before they are stored; the channel must
        // still not turn them into headers if one gets through.
        let mut sneaky = email(Some("body"), None);
        sneaky.reply_to = Some("a@example.com\r\nBcc: eve@example.com".into());
        assert!(channel.message(&job(sneaky, "alice@example.com")).is_err());

        let error = channel
            .message(&job(
                email(Some("body"), None),
                "alice@example.com\r\nBcc: eve@example.com",
            ))
            .unwrap_err();
        assert!(error.contains("is not an address"), "{error}");
        let error = channel
            .message(&job(
                email(Some("body"), None),
                "alice@example.com, eve@example.com",
            ))
            .unwrap_err();
        assert!(error.contains("is not an address"), "{error}");

        let mut subject = email(Some("body"), None);
        subject.subject = "Hi\r\nBcc: eve@example.com".into();
        let text = formatted(&channel, &job(subject, "alice@example.com"));
        assert!(!text.contains("\r\nBcc:"), "{text}");

        let from_injection = EmailChannel::new(EmailConfig {
            from: "Evil\r\nBcc: eve@example.com <noreply@example.com>".into(),
            ..config()
        });
        if let Ok(channel) = from_injection {
            let text = formatted(
                &channel,
                &job(email(Some("body"), None), "alice@example.com"),
            );
            assert!(!text.contains("\r\nBcc:"), "{text}");
        }
    }

    #[test]
    fn needs_a_runtime_to_build_but_not_to_drop() {
        assert!(matches!(
            EmailChannel::new(config()),
            Err(EmailError::NoRuntime)
        ));
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let channel = runtime.block_on(async { EmailChannel::new(config()).unwrap() });
        drop(runtime);
        drop(channel); // after the runtime is gone: no panic
    }

    #[tokio::test]
    async fn routing_follows_the_request() {
        let channel = EmailChannel::new(config()).unwrap();
        let mut message = email(Some("body"), None);
        message.to = vec!["a@example.com".into(), "b@example.com".into()];
        let asked = job(message, "a@example.com");
        assert!(channel.accepts(&asked.event));
        assert_eq!(
            channel.destinations(&asked.event).await.unwrap(),
            Destinations::Fixed(vec!["a@example.com".into(), "b@example.com".into()])
        );
        let unasked = NotificationEvent::new(
            NotificationId::new(),
            TenantId::new("t"),
            Target::user("alice"),
            EventType::new("X"),
            chrono::Utc::now(),
            serde_json::value::RawValue::NULL.to_owned(),
        )
        .with_channels(Some(Arc::new(Channels::default())));
        assert!(!channel.accepts(&unasked));
        assert_eq!(
            channel.destinations(&unasked).await.unwrap(),
            Destinations::None
        );
    }
}
