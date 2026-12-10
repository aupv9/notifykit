//! The email channel against SMTP servers: a scripted one for every kind of
//! answer, and Mailpit (Testcontainers; needs Docker) through the engine.

#![expect(
    clippy::unwrap_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use chrono::Utc;
use notifykit_broker_memory::MemoryBroker;
use notifykit_channel_email::{EmailChannel, EmailConfig};
use notifykit_core::{
    Channel, DeliveryConfig, DeliveryJob, DeliveryResult, DeliveryState, NotifyKit,
};
use notifykit_storage_memory::MemoryStore;
use notifykit_types::{
    Channels, Cursor, EmailMessage, EventType, Notification, NotificationEvent, NotificationId,
    Target, TenantId,
};
use serde_json::{Value, json, value::RawValue};
use testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

/// How the scripted server answers.
#[derive(Clone, Copy, Default)]
struct Script {
    auth: Option<&'static str>,
    rcpt: Option<&'static str>,
    data: Option<&'static str>,
    /// Accept connections, never say a word.
    silent: bool,
}

/// A minimal SMTP server; returns its port and the lines it received.
async fn scripted(script: Script) -> (u16, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let lines = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&lines);
    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            let seen = Arc::clone(&seen);
            tokio::spawn(async move {
                if script.silent {
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    return;
                }
                let (read, mut write) = socket.into_split();
                let mut read = BufReader::new(read);
                let _ = write.write_all(b"220 scripted ESMTP\r\n").await;
                let mut line = String::new();
                let mut in_data = false;
                loop {
                    line.clear();
                    if read.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let command = line.trim_end().to_owned();
                    seen.lock().unwrap().push(command.clone());
                    let answer = if in_data {
                        if command != "." {
                            continue;
                        }
                        in_data = false;
                        script.data.unwrap_or("250 2.0.0 queued")
                    } else {
                        let verb = command.split(' ').next().unwrap_or("").to_ascii_uppercase();
                        match verb.as_str() {
                            "EHLO" | "HELO" => {
                                "250-scripted\r\n250-AUTH PLAIN LOGIN\r\n250 8BITMIME"
                            }
                            "AUTH" => script.auth.unwrap_or("235 2.7.0 authenticated"),
                            "RCPT" => script.rcpt.unwrap_or("250 2.1.5 ok"),
                            "DATA" => {
                                in_data = true;
                                "354 go ahead"
                            }
                            "QUIT" => {
                                let _ = write.write_all(b"221 bye\r\n").await;
                                return;
                            }
                            _ => "250 ok",
                        }
                    };
                    if write
                        .write_all(format!("{answer}\r\n").as_bytes())
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    (port, lines)
}

fn channel(url: String, timeout: Duration) -> EmailChannel {
    EmailChannel::new(EmailConfig {
        smtp_url: url,
        from: "NotifyKit <noreply@notifykit.test>".into(),
        timeout,
        ..EmailConfig::default()
    })
    .unwrap()
}

fn job(to: &str) -> DeliveryJob {
    let event = NotificationEvent::new(
        NotificationId::new(),
        TenantId::new("t"),
        Target::user("alice"),
        EventType::new("ORDER_COMPLETED"),
        Utc::now(),
        RawValue::NULL.to_owned(),
    )
    .with_cursor(Cursor::new(1))
    .with_channels(Some(Arc::new(Channels {
        email: Some(EmailMessage {
            to: vec![to.into()],
            subject: "Order SO123 completed".into(),
            text: Some("It's on its way.".into()),
            html: None,
            reply_to: None,
        }),
        push: None,
    })));
    DeliveryJob {
        id: 1,
        channel: "email".into(),
        destination: to.into(),
        recipient: None,
        attempt: 1,
        due_at: Utc::now(),
        event: Arc::new(event),
    }
}

async fn deliver(script: Script, credentials: bool) -> (DeliveryResult, Vec<String>) {
    let (port, lines) = scripted(script).await;
    let auth = if credentials { "mailer:s3cret@" } else { "" };
    let email = channel(
        format!("smtp://{auth}127.0.0.1:{port}"),
        Duration::from_secs(5),
    );
    let result = email.deliver(&job("alice@example.com")).await;
    let lines = lines.lock().unwrap().clone();
    (result, lines)
}

#[tokio::test]
async fn accepted_messages_are_delivered_with_their_headers() {
    let (result, lines) = deliver(Script::default(), false).await;
    assert_eq!(result, DeliveryResult::Delivered);
    assert!(
        lines
            .iter()
            .any(|l| l == "MAIL FROM:<noreply@notifykit.test>"),
        "{lines:?}"
    );
    assert!(
        lines.iter().any(|l| l == "RCPT TO:<alice@example.com>"),
        "{lines:?}"
    );
    assert!(
        lines.iter().any(|l| l == "To: alice@example.com"),
        "{lines:?}"
    );
    assert!(
        lines
            .iter()
            .any(|l| l.starts_with("X-NotifyKit-Notification-Id: ")),
        "{lines:?}"
    );
}

#[tokio::test]
async fn transient_replies_are_retried() {
    let (result, _) = deliver(
        Script {
            rcpt: Some("451 4.7.1 Greylisted, try again later"),
            ..Script::default()
        },
        false,
    )
    .await;
    assert!(
        matches!(&result, DeliveryResult::Retry { error, after: None } if error.contains("451") && error.contains("Greylisted")),
        "{result:?}"
    );
}

#[tokio::test]
async fn permanent_replies_fail_with_the_servers_words() {
    let (result, _) = deliver(
        Script {
            rcpt: Some("550 5.1.1 <alice@example.com>: Recipient address rejected: User unknown"),
            ..Script::default()
        },
        false,
    )
    .await;
    assert!(
        matches!(&result, DeliveryResult::Failed { error } if error.contains("550") && error.contains("User unknown")),
        "{result:?}"
    );
    let (result, _) = deliver(
        Script {
            data: Some("554 5.7.1 Message rejected as spam"),
            ..Script::default()
        },
        false,
    )
    .await;
    assert!(
        matches!(&result, DeliveryResult::Failed { error } if error.contains("554") && error.contains("spam")),
        "{result:?}"
    );
}

#[tokio::test]
async fn refused_credentials_are_retried_not_failed() {
    let (result, lines) = deliver(
        Script {
            auth: Some("535 5.7.8 Authentication credentials invalid"),
            ..Script::default()
        },
        true,
    )
    .await;
    assert!(lines.iter().any(|l| l.starts_with("AUTH ")), "{lines:?}");
    assert!(
        matches!(&result, DeliveryResult::Retry { error, .. } if error.contains("535")),
        "the server's configuration is at fault, not the message: {result:?}"
    );
}

#[tokio::test]
async fn unreachable_or_silent_servers_are_retried() {
    let refused = channel("smtp://127.0.0.1:1".into(), Duration::from_secs(2));
    let result = refused.deliver(&job("alice@example.com")).await;
    assert!(matches!(result, DeliveryResult::Retry { .. }), "{result:?}");

    let (port, _) = scripted(Script {
        silent: true,
        ..Script::default()
    })
    .await;
    let silent = channel(
        format!("smtp://127.0.0.1:{port}"),
        Duration::from_millis(300),
    );
    let started = Instant::now();
    let result = silent.deliver(&job("alice@example.com")).await;
    assert!(
        matches!(&result, DeliveryResult::Retry { error, .. } if error == "no answer within 300 ms"),
        "{result:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
}

/// Mailpit's HTTP API.
async fn api(base: &str, path: &str) -> Value {
    reqwest::get(format!("{base}{path}"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

#[tokio::test]
async fn the_engine_emails_each_address_through_mailpit() {
    let container = GenericImage::new("axllent/mailpit", "v1.34.1")
        .with_exposed_port(1025.tcp())
        .with_exposed_port(8025.tcp())
        .with_wait_for(
            // Read through the Docker API, its log reaches stdout, not stderr.
            WaitFor::message_on_either_std("[http] accessible via"),
        )
        .with_container_name(format!("nk-mailpit-{}", std::process::id()))
        .start()
        .await
        .expect("failed to start Mailpit (is Docker running?)");
    let host = container.get_host().await.unwrap();
    let smtp = container.get_host_port_ipv4(1025).await.unwrap();
    let http = container.get_host_port_ipv4(8025).await.unwrap();
    let base = format!("http://{host}:{http}");
    // The port forward can lag behind the log line.
    let deadline = Instant::now() + Duration::from_secs(20);
    while reqwest::get(format!("{base}/api/v1/messages"))
        .await
        .is_err()
    {
        assert!(Instant::now() < deadline, "Mailpit's API never answered");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let email = EmailChannel::new(EmailConfig {
        smtp_url: format!("smtp://{host}:{smtp}"),
        from: "NotifyKit <noreply@notifykit.test>".into(),
        ..EmailConfig::default()
    })
    .unwrap();
    let notify = NotifyKit::builder()
        .broker(MemoryBroker::default())
        .storage(MemoryStore::default())
        .channel(email)
        .delivery_config(DeliveryConfig {
            poll_interval: Duration::from_millis(20),
            ..DeliveryConfig::default()
        })
        .build()
        .await
        .unwrap();
    let receipt = notify
        .send(
            Notification::builder()
                .tenant("t")
                .target(Target::users(["alice", "bob"]))
                .event_type("ORDER_COMPLETED")
                .durable()
                .payload(json!({ "order_id": "SO123" }))
                .channels(Channels {
                    email: Some(EmailMessage {
                        to: vec!["alice@example.com".into(), "bob@example.com".into()],
                        subject: "Đơn hàng SO123 đã hoàn tất".into(),
                        text: Some("It's on its way.".into()),
                        html: Some("<p>It's on <b>its way</b>.</p>".into()),
                        reply_to: Some("support@notifykit.test".into()),
                    }),
                    push: None,
                })
                .build()
                .unwrap(),
        )
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let report = notify
            .delivery_report(&TenantId::new("t"), receipt.id)
            .await
            .unwrap()
            .unwrap();
        let delivered = report.deliveries.len() == 2
            && report
                .deliveries
                .iter()
                .all(|d| d.state == DeliveryState::Delivered);
        if delivered {
            break;
        }
        assert!(Instant::now() < deadline, "not delivered: {report:#?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let list = api(&base, "/api/v1/messages").await;
    assert_eq!(list["total"], 2, "{list}");
    let mut recipients = Vec::new();
    for summary in list["messages"].as_array().unwrap() {
        let id = summary["ID"].as_str().unwrap();
        let message = api(&base, &format!("/api/v1/message/{id}")).await;
        assert_eq!(
            message["From"]["Address"], "noreply@notifykit.test",
            "{message}"
        );
        assert_eq!(message["From"]["Name"], "NotifyKit");
        assert_eq!(message["Subject"], "Đơn hàng SO123 đã hoàn tất");
        assert_eq!(message["ReplyTo"][0]["Address"], "support@notifykit.test");
        assert_eq!(message["Text"].as_str().unwrap().trim(), "It's on its way.");
        assert!(
            message["HTML"].as_str().unwrap().contains("<b>its way</b>"),
            "{message}"
        );
        let to = message["To"].as_array().unwrap();
        assert_eq!(to.len(), 1, "one message per address: {message}");
        recipients.push(to[0]["Address"].as_str().unwrap().to_owned());

        let headers = api(&base, &format!("/api/v1/message/{id}/headers")).await;
        assert_eq!(
            headers["X-Notifykit-Notification-Id"][0],
            receipt.id.to_string(),
            "{headers}"
        );
        assert!(
            headers["Message-Id"][0]
                .as_str()
                .is_some_and(|v| !v.is_empty()),
            "{headers}"
        );
    }
    recipients.sort();
    assert_eq!(recipients, ["alice@example.com", "bob@example.com"]);
    notify.shutdown().await;
}
