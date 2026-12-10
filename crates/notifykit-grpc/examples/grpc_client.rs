//! A minimal gRPC client for NotifyKit.
//!
//! ```sh
//! # Dev-mode server: identity from metadata. With JWT, set NOTIFYKIT_TOKEN.
//! cargo run -p notifykit-grpc --example grpc_client -- subscribe http://127.0.0.1:9090 acme alice [after_cursor]
//! cargo run -p notifykit-grpc --example grpc_client -- publish   http://127.0.0.1:9090 acme alice '{"order_id":"SO1"}'
//! ```

use notifykit_grpc::proto::{
    DeliveryMode, PublishRequest, SubscribeRequest, Target,
    notifications_client::NotificationsClient, subscribe_response::Frame, target::Kind,
};
use tonic::Request;

fn with_identity<T>(
    message: T,
    tenant: &str,
    user: &str,
) -> Result<Request<T>, Box<dyn std::error::Error>> {
    let mut request = Request::new(message);
    let metadata = request.metadata_mut();
    match std::env::var("NOTIFYKIT_TOKEN") {
        Ok(token) => {
            metadata.insert("authorization", format!("Bearer {token}").parse()?);
        }
        Err(_) => {
            metadata.insert("x-notifykit-tenant", tenant.parse()?);
            metadata.insert("x-notifykit-user", user.parse()?);
        }
    }
    Ok(request)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [command, url, tenant, user, rest @ ..] = args.as_slice() else {
        return Err(
            "usage: grpc_client subscribe|publish <url> <tenant> <user> [cursor|json]".into(),
        );
    };
    let mut client = NotificationsClient::connect(url.clone()).await?;
    match command.as_str() {
        "subscribe" => {
            let after_cursor = rest.first().map(|c| c.parse()).transpose()?;
            let request = with_identity(SubscribeRequest { after_cursor }, tenant, user)?;
            let mut stream = client.subscribe(request).await?.into_inner();
            loop {
                match stream.message().await {
                    Ok(Some(response)) => match response.frame {
                        Some(Frame::Opened(opened)) => {
                            println!("opened position={}", opened.position)
                        }
                        Some(Frame::Notification(n)) => println!(
                            "notification type={} cursor={:?} payload={}",
                            n.event_type, n.cursor, n.payload_json
                        ),
                        Some(Frame::Reauthenticate(r)) => {
                            println!("reauthenticate reason={}", r.reason)
                        }
                        None => {}
                    },
                    Ok(None) => {
                        println!("ended");
                        return Ok(());
                    }
                    Err(status) => {
                        println!("ended with {:?}: {}", status.code(), status.message());
                        return Ok(());
                    }
                }
            }
        }
        "publish" => {
            let payload_json = rest.first().cloned().unwrap_or_default();
            let request = PublishRequest {
                tenant_id: tenant.clone(),
                target: Some(Target {
                    kind: Some(Kind::User(user.clone())),
                }),
                event_type: "EXAMPLE".into(),
                delivery_mode: DeliveryMode::Durable.into(),
                idempotency_key: None,
                payload_json,
                channels: None,
            };
            let response = client
                .publish(with_identity(request, tenant, user)?)
                .await?
                .into_inner();
            println!(
                "published id={} cursor={:?} duplicate={}",
                response.id, response.cursor, response.duplicate
            );
            Ok(())
        }
        other => Err(format!("unknown command {other}").into()),
    }
}
