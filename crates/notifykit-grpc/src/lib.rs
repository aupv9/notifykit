//! gRPC API for NotifyKit, on Tonic: `Publish` for backend services and
//! `Subscribe` for a user's live stream, with the same semantics as the
//! REST and SSE endpoints. The contract is `proto/notifykit/v1/notifykit.proto`
//! in this crate.
//!
//! ```ignore
//! let grpc = notifykit_grpc::service(notify.clone(), users, publishers);
//! tonic::transport::Server::builder()
//!     .add_service(grpc)
//!     .serve("0.0.0.0:9090".parse()?)
//!     .await?;
//! ```
//!
//! Authentication reuses the HTTP [`Authenticator`] and
//! [`PublishAuthorizer`]: request metadata is presented to them as headers,
//! so `authorization: Bearer <jwt>` works as it does over HTTP.

use std::{pin::Pin, sync::Arc};

use chrono::{DateTime, Utc};
use futures_util::{Stream, StreamExt, stream};
use notifykit_axum::{AuthError, Authenticator, PublishAuthorizer};
use notifykit_core::{ConnectError, Connection, NotifyKit, SendError};
use notifykit_types::{
    Channels, Cursor, DeliveryMode, EmailMessage, EventType, Notification, NotificationEvent,
    PushMessage, Target, TenantId,
};
use serde_json::value::RawValue;
use tonic::{Request, Response, Status, codegen::http};
use tracing::{error, warn};

/// The Tonic version this crate is built with, for serving the service.
pub use tonic;

/// Generated from `proto/notifykit/v1/notifykit.proto`.
#[allow(
    clippy::all,
    clippy::pedantic,
    missing_docs,
    unreachable_pub,
    reason = "tonic-generated code: it is not written to this crate's lints"
)]
pub mod proto {
    tonic::include_proto!("notifykit.v1");
}

use proto::{
    PublishRequest, PublishResponse, SubscribeRequest, SubscribeResponse,
    notifications_server::{Notifications, NotificationsServer},
    subscribe_response::Frame,
    target::Kind,
};

#[derive(Clone, Debug)]
pub struct GrpcConfig {
    /// End a subscription when its credentials expire, after a
    /// `Reauthenticate` frame (see `StreamConfig::close_on_token_expiry`).
    pub close_on_token_expiry: bool,
    /// Serve `Publish` (an API node); `UNIMPLEMENTED` otherwise.
    pub publish: bool,
    /// Serve `Subscribe` (a gateway); `UNIMPLEMENTED` otherwise.
    pub subscribe: bool,
}

impl Default for GrpcConfig {
    fn default() -> Self {
        Self {
            close_on_token_expiry: true,
            publish: true,
            subscribe: true,
        }
    }
}

/// The `notifykit.v1.Notifications` service, ready for a Tonic server.
pub fn service(
    notify: NotifyKit,
    users: impl Authenticator,
    publishers: impl PublishAuthorizer,
) -> NotificationsServer<Service> {
    service_with_config(notify, users, publishers, GrpcConfig::default())
}

pub fn service_with_config(
    notify: NotifyKit,
    users: impl Authenticator,
    publishers: impl PublishAuthorizer,
    config: GrpcConfig,
) -> NotificationsServer<Service> {
    NotificationsServer::new(Service {
        notify,
        users: Arc::new(users),
        publishers: Arc::new(publishers),
        config,
    })
}

#[derive(Clone)]
pub struct Service {
    notify: NotifyKit,
    users: Arc<dyn Authenticator>,
    publishers: Arc<dyn PublishAuthorizer>,
    config: GrpcConfig,
}

type Frames = Pin<Box<dyn Stream<Item = Result<SubscribeResponse, Status>> + Send + 'static>>;

#[tonic::async_trait]
impl Notifications for Service {
    async fn publish(
        &self,
        request: Request<PublishRequest>,
    ) -> Result<Response<PublishResponse>, Status> {
        if !self.config.publish {
            return Err(Status::unimplemented(
                "this node doesn't accept notifications",
            ));
        }
        let parts = http_parts(&request, "/notifykit.v1.Notifications/Publish");
        let scope = self
            .publishers
            .authorize(&parts)
            .await
            .map_err(auth_status)?;
        let notification = notification(request.into_inner())?;
        if !scope.allows(&notification.tenant) {
            return Err(Status::permission_denied(format!(
                "not allowed to publish to tenant {}",
                notification.tenant
            )));
        }
        let receipt = self.notify.send(notification).await.map_err(send_status)?;
        Ok(Response::new(PublishResponse {
            id: receipt.id.to_string(),
            cursor: receipt.cursor.map(Cursor::get),
            duplicate: receipt.duplicate,
        }))
    }

    type SubscribeStream = Frames;

    async fn subscribe(
        &self,
        request: Request<SubscribeRequest>,
    ) -> Result<Response<Frames>, Status> {
        if !self.config.subscribe {
            return Err(Status::unimplemented(
                "this node doesn't hold subscriptions",
            ));
        }
        let parts = http_parts(&request, "/notifykit.v1.Notifications/Subscribe");
        let identity = self.users.authenticate(&parts).await.map_err(auth_status)?;
        let after = request.get_ref().after_cursor.map(Cursor::new);
        let connection = self
            .notify
            .connect(identity.recipient, after)
            .await
            .map_err(connect_status)?;

        let expiry = identity
            .expires_at
            .filter(|_| self.config.close_on_token_expiry)
            .map(|at| {
                Box::pin(tokio::time::sleep(
                    (at - Utc::now()).to_std().unwrap_or_default(),
                ))
            });
        let opened = frame(Frame::Opened(proto::Opened {
            position: connection.position().get(),
        }));
        let rest = stream::unfold(Some((connection, expiry)), next_frame);
        Ok(Response::new(Box::pin(
            stream::once(async move { Ok(opened) }).chain(rest),
        )))
    }
}

type FrameState = Option<(Connection, Option<Pin<Box<tokio::time::Sleep>>>)>;

async fn next_frame(state: FrameState) -> Option<(Result<SubscribeResponse, Status>, FrameState)> {
    let (mut connection, mut expiry) = state?;
    let next = match expiry.as_mut() {
        // `Connection::next` is cancel-safe, so racing it loses nothing.
        Some(expiry) => tokio::select! {
            biased;
            () = expiry.as_mut() => {
                let reauthenticate = frame(Frame::Reauthenticate(proto::Reauthenticate {
                    reason: "token_expired".into(),
                }));
                return Some((Ok(reauthenticate), None));
            }
            next = connection.next() => next,
        },
        None => connection.next().await,
    };
    match next {
        Ok(Some(event)) => Some((Ok(notification_frame(&event)), Some((connection, expiry)))),
        // Evicted as a slow consumer, or the server is shutting down.
        Ok(None) => Some((
            Err(Status::unavailable(format!(
                "stream closed by the server; resubscribe with after_cursor = {}",
                connection.position()
            ))),
            None,
        )),
        Err(err) => {
            warn!(%err, connection = connection.id().get(), "replay failed; closing stream");
            Some((
                Err(Status::unavailable(
                    "replay temporarily unavailable; resubscribe",
                )),
                None,
            ))
        }
    }
}

fn frame(frame: Frame) -> SubscribeResponse {
    SubscribeResponse { frame: Some(frame) }
}

fn notification_frame(event: &NotificationEvent) -> SubscribeResponse {
    frame(Frame::Notification(proto::Notification {
        id: event.id().to_string(),
        cursor: event.cursor().map(Cursor::get),
        event_type: event.event_type().as_str().to_owned(),
        created_at: Some(timestamp(event.created_at())),
        payload_json: event.payload().get().to_owned(),
    }))
}

fn timestamp(at: DateTime<Utc>) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: at.timestamp(),
        // Below 2e9 by construction.
        nanos: i32::try_from(at.timestamp_subsec_nanos()).unwrap_or(0),
    }
}

/// The request's metadata as HTTP headers, for the HTTP authenticators.
fn http_parts<T>(request: &Request<T>, path: &'static str) -> http::request::Parts {
    let (mut parts, ()) = http::Request::new(()).into_parts();
    parts.method = http::Method::POST;
    parts.uri = http::Uri::from_static(path);
    parts.headers = request.metadata().clone().into_headers();
    parts
}

fn notification(request: PublishRequest) -> Result<Notification, Status> {
    let target = match request.target.and_then(|target| target.kind) {
        Some(Kind::User(id)) => Target::user(id),
        Some(Kind::Users(list)) => Target::users(list.ids),
        Some(Kind::Broadcast(_)) => Target::broadcast(),
        None => return Err(Status::invalid_argument("target is required")),
    };
    let delivery_mode = match proto::DeliveryMode::try_from(request.delivery_mode) {
        Ok(proto::DeliveryMode::Durable) => DeliveryMode::Durable,
        Ok(proto::DeliveryMode::Ephemeral | proto::DeliveryMode::Unspecified) => {
            DeliveryMode::Ephemeral
        }
        Err(_) => return Err(Status::invalid_argument("unknown delivery_mode")),
    };
    let payload = if request.payload_json.is_empty() {
        RawValue::NULL.to_owned()
    } else {
        RawValue::from_string(request.payload_json).map_err(|err| {
            Status::invalid_argument(format!("payload_json is not valid JSON: {err}"))
        })?
    };
    Ok(Notification {
        tenant: TenantId::new(request.tenant_id),
        target,
        event_type: EventType::new(request.event_type),
        delivery_mode,
        idempotency_key: request.idempotency_key,
        payload,
        channels: request.channels.map(channels),
    })
}

fn channels(channels: proto::Channels) -> Channels {
    Channels {
        push: channels.push.map(|push| PushMessage {
            title: push.title,
            body: push.body,
            data: push.data.into_iter().collect(),
        }),
        email: channels.email.map(|email| EmailMessage {
            to: email.to,
            subject: email.subject,
            text: email.text,
            html: email.html,
            reply_to: email.reply_to,
        }),
    }
}

fn auth_status(err: AuthError) -> Status {
    match err {
        AuthError::Missing | AuthError::Invalid(_) => Status::unauthenticated(err.to_string()),
        AuthError::Forbidden(_) => Status::permission_denied(err.to_string()),
        AuthError::Unavailable => Status::unavailable(err.to_string()),
    }
}

fn send_status(err: SendError) -> Status {
    match err {
        SendError::RateLimited { retry_after } => {
            let mut status = Status::resource_exhausted(err.to_string());
            // Whole seconds, rounded up, as HTTP's Retry-After.
            let seconds = retry_after.as_secs() + u64::from(retry_after.subsec_nanos() > 0);
            status
                .metadata_mut()
                .insert("retry-after", seconds.max(1).into());
            status
        }
        SendError::Invalid(_)
        | SendError::NotDurable
        | SendError::PayloadTooLarge { .. }
        | SendError::ChannelUnavailable(_) => Status::invalid_argument(err.to_string()),
        SendError::ShutDown => Status::unavailable(err.to_string()),
        SendError::Storage(_) | SendError::Broker(_) => {
            error!(%err, "failed to accept notification");
            Status::unavailable("temporarily unable to accept notifications")
        }
    }
}

fn connect_status(err: ConnectError) -> Status {
    match err {
        ConnectError::Invalid(_) => Status::invalid_argument(err.to_string()),
        ConnectError::UnknownCursor { .. } => Status::invalid_argument(format!(
            "after_cursor: {err}; subscribe without it and reload the inbox"
        )),
        ConnectError::ShutDown | ConnectError::NotGateway => Status::unavailable(err.to_string()),
        ConnectError::TooManyConnections { .. } => Status::resource_exhausted(err.to_string()),
        ConnectError::Broker(_) | ConnectError::Storage(_) => {
            warn!(%err, "could not open a subscription");
            Status::unavailable("live delivery temporarily unavailable")
        }
    }
}
