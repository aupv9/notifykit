//! The push channel against fake FCM and APNs servers that check what the
//! real ones check: signed tokens (verified independently with aws-lc-rs),
//! HTTP/2 for APNs, request shapes. Keys are generated per run.

#![expect(
    clippy::unwrap_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use aws_lc_rs::{
    encoding::AsDer,
    rand::SystemRandom,
    rsa::{KeyPair as RsaKeyPair, KeySize},
    signature::{
        ECDSA_P256_SHA256_FIXED, ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair,
        RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey, VerificationAlgorithm,
    },
};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path, Request, State},
    http::{HeaderMap, StatusCode, Version},
    response::{IntoResponse, Response},
    routing::post,
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use chrono::Utc;
use notifykit_broker_memory::MemoryBroker;
use notifykit_channel_push::{
    ApnsConfig, CHECK_TOPIC, CheckOutcome, FcmConfig, PushChannel, PushCheck, PushConfig, PushError,
};
use notifykit_core::{
    Channel, DeliveryConfig, DeliveryJob, DeliveryResult, DeliveryState, NotifyKit,
};
use notifykit_storage_memory::MemoryStore;
use notifykit_types::{
    Channels, Cursor, EventType, Notification, NotificationEvent, NotificationId, PushMessage,
    Recipient, Target, TenantId, UserId,
};
use serde_json::{Value, json};

const CLIENT_EMAIL: &str = "notifykit@test-project.iam.gserviceaccount.com";
const PROJECT: &str = "test-project";
const FCM_KEY_ID: &str = "test-key-id";
const TEAM_ID: &str = "TEAM123456";
const APNS_KEY_ID: &str = "KEY1234567";
const TOPIC: &str = "com.example.app";

// ---------------------------------------------------------------- keys

fn pem(label: &str, der: &[u8]) -> String {
    let body = STANDARD.encode(der);
    let lines: Vec<&str> = body
        .as_bytes()
        .chunks(64)
        .map(|line| std::str::from_utf8(line).unwrap())
        .collect();
    format!(
        "-----BEGIN {label}-----\n{}\n-----END {label}-----\n",
        lines.join("\n")
    )
}

/// A service account key (PKCS#8 PEM) and its public key (PKCS#1 DER).
fn rsa_key() -> (String, Vec<u8>) {
    let pair = RsaKeyPair::generate(KeySize::Rsa2048).unwrap();
    let der = AsDer::<aws_lc_rs::encoding::Pkcs8V1Der>::as_der(&pair).unwrap();
    (
        pem("PRIVATE KEY", der.as_ref()),
        pair.public_key().as_ref().to_vec(),
    )
}

/// An APNs `.p8` key and its public point.
fn ec_key() -> (String, Vec<u8>) {
    let document =
        EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &SystemRandom::new())
            .unwrap();
    let pair =
        EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, document.as_ref()).unwrap();
    (
        pem("PRIVATE KEY", document.as_ref()),
        pair.public_key().as_ref().to_vec(),
    )
}

/// Checks a JWT's signature; returns its header and claims.
fn verify_jwt(
    jwt: &str,
    algorithm: &'static dyn VerificationAlgorithm,
    public: &[u8],
) -> Result<(Value, Value), String> {
    let parts: Vec<&str> = jwt.split('.').collect();
    let [header, claims, signature] = parts[..] else {
        return Err("not a JWT".into());
    };
    let signature = URL_SAFE_NO_PAD
        .decode(signature)
        .map_err(|e| e.to_string())?;
    UnparsedPublicKey::new(algorithm, public)
        .verify(format!("{header}.{claims}").as_bytes(), &signature)
        .map_err(|_| "bad signature".to_owned())?;
    let decode = |part: &str| -> Result<Value, String> {
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(part).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())
    };
    Ok((decode(header)?, decode(claims)?))
}

fn bearer(headers: &HeaderMap) -> String {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            v.strip_prefix("bearer ")
                .or_else(|| v.strip_prefix("Bearer "))
        })
        .unwrap_or_default()
        .to_owned()
}

/// Binds first, so the address can go into the server's own state.
async fn bind() -> (tokio::net::TcpListener, String) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    (listener, base)
}

fn spawn(listener: tokio::net::TcpListener, app: Router) {
    tokio::spawn(async move { axum::serve(listener, app).await });
}

/// A scripted answer: status, JSON body, Retry-After.
type Answer = (u16, Value, Option<u64>);

fn answer((status, body, retry_after): Answer) -> Response {
    let mut response = (StatusCode::from_u16(status).unwrap(), Json(body)).into_response();
    if let Some(seconds) = retry_after {
        response
            .headers_mut()
            .insert("retry-after", seconds.to_string().parse().unwrap());
    }
    response
}

// ---------------------------------------------------------------- FCM fake

#[derive(Default)]
struct FcmState {
    public_key: Vec<u8>,
    token_uri: String,
    /// expires_in of issued access tokens.
    ttl: u64,
    token_requests: AtomicUsize,
    issued: Mutex<HashSet<String>>,
    /// Access tokens to answer 401 to, once.
    revoked: Mutex<HashSet<String>>,
    script: Mutex<HashMap<String, VecDeque<Answer>>>,
    sends: Mutex<Vec<(String, Value)>>,
}

async fn fcm_token(State(state): State<Arc<FcmState>>, body: Bytes) -> Response {
    let form: HashMap<String, String> = url::form_urlencoded::parse(&body).into_owned().collect();
    assert_eq!(
        form["grant_type"],
        "urn:ietf:params:oauth:grant-type:jwt-bearer"
    );
    let (header, claims) = match verify_jwt(
        &form["assertion"],
        &RSA_PKCS1_2048_8192_SHA256,
        &state.public_key,
    ) {
        Ok(verified) => verified,
        Err(error) => {
            return answer((
                400,
                json!({ "error": "invalid_grant", "error_description": error }),
                None,
            ));
        }
    };
    assert_eq!(header["alg"], "RS256");
    assert_eq!(header["kid"], FCM_KEY_ID);
    assert_eq!(claims["iss"], CLIENT_EMAIL);
    assert_eq!(
        claims["scope"],
        "https://www.googleapis.com/auth/firebase.messaging"
    );
    assert_eq!(claims["aud"], state.token_uri.as_str());
    let iat = claims["iat"].as_i64().unwrap();
    assert!((Utc::now().timestamp() - iat).abs() < 60);
    assert_eq!(claims["exp"].as_i64().unwrap() - iat, 3600);
    let n = state.token_requests.fetch_add(1, Ordering::SeqCst) + 1;
    // Slow enough that concurrent deliveries pile up behind the refresh.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let token = format!("access-{n}");
    state.issued.lock().unwrap().insert(token.clone());
    answer((
        200,
        json!({ "access_token": token, "expires_in": state.ttl, "token_type": "Bearer" }),
        None,
    ))
}

async fn fcm_send(
    State(state): State<Arc<FcmState>>,
    Path(project): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    assert_eq!(project, PROJECT);
    let token = bearer(&headers);
    let unauthenticated = (
        401,
        json!({ "error": { "code": 401, "status": "UNAUTHENTICATED", "message": "Request had invalid authentication credentials." } }),
        None,
    );
    if !state.issued.lock().unwrap().contains(&token)
        || state.revoked.lock().unwrap().remove(&token)
    {
        return answer(unauthenticated);
    }
    // Scripted by device token, or by `topic:<name>`.
    let device = match (
        body["message"]["token"].as_str(),
        body["message"]["topic"].as_str(),
    ) {
        (Some(device), None) => device.to_owned(),
        (None, Some(topic)) => format!("topic:{topic}"),
        _ => panic!("a message has a token or a topic: {body}"),
    };
    state.sends.lock().unwrap().push((token, body));
    let scripted = state
        .script
        .lock()
        .unwrap()
        .get_mut(&device)
        .and_then(VecDeque::pop_front);
    answer(scripted.unwrap_or((
        200,
        json!({ "name": format!("projects/{PROJECT}/messages/1") }),
        None,
    )))
}

fn fcm_error(status: u16, code: &str, error_code: &str, message: &str) -> Answer {
    (
        status,
        json!({ "error": { "code": status, "status": code, "message": message, "details": [
            { "@type": "type.googleapis.com/google.firebase.fcm.v1.FcmError", "errorCode": error_code }
        ] } }),
        None,
    )
}

struct FakeFcm {
    state: Arc<FcmState>,
    config: FcmConfig,
    private_key: String,
    token_uri: String,
}

/// Issues access tokens valid for `ttl` seconds.
async fn fake_fcm(ttl: u64) -> FakeFcm {
    let (private_key, public_key) = rsa_key();
    let (listener, base) = bind().await;
    let token_uri = format!("{base}/token");
    let state = Arc::new(FcmState {
        public_key,
        token_uri: token_uri.clone(),
        ttl,
        ..FcmState::default()
    });
    let app = Router::new()
        .route("/token", post(fcm_token))
        .route("/v1/projects/{project}/messages:send", post(fcm_send))
        .with_state(Arc::clone(&state));
    spawn(listener, app);
    FakeFcm {
        state,
        config: FcmConfig {
            service_account_json: Some(service_account(&private_key, &token_uri)),
            endpoint: base,
            ..FcmConfig::default()
        },
        private_key,
        token_uri,
    }
}

/// A key file as the Firebase console issues it (the channel ignores the
/// fields it doesn't need).
fn service_account(private_key: &str, token_uri: &str) -> String {
    json!({
        "type": "service_account",
        "project_id": PROJECT,
        "private_key_id": FCM_KEY_ID,
        "private_key": private_key,
        "client_email": CLIENT_EMAIL,
        "client_id": "1234567890",
        "auth_uri": "https://accounts.google.com/o/oauth2/auth",
        "token_uri": token_uri,
    })
    .to_string()
}

// ---------------------------------------------------------------- APNs fake

#[derive(Default)]
struct ApnsState {
    public_key: Vec<u8>,
    script: Mutex<HashMap<String, VecDeque<Answer>>>,
    /// (device, provider token, apns-id, payload)
    sends: Mutex<Vec<(String, String, String, Value)>>,
}

async fn apns_send(
    State(state): State<Arc<ApnsState>>,
    Path(device): Path<String>,
    request: Request,
) -> Response {
    assert_eq!(
        request.version(),
        Version::HTTP_2,
        "APNs only speaks HTTP/2"
    );
    let headers = request.headers().clone();
    let token = bearer(&headers);
    let (header, claims) = match verify_jwt(&token, &ECDSA_P256_SHA256_FIXED, &state.public_key) {
        Ok(verified) => verified,
        Err(_) => return answer((403, json!({ "reason": "InvalidProviderToken" }), None)),
    };
    assert_eq!(header["alg"], "ES256");
    if header["kid"] != APNS_KEY_ID {
        return answer((403, json!({ "reason": "InvalidProviderToken" }), None));
    }
    assert_eq!(claims["iss"], TEAM_ID);
    assert!((Utc::now().timestamp() - claims["iat"].as_i64().unwrap()).abs() < 60);
    assert_eq!(headers["apns-topic"], TOPIC);
    assert_eq!(headers["apns-push-type"], "alert");
    assert_eq!(headers["apns-priority"], "10");
    let id = headers["apns-id"].to_str().unwrap().to_owned();
    let body = axum::body::to_bytes(request.into_body(), 64 * 1024)
        .await
        .unwrap();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert!(
        payload["aps"]["alert"]["title"].is_string() && payload["aps"]["alert"]["body"].is_string()
    );
    state
        .sends
        .lock()
        .unwrap()
        .push((device.clone(), token, id, payload));
    let scripted = state
        .script
        .lock()
        .unwrap()
        .get_mut(&device)
        .and_then(VecDeque::pop_front);
    match scripted {
        Some(scripted) => answer(scripted),
        None => StatusCode::OK.into_response(),
    }
}

struct FakeApns {
    state: Arc<ApnsState>,
    config: ApnsConfig,
}

async fn fake_apns() -> FakeApns {
    let (private_key, public_key) = ec_key();
    let (listener, base) = bind().await;
    let state = Arc::new(ApnsState {
        public_key,
        ..ApnsState::default()
    });
    let app = Router::new()
        .route("/3/device/{device}", post(apns_send))
        .with_state(Arc::clone(&state));
    spawn(listener, app);
    FakeApns {
        state,
        config: ApnsConfig {
            key: Some(private_key),
            key_id: APNS_KEY_ID.into(),
            team_id: TEAM_ID.into(),
            topic: TOPIC.into(),
            endpoint: Some(base),
            ..ApnsConfig::default()
        },
    }
}

// ---------------------------------------------------------------- helpers

fn message() -> PushMessage {
    PushMessage::new("Order completed", "SO123 is on its way").data("order_id", "SO123")
}

fn job(destination: &str) -> DeliveryJob {
    let event = NotificationEvent::new(
        NotificationId::new(),
        TenantId::new("t"),
        Target::user("alice"),
        EventType::new("ORDER_COMPLETED"),
        Utc::now(),
        serde_json::value::to_raw_value(&json!({ "order_id": "SO123" })).unwrap(),
    )
    .with_cursor(Cursor::new(7))
    .with_channels(Some(Arc::new(Channels {
        push: Some(message()),
        email: None,
    })));
    DeliveryJob {
        id: 1,
        channel: "push".into(),
        destination: destination.into(),
        recipient: Some(UserId::new("alice")),
        attempt: 1,
        due_at: Utc::now(),
        event: Arc::new(event),
    }
}

fn channel(fcm: Option<&FakeFcm>, apns: Option<&FakeApns>) -> Arc<PushChannel> {
    Arc::new(
        PushChannel::new(PushConfig {
            fcm: fcm.map(|fake| fake.config.clone()),
            apns: apns.map(|fake| fake.config.clone()),
            timeout: Duration::from_secs(5),
        })
        .unwrap(),
    )
}

// ---------------------------------------------------------------- FCM

#[tokio::test]
async fn fcm_delivers_with_one_shared_access_token() {
    let fcm = fake_fcm(3600).await;
    let push = channel(Some(&fcm), None);
    let deliveries = (0..20).map(|n| {
        let push = Arc::clone(&push);
        tokio::spawn(async move { push.deliver(&job(&format!("fcm:device-{n}"))).await })
    });
    for delivery in deliveries {
        assert_eq!(delivery.await.unwrap(), DeliveryResult::Delivered);
    }
    assert_eq!(
        fcm.state.token_requests.load(Ordering::SeqCst),
        1,
        "one token exchange for 20 concurrent sends"
    );
    let sends = fcm.state.sends.lock().unwrap().clone();
    assert_eq!(sends.len(), 20);
    assert!(sends.iter().all(|(token, _)| token == "access-1"));
    let (_, body) = sends
        .iter()
        .find(|(_, b)| b["message"]["token"] == "device-3")
        .unwrap();
    assert_eq!(
        body,
        &json!({ "message": {
            "token": "device-3",
            "notification": { "title": "Order completed", "body": "SO123 is on its way" },
            "data": { "order_id": "SO123" },
        }})
    );
}

#[tokio::test]
async fn fcm_gets_a_new_access_token_after_a_401_or_near_expiry() {
    // expires_in 301 s: with the 5-minute margin, kept for 1 s.
    let fcm = fake_fcm(301).await;
    let push = channel(Some(&fcm), None);
    assert_eq!(push.deliver(&job("fcm:a")).await, DeliveryResult::Delivered);
    assert_eq!(fcm.state.token_requests.load(Ordering::SeqCst), 1);

    fcm.state.revoked.lock().unwrap().insert("access-1".into());
    assert!(
        matches!(push.deliver(&job("fcm:a")).await, DeliveryResult::Retry { error, .. } if error.contains("401"))
    );
    assert_eq!(push.deliver(&job("fcm:a")).await, DeliveryResult::Delivered);
    assert_eq!(
        fcm.state.token_requests.load(Ordering::SeqCst),
        2,
        "the rejected token was replaced"
    );

    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(push.deliver(&job("fcm:a")).await, DeliveryResult::Delivered);
    assert_eq!(
        fcm.state.token_requests.load(Ordering::SeqCst),
        3,
        "refreshed before it expires"
    );
    let tokens: Vec<String> = fcm
        .state
        .sends
        .lock()
        .unwrap()
        .iter()
        .map(|(t, _)| t.clone())
        .collect();
    assert_eq!(tokens, ["access-1", "access-2", "access-3"]);
}

#[tokio::test]
async fn fcm_answers_map_to_outcomes() {
    let fcm = fake_fcm(3600).await;
    let script = |device: &str, answers: Vec<Answer>| {
        fcm.state
            .script
            .lock()
            .unwrap()
            .insert(device.into(), answers.into());
    };
    script(
        "gone",
        vec![fcm_error(
            404,
            "NOT_FOUND",
            "UNREGISTERED",
            "Requested entity was not found.",
        )],
    );
    script(
        "other-sender",
        vec![fcm_error(
            403,
            "PERMISSION_DENIED",
            "SENDER_ID_MISMATCH",
            "SenderId mismatch",
        )],
    );
    script(
        "malformed",
        vec![fcm_error(
            400,
            "INVALID_ARGUMENT",
            "INVALID_ARGUMENT",
            "The registration token is not a valid FCM registration token",
        )],
    );
    script(
        "busy",
        vec![(
            503,
            json!({ "error": { "code": 503, "status": "UNAVAILABLE", "message": "try later" } }),
            Some(30),
        )],
    );
    script(
        "bad-message",
        vec![fcm_error(
            400,
            "INVALID_ARGUMENT",
            "INVALID_ARGUMENT",
            "Invalid value at 'message.data[0].value'",
        )],
    );
    let push = channel(Some(&fcm), None);

    assert!(
        matches!(push.deliver(&job("fcm:gone")).await, DeliveryResult::Gone { error } if error.contains("UNREGISTERED"))
    );
    assert!(matches!(
        push.deliver(&job("fcm:other-sender")).await,
        DeliveryResult::Gone { .. }
    ));
    assert!(matches!(
        push.deliver(&job("fcm:malformed")).await,
        DeliveryResult::Gone { .. }
    ));
    assert!(matches!(
        push.deliver(&job("fcm:busy")).await,
        DeliveryResult::Retry { after: Some(after), .. } if after == Duration::from_secs(30)
    ));
    assert!(
        matches!(push.deliver(&job("fcm:bad-message")).await, DeliveryResult::Failed { error } if error.contains("message.data"))
    );
    assert!(
        matches!(push.deliver(&job("apns:abc")).await, DeliveryResult::Failed { error } if error == "apns is not configured")
    );
}

#[tokio::test]
async fn fcm_token_failures_are_retried() {
    let fcm = fake_fcm(3600).await;
    // A key the fake doesn't know: the token request is refused.
    let (other_key, _) = rsa_key();
    let push = PushChannel::new(PushConfig {
        fcm: Some(FcmConfig {
            service_account_json: Some(service_account(&other_key, &fcm.token_uri)),
            ..fcm.config.clone()
        }),
        ..PushConfig::default()
    })
    .unwrap();
    assert!(matches!(
        push.deliver(&job("fcm:a")).await,
        DeliveryResult::Retry { error, .. } if error.contains("token request refused") && error.contains("bad signature")
    ));
    assert!(fcm.state.sends.lock().unwrap().is_empty());
}

// ---------------------------------------------------------------- APNs

#[tokio::test]
async fn apns_delivers_over_http2_with_one_provider_token() {
    let apns = fake_apns().await;
    let push = channel(None, Some(&apns));
    let jobs: Vec<DeliveryJob> = (0..10).map(|n| job(&format!("apns:{n:064x}"))).collect();
    let deliveries = jobs.iter().cloned().map(|job| {
        let push = Arc::clone(&push);
        tokio::spawn(async move { push.deliver(&job).await })
    });
    for delivery in deliveries {
        assert_eq!(delivery.await.unwrap(), DeliveryResult::Delivered);
    }
    let sends = apns.state.sends.lock().unwrap().clone();
    assert_eq!(sends.len(), 10);
    let tokens: HashSet<_> = sends.iter().map(|(_, token, _, _)| token.clone()).collect();
    assert_eq!(tokens.len(), 1, "one provider token for every send");
    let (device, _, id, payload) = &sends.iter().find(|s| s.0 == format!("{:064x}", 3)).unwrap();
    assert_eq!(device, &format!("{:064x}", 3));
    assert_eq!(id, &jobs[3].event.id().as_uuid().to_string());
    assert_eq!(
        payload,
        &json!({ "aps": { "alert": { "title": "Order completed", "body": "SO123 is on its way" } }, "order_id": "SO123" })
    );
}

#[tokio::test]
async fn apns_answers_map_to_outcomes() {
    let apns = fake_apns().await;
    let script = |device: &str, answers: Vec<Answer>| {
        apns.state
            .script
            .lock()
            .unwrap()
            .insert(device.into(), answers.into());
    };
    script(
        "unregistered",
        vec![(
            410,
            json!({ "reason": "Unregistered", "timestamp": 1_700_000_000_000_u64 }),
            None,
        )],
    );
    script(
        "bad-token",
        vec![(400, json!({ "reason": "BadDeviceToken" }), None)],
    );
    script(
        "wrong-app",
        vec![(400, json!({ "reason": "DeviceTokenNotForTopic" }), None)],
    );
    script(
        "throttled",
        vec![(429, json!({ "reason": "TooManyRequests" }), Some(12))],
    );
    script(
        "too-big",
        vec![(400, json!({ "reason": "PayloadTooLarge" }), None)],
    );
    script(
        "expired",
        vec![(403, json!({ "reason": "ExpiredProviderToken" }), None)],
    );
    let push = channel(None, Some(&apns));

    assert!(
        matches!(push.deliver(&job("apns:unregistered")).await, DeliveryResult::Gone { error } if error.contains("Unregistered"))
    );
    assert!(matches!(
        push.deliver(&job("apns:bad-token")).await,
        DeliveryResult::Gone { .. }
    ));
    assert!(matches!(
        push.deliver(&job("apns:wrong-app")).await,
        DeliveryResult::Gone { .. }
    ));
    assert!(matches!(
        push.deliver(&job("apns:throttled")).await,
        DeliveryResult::Retry { after: Some(after), .. } if after == Duration::from_secs(12)
    ));
    assert!(
        matches!(push.deliver(&job("apns:too-big")).await, DeliveryResult::Failed { error } if error.contains("PayloadTooLarge"))
    );

    // An expired provider token is replaced before the retry.
    assert!(matches!(
        push.deliver(&job("apns:expired")).await,
        DeliveryResult::Retry { .. }
    ));
    assert_eq!(
        push.deliver(&job("apns:expired")).await,
        DeliveryResult::Delivered
    );
    let sends = apns.state.sends.lock().unwrap().clone();
    let tokens: Vec<_> = sends
        .iter()
        .filter(|s| s.0 == "expired")
        .map(|s| s.1.clone())
        .collect();
    assert_eq!(tokens.len(), 2);
    assert_ne!(
        tokens[0], tokens[1],
        "a new provider token after ExpiredProviderToken"
    );
    assert!(
        matches!(push.deliver(&job("fcm:abc")).await, DeliveryResult::Failed { error } if error == "fcm is not configured")
    );
}

// ---------------------------------------------------------------- config

#[tokio::test]
async fn credentials_are_checked_up_front_and_never_printed() {
    assert!(matches!(
        PushChannel::new(PushConfig::default()),
        Err(PushError::NothingConfigured)
    ));
    let fcm = fake_fcm(3600).await;
    let apns = fake_apns().await;

    // From files, as deployments mount them.
    let dir = std::env::temp_dir().join(format!("notifykit-push-{}", NotificationId::new()));
    std::fs::create_dir_all(&dir).unwrap();
    let account_file = dir.join("service-account.json");
    std::fs::write(
        &account_file,
        service_account(&fcm.private_key, &fcm.token_uri),
    )
    .unwrap();
    let key_file = dir.join("AuthKey.p8");
    std::fs::write(&key_file, apns.config.key.as_deref().unwrap()).unwrap();
    let from_files = PushChannel::new(PushConfig {
        fcm: Some(FcmConfig {
            service_account_json: None,
            service_account_file: Some(account_file.clone()),
            ..fcm.config.clone()
        }),
        apns: Some(ApnsConfig {
            key: None,
            key_file: Some(key_file),
            ..apns.config.clone()
        }),
        ..PushConfig::default()
    })
    .unwrap();
    assert_eq!(
        from_files.deliver(&job("fcm:x")).await,
        DeliveryResult::Delivered
    );
    assert_eq!(
        from_files.deliver(&job("apns:y")).await,
        DeliveryResult::Delivered
    );
    std::fs::remove_dir_all(&dir).unwrap();

    let broken = |fcm_config: Option<FcmConfig>, apns_config: Option<ApnsConfig>| {
        PushChannel::new(PushConfig {
            fcm: fcm_config,
            apns: apns_config,
            ..PushConfig::default()
        })
        .err()
        .map(|err| err.to_string())
        .unwrap_or_default()
    };
    assert!(
        broken(
            Some(FcmConfig {
                service_account_json: Some("{}".into()),
                ..FcmConfig::default()
            }),
            None
        )
        .starts_with("fcm: not a service account key")
    );
    assert!(
        broken(Some(FcmConfig::default()), None)
            .contains("service_account_json or service_account_file")
    );
    let mut no_key =
        serde_json::from_str::<Value>(&service_account(&fcm.private_key, &fcm.token_uri)).unwrap();
    no_key["private_key"] = json!("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n");
    assert!(
        broken(
            Some(FcmConfig {
                service_account_json: Some(no_key.to_string()),
                ..fcm.config.clone()
            }),
            None
        )
        .starts_with("fcm:")
    );
    // An RSA key where APNs needs an EC one.
    assert!(
        broken(
            None,
            Some(ApnsConfig {
                key: Some(fcm.private_key.clone()),
                ..apns.config.clone()
            })
        )
        .starts_with("apns:")
    );
    assert!(
        broken(
            None,
            Some(ApnsConfig {
                topic: String::new(),
                ..apns.config.clone()
            })
        )
        .contains("topic is required")
    );

    let printed = format!(
        "{:?}",
        PushConfig {
            fcm: Some(fcm.config.clone()),
            apns: Some(apns.config.clone()),
            ..PushConfig::default()
        }
    );
    assert!(
        !printed.contains("PRIVATE KEY") && printed.contains("<redacted>"),
        "{printed}"
    );
}

// ---------------------------------------------------------------- engine

#[tokio::test]
async fn the_engine_pushes_to_the_recipients_devices_and_forgets_dead_ones() {
    let fcm = fake_fcm(3600).await;
    let apns = fake_apns().await;
    fcm.state.script.lock().unwrap().insert(
        "alice-old-phone".into(),
        VecDeque::from([fcm_error(
            404,
            "NOT_FOUND",
            "UNREGISTERED",
            "Requested entity was not found.",
        )]),
    );
    let notify = NotifyKit::builder()
        .broker(MemoryBroker::default())
        .storage(MemoryStore::default())
        .channel(
            PushChannel::new(PushConfig {
                fcm: Some(fcm.config.clone()),
                apns: Some(apns.config.clone()),
                ..PushConfig::default()
            })
            .unwrap(),
        )
        .delivery_config(DeliveryConfig {
            poll_interval: Duration::from_millis(20),
            ..DeliveryConfig::default()
        })
        .build()
        .await
        .unwrap();
    let alice = Recipient::new("t", "alice");
    notify
        .register_device(&alice, "fcm", "alice-android")
        .await
        .unwrap();
    notify
        .register_device(&alice, "fcm", "alice-old-phone")
        .await
        .unwrap();
    notify
        .register_device(&alice, "apns", "alice-iphone")
        .await
        .unwrap();
    notify
        .register_device(&Recipient::new("t", "bob"), "fcm", "bob-android")
        .await
        .unwrap();

    let receipt = notify
        .send(
            Notification::builder()
                .tenant("t")
                .target(Target::user("alice"))
                .event_type("ORDER_COMPLETED")
                .durable()
                .channels(Channels {
                    push: Some(message()),
                    email: None,
                })
                .build()
                .unwrap(),
        )
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let report = loop {
        let report = notify
            .delivery_report(&TenantId::new("t"), receipt.id)
            .await
            .unwrap()
            .unwrap();
        if !report.dispatching
            && report.deliveries.len() == 3
            && report
                .deliveries
                .iter()
                .all(|d| d.state != DeliveryState::Pending)
        {
            break report;
        }
        assert!(tokio::time::Instant::now() < deadline, "{report:#?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let failed: Vec<_> = report
        .deliveries
        .iter()
        .filter(|d| d.state == DeliveryState::Failed)
        .collect();
    assert_eq!(failed.len(), 1, "{report:#?}");
    assert!(
        failed[0]
            .last_error
            .as_deref()
            .unwrap()
            .contains("UNREGISTERED")
    );

    let fcm_devices: HashSet<String> = fcm
        .state
        .sends
        .lock()
        .unwrap()
        .iter()
        .map(|(_, body)| body["message"]["token"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        fcm_devices,
        HashSet::from(["alice-android".to_owned(), "alice-old-phone".to_owned()])
    );
    let apns_devices: Vec<String> = apns
        .state
        .sends
        .lock()
        .unwrap()
        .iter()
        .map(|s| s.0.clone())
        .collect();
    assert_eq!(apns_devices, ["alice-iphone"]);

    let mut devices: Vec<String> = notify
        .devices(&alice)
        .await
        .unwrap()
        .into_iter()
        .map(|d| d.token)
        .collect();
    devices.sort();
    assert_eq!(
        devices,
        ["alice-android", "alice-iphone"],
        "the unregistered phone is forgotten"
    );
}

// ---------------------------------------------------------------- check-push

const PLACEHOLDER: &str = "0000000000000000000000000000000000000000000000000000000000000000";

fn outcome<'a>(outcomes: &'a [CheckOutcome], platform: &str) -> &'a CheckOutcome {
    let found = outcomes.iter().find(|o| o.platform == platform);
    found.unwrap_or_else(|| panic!("no {platform} outcome in {outcomes:?}"))
}

#[tokio::test]
async fn check_tries_the_credentials_without_sending_anything() {
    let fcm = fake_fcm(3600).await;
    let apns = fake_apns().await;
    // What APNs answers to a token no device has, once the provider token
    // is accepted.
    apns.state.script.lock().unwrap().insert(
        PLACEHOLDER.into(),
        VecDeque::from([(400, json!({ "reason": "BadDeviceToken" }), None)]),
    );
    let outcomes = channel(Some(&fcm), Some(&apns))
        .check(&PushCheck::default())
        .await;
    assert_eq!(outcomes.len(), 2);

    let fcm_outcome = outcome(&outcomes, "fcm");
    assert!(fcm_outcome.ok, "{fcm_outcome:?}");
    assert!(fcm_outcome.detail.contains("nothing was sent"));
    assert!(fcm_outcome.detail.contains(PROJECT));
    let sends = fcm.state.sends.lock().unwrap().clone();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0].1["validate_only"], true, "FCM only validates it");
    assert_eq!(sends[0].1["message"]["topic"], CHECK_TOPIC);
    assert!(sends[0].1["message"].get("token").is_none());

    let apns_outcome = outcome(&outcomes, "apns");
    assert!(apns_outcome.ok, "{apns_outcome:?}");
    assert!(apns_outcome.detail.contains("accepted the key"));
    assert!(apns_outcome.detail.contains("--apns-token"));
    let sends = apns.state.sends.lock().unwrap().clone();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0].0, PLACEHOLDER);

    // Nothing secret in what's printed.
    let printed = format!("{outcomes:?}");
    for secret in [
        fcm.private_key.as_str(),
        apns.config.key.as_deref().unwrap(),
    ] {
        let body = secret.lines().nth(1).unwrap();
        assert!(!printed.contains(body));
    }
    assert!(!printed.contains("access-"), "no access token: {printed}");
}

#[tokio::test]
async fn check_with_device_tokens_sends_a_test_notification() {
    let fcm = fake_fcm(3600).await;
    let apns = fake_apns().await;
    let push = channel(Some(&fcm), Some(&apns));
    let device = format!("{:064x}", 7);

    let validated = push
        .check(&PushCheck {
            fcm_device: Some("fcm-device".into()),
            ..PushCheck::default()
        })
        .await;
    assert!(outcome(&validated, "fcm").ok);
    assert!(outcome(&validated, "fcm").detail.contains("--send"));

    let sent = push
        .check(&PushCheck {
            fcm_device: Some("fcm-device".into()),
            fcm_send: true,
            apns_device: Some(device.clone()),
        })
        .await;
    assert!(sent.iter().all(|o| o.ok), "{sent:?}");
    assert!(outcome(&sent, "apns").detail.contains("showed up"));
    let fcm_sends = fcm.state.sends.lock().unwrap().clone();
    assert_eq!(fcm_sends.len(), 2);
    assert_eq!(fcm_sends[0].1["validate_only"], true);
    assert_eq!(fcm_sends[1].1["validate_only"], false, "--send delivers it");
    assert_eq!(fcm_sends[1].1["message"]["token"], "fcm-device");
    assert_eq!(
        fcm_sends[1].1["message"]["notification"]["title"],
        "NotifyKit"
    );
    let apns_sends = apns.state.sends.lock().unwrap().clone();
    let devices: Vec<_> = apns_sends.iter().map(|send| send.0.as_str()).collect();
    assert_eq!(
        devices,
        [PLACEHOLDER, device.as_str()],
        "the first check had no APNs token"
    );
    assert_eq!(apns_sends[1].3["aps"]["alert"]["title"], "NotifyKit");
}

#[tokio::test]
async fn check_says_what_the_providers_refused_and_what_to_fix() {
    let fcm = fake_fcm(3600).await;
    let apns = fake_apns().await;

    // A key the token endpoint doesn't know.
    let (other_key, _) = rsa_key();
    let unknown_key = PushChannel::new(PushConfig {
        fcm: Some(FcmConfig {
            service_account_json: Some(service_account(&other_key, &fcm.token_uri)),
            ..fcm.config.clone()
        }),
        ..PushConfig::default()
    })
    .unwrap();
    let refused = unknown_key.check(&PushCheck::default()).await;
    assert!(!outcome(&refused, "fcm").ok);
    assert!(
        outcome(&refused, "fcm")
            .detail
            .contains("Google refused the service account key"),
        "{refused:?}"
    );

    // An account without the FCM role.
    fcm.state.script.lock().unwrap().insert(
        format!("topic:{CHECK_TOPIC}"),
        VecDeque::from([fcm_error(
            403,
            "PERMISSION_DENIED",
            "PERMISSION_DENIED",
            "Permission 'cloudmessaging.messages.create' denied",
        )]),
    );
    let denied = channel(Some(&fcm), None).check(&PushCheck::default()).await;
    assert!(!outcome(&denied, "fcm").ok);
    assert!(
        outcome(&denied, "fcm")
            .detail
            .contains("Firebase Cloud Messaging API Admin"),
        "{denied:?}"
    );

    // The key id of another key.
    let wrong_key_id = PushChannel::new(PushConfig {
        apns: Some(ApnsConfig {
            key_id: "OTHER12345".into(),
            ..apns.config.clone()
        }),
        ..PushConfig::default()
    })
    .unwrap();
    let invalid = wrong_key_id.check(&PushCheck::default()).await;
    assert!(!outcome(&invalid, "apns").ok);
    assert!(
        outcome(&invalid, "apns")
            .detail
            .contains("InvalidProviderToken")
            && outcome(&invalid, "apns")
                .detail
                .contains("Apple refused the key"),
        "{invalid:?}"
    );

    // A real device token APNs doesn't know: likely the wrong environment.
    let device = format!("{:064x}", 9);
    apns.state.script.lock().unwrap().insert(
        device.clone(),
        VecDeque::from([(400, json!({ "reason": "BadDeviceToken" }), None)]),
    );
    let unknown = channel(None, Some(&apns))
        .check(&PushCheck {
            apns_device: Some(device),
            ..PushCheck::default()
        })
        .await;
    assert!(!outcome(&unknown, "apns").ok);
    assert!(outcome(&unknown, "apns").detail.contains("sandbox"));

    // Nobody answering.
    let (listener, unreachable) = bind().await;
    drop(listener);
    let offline = PushChannel::new(PushConfig {
        apns: Some(ApnsConfig {
            endpoint: Some(unreachable),
            ..apns.config.clone()
        }),
        timeout: Duration::from_secs(2),
        ..PushConfig::default()
    })
    .unwrap();
    let offline = offline.check(&PushCheck::default()).await;
    assert!(!outcome(&offline, "apns").ok);
    assert!(outcome(&offline, "apns").detail.contains("could not reach"));

    // A device token for a provider that isn't configured.
    let only_apns = channel(None, Some(&apns))
        .check(&PushCheck {
            fcm_device: Some("fcm-device".into()),
            ..PushCheck::default()
        })
        .await;
    assert_eq!(only_apns.len(), 2);
    assert!(!outcome(&only_apns, "fcm").ok);
}
