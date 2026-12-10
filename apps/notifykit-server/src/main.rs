//! `notifykit-server`: the server with the stores and brokers NotifyKit
//! ships. See the `notifykit_server` library to add others.

#[tokio::main]
async fn main() -> Result<(), notifykit_server::RunError> {
    notifykit_server::run(notifykit_server::Backends::builtin()).await
}
