//! A minimal WebSocket client for `GET /v1/ws`: prints every frame.
//!
//! ```sh
//! # Dev-mode server (identity in the query):
//! cargo run -p notifykit-axum --features websocket --example ws_client -- \
//!     'ws://127.0.0.1:8080/v1/ws?tenant=acme&user=alice'
//! ```

use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::args().nth(1).ok_or("usage: ws_client <ws-url>")?;
    let (mut socket, _) = connect_async(url).await?;
    socket
        .send(Message::Text(r#"{"op":"ping"}"#.into()))
        .await?;
    while let Some(message) = socket.next().await {
        match message? {
            Message::Text(text) => println!("{text}"),
            Message::Close(frame) => {
                match frame {
                    Some(frame) => println!(
                        "closed code={} reason={}",
                        u16::from(frame.code),
                        frame.reason
                    ),
                    None => println!("closed"),
                }
                break;
            }
            _ => {}
        }
    }
    Ok(())
}
