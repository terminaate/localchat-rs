use std::sync::Arc;

use iocraft::prelude::*;
use tokio::sync::{Mutex, mpsc};
use tracing::{error, info};

use crate::peer::Peer;

mod app;
mod event;
mod peer;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let (peer_tx, peer_rx) = mpsc::channel::<event::PeerEvent>(128);
    let (app_tx, app_rx) = mpsc::channel::<event::AppEvent>(128);

    let peer_handle = tokio::spawn(async move {
        let peer = Peer::new(peer_tx, app_rx)
            .await
            .expect("Couldn't setup peer");

        peer.run().await.unwrap();
    });

    element! { app::App(app_tx, peer_rx: Arc::new(Mutex::new(peer_rx))) }
        .render_loop()
        .fullscreen()
        .await?;

    peer_handle.abort();
    info!("exiting");
    Ok(())
}
