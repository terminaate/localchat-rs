mod chat_protocol;
use std::{collections::HashMap, sync::Arc};

use clap::Parser;
use inquire::{Select, Text};
use iroh::{
    Endpoint, EndpointAddr, EndpointId, endpoint::presets, endpoint_info::EndpointInfo,
    protocol::Router,
};
use iroh_mdns_address_lookup::{DiscoveryEvent, MdnsAddressLookup};
use n0_future::StreamExt;
use tokio::sync::RwLock;

use crate::chat_protocol::ChatProtocol;

#[derive(Parser, Debug, Clone)]
struct Args {
    #[arg(short, long)]
    client: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let endpoint = Endpoint::builder(presets::N0DisableRelay).bind().await?;

    let mdns = MdnsAddressLookup::builder().build(endpoint.id())?;
    endpoint.address_lookup().unwrap().add(mdns.clone());

    let mut chat = ChatProtocol::new();
    chat.on_message = Some(|msg| println!("[peer]: {msg}"));

    let router = Router::builder(endpoint.clone())
        .accept(chat_protocol::ALPN, chat.clone())
        .spawn();

    let mut selected_peer: Option<EndpointId> = None;

    let remotes: Arc<RwLock<HashMap<EndpointId, EndpointInfo>>> =
        Arc::new(RwLock::new(HashMap::new()));
    let mut events = mdns.clone().subscribe().await;

    let remotes_task = Arc::clone(&remotes);
    tokio::spawn(async move {
        while let Some(event) = events.next().await {
            match event {
                DiscoveryEvent::Discovered { endpoint_info, .. } => {
                    remotes_task
                        .write()
                        .await
                        .insert(endpoint_info.endpoint_id, endpoint_info);
                }
                DiscoveryEvent::Expired { endpoint_id } => {
                    remotes_task.write().await.remove(&endpoint_id);
                }
                _ => {}
            }
        }
    });

    loop {
        let input = match Text::new("Input: ").prompt() {
            Ok(val) => val,
            Err(_) => break,
        };

        if input == "/pair" {
            loop {
                let mut options: Vec<String> = {
                    let guard = remotes.read().await;
                    guard
                        .keys()
                        .map(|key| format!("{key}"))
                        .filter(|key| key != &format!("{}", endpoint.id()))
                        .collect()
                };

                options.push("refresh".to_string());
                options.push("quit".to_string());

                let result = match Select::new("Select peer", options).prompt() {
                    Ok(val) => val,
                    Err(_) => break,
                };

                if result == "refresh" {
                    continue;
                }

                if result == "quit" {
                    break;
                }

                let endpoint_id: EndpointId = match result.parse() {
                    Ok(id) => id,
                    Err(err) => {
                        eprintln!("Invalid peer ID: {err}");
                        continue;
                    }
                };

                match chat
                    .connect(&endpoint, EndpointAddr::new(endpoint_id))
                    .await
                {
                    Ok(_) => println!("Successfully connected to {result}"),
                    Err(err) => {
                        println!("Failed to connect to peer {err}");
                        break;
                    }
                };

                selected_peer = Some(endpoint_id);

                break;
            }
            continue;
        }

        if let Some(s) = selected_peer {
            if let Err(err) = chat.send_message(s, input).await {
                eprintln!("Send error: {err}");
            }
        }
    }

    // let (endpoint, router, mut chat, mdns) = setup_peer(|msg| {
    //     println!("[peer]: {msg}");
    // })
    // .await?;

    //     if args.client {
    //         println!("Running in --client mode: discovering peers via mDNS...");
    //

    //
    //         chat.connect(&endpoint, remote_info.to_endpoint_addr())
    //             .await?;
    //         // chat.send_message("Hello from --client!".to_string())
    //         //     .await?;
    //
    //         loop {
    //             let message = Text::new("Input:").prompt()?;
    //
    //             chat.send_message(message).await?;
    //         }
    //     } else {
    //         println!("Created chat room. Peer ID: {}", endpoint.id());
    //         println!("Waiting for peers via mDNS / incoming connections (Ctrl+C to exit)...");
    //
    //         let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    //
    //         std::thread::spawn(move || {
    //             loop {
    //                 match Text::new("Input:").prompt() {
    //                     std::result::Result::Ok(message) => {
    //                         if tx.send(message).is_err() {
    //                             break;
    //                         }
    //                     }
    //                     Err(_) => break, // e.g., Ctrl+C / EOF in inquire
    //                 }
    //             }
    //         });
    //
    //         // In your async task:
    //         while let Some(message) = rx.recv().await {
    //             if let Err(err) = chat.send_message(message).await {
    //                 eprintln!("Send error: {err}");
    //             }
    //         }
    //     }

    tokio::signal::ctrl_c().await?;

    router.shutdown().await?;
    endpoint.close().await;

    Ok(())
}
