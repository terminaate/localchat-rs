use std::str::FromStr;

use anyhow::Result;
use iroh::{
    Endpoint, EndpointAddr, address_lookup::MemoryLookup, endpoint::presets, protocol::Router,
};
use iroh_gossip::{Event, Gossip, GossipReceiver, GossipSender, GossipTopic, TopicId};
use n0_future::StreamExt;
use tokio::sync::mpsc;

pub(crate) mod ticket;

use crate::{
    event::{AppEvent, PeerEvent},
    peer::ticket::Ticket,
};

pub struct Peer {
    peer_tx: mpsc::Sender<PeerEvent>,
    app_rx: mpsc::Receiver<AppEvent>,
    memory_lookup: MemoryLookup,
    endpoint: Endpoint,
    topic_id: TopicId,
    known_peers: Vec<EndpointAddr>,
    gossip: Gossip,
    sender: GossipSender,
    receiver: GossipReceiver,
    router: Router,
}

impl Peer {
    pub async fn new(
        peer_tx: mpsc::Sender<PeerEvent>,
        app_rx: mpsc::Receiver<AppEvent>,
    ) -> Result<Self> {
        let memory_lookup = MemoryLookup::new();

        let endpoint = Endpoint::builder(presets::N0DisableRelay)
            .address_lookup(memory_lookup.clone())
            .bind()
            .await?;

        let gossip = Gossip::builder().spawn(endpoint.clone());

        let router = Router::builder(endpoint.clone())
            .accept(iroh_gossip::ALPN, gossip.clone())
            .spawn();

        let topic_id = TopicId::from_bytes(rand::random::<[u8; 32]>());
        let (sender, receiver) = gossip.subscribe(topic_id, vec![]).await?.split();

        Ok(Self {
            peer_tx,
            app_rx,
            memory_lookup,
            endpoint,
            topic_id,
            known_peers: Vec::new(),
            gossip,
            sender,
            receiver,
            router,
        })
    }

    pub async fn run(mut self) -> Result<()> {
        self.peer_tx
            .send(PeerEvent::Bound {
                node_id: self.endpoint.id().to_string(),
            })
            .await?;

        loop {
            tokio::select! {
                gossip_event = self.receiver.next() => {
                    match gossip_event {
                        Some(Ok(event)) => self.handle_gossip_event(event).await?,
                        Some(Err(_)) | None => break,
                    }
                }
                app_event = self.app_rx.recv() => {
                    let Some(app_event) = app_event else {
                        break;
                    };
                    self.handle_app_event(app_event).await?;
                }
            }
        }

        self.router.shutdown().await?;
        Ok(())
    }

    async fn handle_gossip_event(&self, event: Event) -> Result<()> {
        if let Event::Received(msg) = event {
            self.peer_tx
                .send(PeerEvent::MessageReceived {
                    from: msg.delivered_from.fmt_short().to_string(),
                    text: String::from_utf8(msg.content.to_vec())?,
                })
                .await?;
        }
        Ok(())
    }

    async fn handle_app_event(&mut self, event: AppEvent) -> Result<()> {
        match event {
            AppEvent::SendMessage { text } => self.send_message(text).await?,
            AppEvent::RequestTicket => self.send_ticket().await?,
            AppEvent::Connect { ticket } => self.connect_ticket(&ticket).await?,
        }
        Ok(())
    }

    async fn send_message(&mut self, text: String) -> Result<()> {
        self.sender
            .broadcast(text.as_bytes().to_vec().into())
            .await?;

        self.peer_tx
            .send(PeerEvent::MessageReceived {
                from: self.endpoint.id().fmt_short().to_string(),
                text,
            })
            .await?;

        Ok(())
    }

    async fn send_ticket(&self) -> Result<()> {
        let peers: Vec<EndpointAddr> = self
            .known_peers
            .iter()
            .cloned()
            .chain([self.endpoint.addr()])
            .collect();
        let ticket = Ticket {
            topic: self.topic_id,
            peers,
        };

        self.peer_tx
            .send(PeerEvent::ReceiveTicket {
                ticket: ticket.to_string(),
            })
            .await?;
        Ok(())
    }

    async fn connect_ticket(&mut self, ticket_str: &str) -> Result<()> {
        let Ticket { topic, peers } = Ticket::from_str(ticket_str)?;
        let peer_ids = peers.iter().map(|p| p.id).collect();

        for peer in &peers {
            self.memory_lookup.add_endpoint_info(peer.clone());
        }

        let (sender, receiver) = self
            .gossip
            .subscribe_and_join(topic, peer_ids)
            .await?
            .split();

        self.topic_id = topic;
        self.known_peers = peers;
        self.sender = sender;
        self.receiver = receiver;

        self.peer_tx
            .send(PeerEvent::MessageReceived {
                from: "system".to_string(),
                text: "Joined".to_string(),
            })
            .await?;

        Ok(())
    }
}
