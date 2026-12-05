use std::{collections::HashMap, sync::Arc};

use anyhow::anyhow;
use iroh::{
    Endpoint, EndpointAddr, EndpointId,
    endpoint::{Connection, RecvStream},
    protocol::ProtocolHandler,
};
use thiserror::Error;
use tokio::sync::Mutex;

pub type OnMessageFunction = fn(msg: String) -> ();

#[derive(Debug, Clone)]
pub struct ChatProtocol {
    pub on_message: Option<OnMessageFunction>,
    pub peers: Arc<Mutex<HashMap<EndpointId, Connection>>>,
}

pub const ALPN: &[u8] = b"iroh/chat_protocol/0";

const MAX_BUFFER_SIZE: usize = 1024 * 1024;

#[derive(Debug, Error)]
pub enum ChatProtocolError {
    #[error("self.connection is requested before its available")]
    ConnectionNotFound,

    #[error("Length in header bigger than MAX_BUFFER_SIZE")]
    LengthOverflow = 5,
}

impl ChatProtocol {
    pub fn new() -> Self {
        Self {
            on_message: None,
            peers: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn connect(
        &mut self,
        endpoint: &Endpoint,
        remote_addr: EndpointAddr,
    ) -> anyhow::Result<()> {
        let conn = endpoint.connect(remote_addr, ALPN).await?;
        let mut lock = self.peers.lock().await;

        lock.insert(conn.remote_id(), conn);

        Ok(())
    }

    pub async fn send_message(&self, peer_id: EndpointId, msg: String) -> anyhow::Result<()> {
        let conn = {
            let guard = self.peers.lock().await;
            guard
                .get(&peer_id)
                .ok_or(ChatProtocolError::ConnectionNotFound)?
                .clone()
        };

        let stream = conn.open_bi().await;
        match stream {
            Ok(_) => {}
            Err(err) => {
                self.peers.lock().await.remove(&peer_id);

                return Err(err.into());
            }
        }

        let (mut send, _) = stream?;

        send.write_all(&u32::try_from(msg.len())?.to_be_bytes())
            .await?;
        send.write_all(msg.as_bytes()).await?;

        send.finish()?;

        Ok(())
    }

    async fn handle_request(
        mut recv: RecvStream,
        on_message: Option<OnMessageFunction>,
    ) -> anyhow::Result<()> {
        let mut len_buf = [0u8; 4];

        match recv.read_exact(&mut len_buf).await {
            Ok(()) => {}
            Err(iroh::endpoint::ReadExactError::FinishedEarly(_)) => return Ok(()),
            Err(err) => return Err(err.into()),
        }

        let len = usize::try_from(u32::from_be_bytes(len_buf))?;
        if len > MAX_BUFFER_SIZE {
            recv.stop((ChatProtocolError::LengthOverflow as u8).into())?;
            return Err(anyhow!(ChatProtocolError::LengthOverflow));
        }

        let mut buf = vec![0u8; len];

        recv.read_exact(&mut buf).await?;

        let received = String::from_utf8(buf)?;

        if let Some(callback) = on_message {
            callback(received);
        } else {
            println!("Received message: {received}");
        }

        Ok(())
    }
}

impl ProtocolHandler for ChatProtocol {
    async fn accept(
        &self,
        connection: iroh::endpoint::Connection,
    ) -> Result<(), iroh::protocol::AcceptError> {
        let remote_id = connection.remote_id();
        println!("Remote connected: {remote_id}");

        {
            let mut lock = self.peers.lock().await;

            lock.insert(remote_id, connection.clone());
        }

        while let Ok((_, recv)) = connection.accept_bi().await {
            tokio::spawn(ChatProtocol::handle_request(recv, self.on_message));
        }

        let mut lock = self.peers.lock().await;
        if let Some(existing) = lock.get(&remote_id) {
            if existing.stable_id() == connection.stable_id() {
                lock.remove(&remote_id);
            }
        }

        Ok(())
    }
}
