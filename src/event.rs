#[derive(Debug)]
pub enum AppEvent {
    SendMessage { text: String },
    RequestTicket,
    Connect { ticket: String },
}

#[derive(Debug)]
pub enum PeerEvent {
    Bound { node_id: String },
    MessageReceived { from: String, text: String },
    ReceiveTicket { ticket: String },
}
