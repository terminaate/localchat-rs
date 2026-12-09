use std::sync::Arc;

use iocraft::prelude::*;
use tokio::sync::{Mutex, mpsc};

use crate::event::{AppEvent, PeerEvent};

#[derive(Props)]
pub struct AppProps {
    #[iocraft(required)]
    pub app_tx: mpsc::Sender<AppEvent>,
    #[iocraft(required)]
    pub peer_rx: Arc<Mutex<mpsc::Receiver<PeerEvent>>>,
}

#[derive(Props, Default)]
pub struct MessageInputProps {
    pub on_submit: HandlerMut<'static, State<String>>,
}

#[component]
pub fn MessageInput(
    props: &mut MessageInputProps,
    mut hooks: Hooks,
) -> impl Into<AnyElement<'static>> {
    let mut input = hooks.use_state(|| "".to_string());

    hooks.use_terminal_events({
        let input = input.clone();
        let mut on_submit = props.on_submit.take();
        move |event| match event {
            TerminalEvent::Key(KeyEvent { code, kind, .. }) if kind != KeyEventKind::Release => {
                match code {
                    KeyCode::Enter => on_submit(input.clone()),
                    _ => {}
                }
            }
            _ => {}
        }
    });

    element! {
        TextInput(
            has_focus: true,
            value: input.to_string(),
            on_change: move |new_value| input.set(new_value)
        )
    }
}

#[component]
pub fn App(props: &AppProps, mut hooks: Hooks) -> impl Into<AnyElement<'static>> {
    let mut system = hooks.use_context_mut::<SystemContext>();
    let mut mouse_captured = hooks.use_state(|| false);
    let mut should_exit = hooks.use_state(|| false);
    let (width, height) = hooks.use_terminal_size();

    let mut messages = hooks.use_state(|| Vec::new() as Vec<String>);

    let peer_rx = props.peer_rx.clone();

    hooks.use_future(async move {
        let mut rx = { peer_rx.lock().await };

        while let Some(message) = rx.recv().await {
            match message {
                PeerEvent::Bound { node_id } => {
                    messages
                        .write()
                        .push(format!("ENDPOINT BOUNDED TO {node_id}"));
                }
                PeerEvent::MessageReceived { from, text } => {
                    messages.write().push(format!("[{from}]: {text}"));
                }
                PeerEvent::ReceiveTicket { ticket } => {
                    messages
                        .write()
                        .push(format!("Ticket for connection: {ticket}"));

                    match cli_clipboard::set_contents(ticket) {
                        Ok(()) => {
                            messages
                                .write()
                                .push("Ticket copied to clipboard.".to_string());
                        }
                        Err(err) => {
                            messages
                                .write()
                                .push(format!("Failed to copy ticket to clipboard: {err}"));
                        }
                    }
                }
            }
        }
    });

    system.set_mouse_capture(mouse_captured.get());

    if should_exit.get() {
        system.exit();
    }

    let app_tx = props.app_tx.clone();
    let on_submit = move |mut input: State<String>| {
        let text = input.to_string();

        if let Some(rest) = text.strip_prefix("/connect") {
            let ticket = rest
                .strip_prefix(char::is_whitespace)
                .map(str::trim)
                .filter(|s| !s.is_empty());

            match ticket {
                Some(ticket) => {
                    let ticket = ticket.to_string();
                    let app_tx = app_tx.clone();
                    tokio::spawn(async move {
                        if let Err(err) = app_tx.send(AppEvent::Connect { ticket }).await {
                            messages
                                .write()
                                .push(format!("Failed to connect to ticket: {err}"));
                        }
                    });
                }
                None => {
                    messages
                        .write()
                        .push("Ticket is required argument".to_string());
                }
            }

            input.set(String::new());
            return;
        }

        match text.as_str() {
            "/q" => should_exit.set(true),
            "/m" => mouse_captured.set(!mouse_captured.get()),
            "/ticket" => {
                let app_tx = app_tx.clone();
                tokio::spawn(async move {
                    if let Err(err) = app_tx.send(AppEvent::RequestTicket).await {
                        messages
                            .write()
                            .push(format!("Failed to request ticket: {err}"));
                    }
                });
            }
            val => {
                if val.is_empty() {
                    return;
                }

                let app_tx = app_tx.clone();
                tokio::spawn(async move {
                    if let Err(err) = app_tx.send(AppEvent::SendMessage { text }).await {
                        messages
                            .write()
                            .push(format!("Failed to send message: {err}"));
                    }
                });
            }
        }

        input.set(String::new());
    };

    element! {
        View(
            flex_direction: FlexDirection::Column,
            align_items: AlignItems::Center,
            width,
            height
        ) {
            View(
                border_style: BorderStyle::DoubleLeftRight,
                border_color: Color::Green,
                margin_top: 1,
                width,
                height: Percent(80.0),
            ) {
                ScrollView {
                    Text(content: messages.read().join("\n"))
                }
            }

            View(width, height: Percent(20.0)) {
                Text(content: ">")
                MessageInput(on_submit)
            }
        }
    }
}
