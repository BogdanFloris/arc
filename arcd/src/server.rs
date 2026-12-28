use std::future::Future;
use std::net::SocketAddr;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Duration;

use arc_core::projection::{Reader, SessionSummary};
use arc_core::provider::role_label;
use arc_core::session::{Engine, EngineEvent, Error as SessionError, Reply};
use arc_proto::v1::{
    ClientFrame, CreateSession, Delta, Error as WireError, MessageAccepted, Notification,
    ReasoningDelta, SendMessage, ServerFrame, SessionHistory, SessionInfo, SessionList,
    SessionRole, StreamEnd, ToolCallEnded, ToolCallStarted, client_frame, server_frame,
};
use futures::{SinkExt as _, StreamExt as _};
use prost::Message as _;
use prost_types::Timestamp;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::{
    Message as WsMessage,
    handshake::server::{Request, Response},
};
use tracing::{info, warn};

use crate::turns::{SendOutcome, Supervisor, TurnEvent};

type Socket = WebSocketStream<TcpStream>;

const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);
// Bound writes to peers that stop reading.
const WIRE_WRITE_DEADLINE: Duration = Duration::from_secs(30);

pub async fn serve(
    listener: TcpListener,
    engine: Arc<Engine>,
    reads: Arc<Reader>,
    supervisor: Arc<Supervisor>,
    notifier: broadcast::Sender<Notification>,
    shutdown: impl Future<Output = ()> + Send,
) {
    let (closing, closing_rx) = watch::channel(false);
    let mut connections = JoinSet::new();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            () = &mut shutdown => break,
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => {
                    while connections.try_join_next().is_some() {}
                    connections.spawn(connection(
                        stream,
                        peer,
                        Arc::clone(&engine),
                        Arc::clone(&reads),
                        Arc::clone(&supervisor),
                        notifier.clone(),
                        closing_rx.clone(),
                    ));
                }
                Err(error) => warn!(%error, "accepting a connection failed"),
            },
        }
    }

    info!(connections = connections.len(), "no longer accepting");
    let _ = closing.send(true);
    drain(&mut connections).await;
}

async fn drain(connections: &mut JoinSet<()>) {
    let expired = tokio::time::timeout(SHUTDOWN_GRACE, async {
        while connections.join_next().await.is_some() {}
    })
    .await
    .is_err();

    if expired {
        warn!(
            remaining = connections.len(),
            "shutdown grace expired; abandoning connections"
        );
    }
}

struct Subscription {
    request_id: u64,
    rx: broadcast::Receiver<Notification>,
}

#[tracing::instrument(name = "server.connection", skip_all, fields(peer = %peer))]
#[allow(clippy::result_large_err)]
async fn connection(
    stream: TcpStream,
    peer: SocketAddr,
    engine: Arc<Engine>,
    reads: Arc<Reader>,
    supervisor: Arc<Supervisor>,
    notifier: broadcast::Sender<Notification>,
    mut closing: watch::Receiver<bool>,
) {
    let mut ws = match tokio_tungstenite::accept_hdr_async(
        stream,
        move |request: &Request, response: Response| {
            if origin_allowed(request) {
                Ok(response)
            } else {
                Err(tokio_tungstenite::tungstenite::http::Response::builder()
                    .status(403)
                    .body(Some("origin denied".to_owned()))
                    .expect("valid response"))
            }
        },
    )
    .await
    {
        Ok(ws) => ws,
        Err(error) => {
            warn!(%error, "websocket handshake failed");
            return;
        }
    };
    info!("client connected");

    let mut subscription: Option<Subscription> = None;

    loop {
        tokio::select! {
            () = told_to_close(&mut closing) => {
                info!("closing an idle connection");
                let _ = ws.close(None).await;
                break;
            }
            message = ws.next() => {
                match message {
                    Some(Ok(WsMessage::Binary(bytes))) => match ClientFrame::decode(bytes) {
                        Ok(frame) => {
                            if request(
                                &mut ws,
                                &engine,
                                &reads,
                                &supervisor,
                                &notifier,
                                &mut subscription,
                                frame,
                            )
                            .await
                            .is_break()
                            {
                                break;
                            }
                        }
                        Err(error) => {
                            warn!(%error, "undecodable client frame");
                            refuse(&mut ws, 0).await;
                            break;
                        }
                    },
                    Some(Ok(WsMessage::Text(_))) => {
                        warn!("text message on a binary protocol");
                        refuse(&mut ws, 0).await;
                        break;
                    }
                    Some(Ok(WsMessage::Ping(_) | WsMessage::Pong(_) | WsMessage::Frame(_))) => {}
                    Some(Ok(WsMessage::Close(_))) | None => break,
                    Some(Err(error)) => {
                        warn!(%error, "websocket read failed");
                        break;
                    }
                }
            }
            received = next_notification(&mut subscription) => {
                let sub = subscription.as_ref().expect("resolves only once subscribed");
                if !push_notification(&mut ws, sub.request_id, received).await {
                    break;
                }
            }
        }
    }

    info!("client disconnected");
}

fn origin_allowed(request: &Request) -> bool {
    !request.headers().contains_key("origin")
}

async fn told_to_close(closing: &mut watch::Receiver<bool>) {
    let _ = closing.wait_for(|closing| *closing).await;
}

async fn next_notification(
    subscription: &mut Option<Subscription>,
) -> Result<Notification, broadcast::error::RecvError> {
    match subscription {
        Some(sub) => sub.rx.recv().await,
        None => std::future::pending().await,
    }
}

async fn push_notification(
    ws: &mut Socket,
    request_id: u64,
    received: Result<Notification, broadcast::error::RecvError>,
) -> bool {
    match received {
        Ok(notification) => {
            send_frame(
                ws,
                request_id,
                server_frame::Msg::Notification(notification),
            )
            .await
        }
        Err(broadcast::error::RecvError::Lagged(skipped)) => {
            warn!(
                skipped,
                "a subscriber lagged behind the notification broadcast; closing its connection so recovery is a reconnect"
            );
            false
        }
        Err(broadcast::error::RecvError::Closed) => true,
    }
}

#[tracing::instrument(
    name = "server.request",
    skip_all,
    fields(request_id = frame.request_id, kind = kind(&frame)),
)]
async fn request(
    ws: &mut Socket,
    engine: &Engine,
    reads: &Reader,
    supervisor: &Supervisor,
    notifier: &broadcast::Sender<Notification>,
    subscription: &mut Option<Subscription>,
    frame: ClientFrame,
) -> ControlFlow<()> {
    let reply = match frame.msg {
        Some(client_frame::Msg::SendMessage(send)) => {
            return send_message(ws, supervisor, frame.request_id, send).await;
        }
        Some(client_frame::Msg::ListSessions(_)) => reads
            .sessions()
            .map(|sessions| {
                server_frame::Msg::SessionList(SessionList {
                    sessions: sessions.iter().map(session_info).collect(),
                })
            })
            .map_err(SessionError::from),
        Some(client_frame::Msg::FetchHistory(fetch)) => session_history(reads, &fetch.session_id)
            .map(server_frame::Msg::SessionHistory)
            .map_err(SessionError::from),
        Some(client_frame::Msg::FetchStatus(fetch)) => Ok(
            match session_status(reads, supervisor, engine, &fetch.session_id).await {
                Ok(status) => server_frame::Msg::SessionStatus(status),
                Err(error) => error_frame("status_unavailable", &error),
            },
        ),
        Some(client_frame::Msg::SetSessionModel(set)) => {
            if supervisor.turn_running(&set.session_id) {
                Ok(error_frame(
                    "turn_running",
                    "Wait for the current turn to finish",
                ))
            } else {
                match engine.set_session_model(&set.session_id, &set.choice, &set.thinking) {
                    Ok(()) => Ok(
                        match session_status(reads, supervisor, engine, &set.session_id).await {
                            Ok(status) => server_frame::Msg::SessionStatus(status),
                            Err(error) => error_frame("status_unavailable", error),
                        },
                    ),
                    Err(error) => Err(error),
                }
            }
        }
        Some(client_frame::Msg::SetSessionThinking(set)) => {
            match engine.set_session_thinking(&set.session_id, &set.thinking) {
                Ok(()) => match session_status(reads, supervisor, engine, &set.session_id).await {
                    Ok(status) => Ok(server_frame::Msg::SessionStatus(status)),
                    Err(error) => Ok(error_frame("status_unavailable", &error)),
                },
                Err(error) => Err(error),
            }
        }
        Some(client_frame::Msg::ListModels(_)) => {
            engine.model_list().map(server_frame::Msg::ModelList)
        }
        Some(client_frame::Msg::SelectModel(select)) => {
            let role = SessionRole::try_from(select.role).unwrap_or_default();
            engine
                .select_model(role, &select.choice)
                .and_then(|()| engine.model_list())
                .map(server_frame::Msg::ModelList)
        }
        Some(client_frame::Msg::CreateSession(create)) => Ok(create_session(engine, &create)),
        Some(client_frame::Msg::RewindSession(request)) => {
            if supervisor.turn_running(&request.session_id) {
                Ok(error_frame(
                    "turn_running",
                    "Wait for the current turn to finish",
                ))
            } else {
                engine
                    .rewind_session(&request.session_id, request.message_seq)
                    .map(server_frame::Msg::SessionRewound)
            }
        }
        Some(client_frame::Msg::CancelTurn(cancel)) => {
            Ok(if supervisor.cancel(&cancel.session_id) {
                accepted(cancel.session_id)
            } else {
                error_frame(
                    "no_turn",
                    format!("no turn is running on session {}", cancel.session_id),
                )
            })
        }
        Some(client_frame::Msg::Subscribe(_)) => {
            *subscription = Some(Subscription {
                request_id: frame.request_id,
                rx: notifier.subscribe(),
            });
            return ControlFlow::Continue(());
        }
        Some(client_frame::Msg::CompactSession(compact)) => Ok(compact_session(
            engine,
            supervisor,
            &compact.session_id,
            &compact.instructions,
        )
        .await),
        Some(client_frame::Msg::ListJobs(_) | client_frame::Msg::CancelJob(_)) => Ok(error_frame(
            "unsupported",
            "background jobs are no longer supported",
        )),
        Some(client_frame::Msg::DropSteers(_)) => Ok(error_frame(
            "unsupported",
            "job steering controls are no longer supported",
        )),
        Some(client_frame::Msg::ListProjects(_)) => Ok(error_frame(
            "unsupported",
            "the project registry is retired; pass the working directory",
        )),
        Some(client_frame::Msg::ForkSession(_)) => Ok(error_frame(
            "unsupported",
            "forking a conversation is no longer supported",
        )),
        Some(client_frame::Msg::MarkBranch(_)) => Ok(error_frame(
            "unsupported",
            "branch marking is no longer supported",
        )),
        Some(
            client_frame::Msg::MemoryReviewList(_)
            | client_frame::Msg::ListMemoryRecords(_)
            | client_frame::Msg::MemoryReviewAccept(_)
            | client_frame::Msg::MemoryReviewDelete(_)
            | client_frame::Msg::MemoryReviewRestore(_)
            | client_frame::Msg::ListMemoryChanges(_),
        ) => Ok(error_frame(
            "unsupported",
            "memory curation is no longer supported",
        )),
        None => {
            warn!("client frame with no request");
            refuse(ws, frame.request_id).await;
            return ControlFlow::Break(());
        }
    };
    flow(send_frame(ws, frame.request_id, reply.unwrap_or_else(session_error)).await)
}

async fn send_message(
    ws: &mut Socket,
    supervisor: &Supervisor,
    request_id: u64,
    send: SendMessage,
) -> ControlFlow<()> {
    let session_id = (!send.session_id.is_empty()).then_some(send.session_id.as_str());

    let result = supervisor.send(session_id, &send.content, send.attachments, true);
    match result {
        Ok(SendOutcome::Started { session_id, events }) => {
            forward(
                ws,
                request_id,
                session_id,
                events.expect("requested attached turn"),
            )
            .await
        }
        Ok(SendOutcome::Queued { session_id }) => {
            flow(send_queued(ws, request_id, &session_id).await)
        }
        Err(error) => flow(send_frame(ws, request_id, session_error(error)).await),
    }
}

async fn send_queued(ws: &mut Socket, request_id: u64, session_id: &str) -> bool {
    let accepted = server_frame::Msg::MessageAccepted(MessageAccepted {
        session_id: session_id.to_owned(),
    });
    if !send_frame(ws, request_id, accepted).await {
        return false;
    }
    let end = server_frame::Msg::StreamEnd(StreamEnd {
        session_id: session_id.to_owned(),
        input_tokens: 0,
        output_tokens: 0,
        partial: false,
        step_capped: false,
        grounding_json: String::new(),
        queued: true,
    });
    send_frame(ws, request_id, end).await
}

async fn forward(
    ws: &mut Socket,
    request_id: u64,
    mut session_id: String,
    mut rx: mpsc::Receiver<TurnEvent>,
) -> ControlFlow<()> {
    while let Some(event) = rx.recv().await {
        let event = match event {
            TurnEvent::Engine(event) => event,
            TurnEvent::Ended(ended) => {
                let msg = match ended {
                    Ok(reply) => stream_end(&reply),
                    Err(error) => {
                        warn!(%error, code = error_code(&error), "turn failed");
                        error_frame(error_code(&error), &error)
                    }
                };
                return flow(send_frame(ws, request_id, msg).await);
            }
        };
        let msg = match event {
            EngineEvent::Accepted { session_id: id } => {
                session_id.clone_from(&id);
                server_frame::Msg::MessageAccepted(MessageAccepted { session_id: id })
            }
            EngineEvent::Delta(text) => server_frame::Msg::Delta(Delta {
                session_id: session_id.clone(),
                text,
            }),
            EngineEvent::Reasoning(text) => server_frame::Msg::ReasoningDelta(ReasoningDelta {
                session_id: session_id.clone(),
                text,
            }),
            EngineEvent::ToolCallStarted {
                call_id,
                index,
                name,
                arguments_json,
            } => server_frame::Msg::ToolCallStarted(ToolCallStarted {
                session_id: session_id.clone(),
                call_id,
                index,
                name,
                arguments_json,
            }),
            EngineEvent::ToolCallEnded {
                call_id,
                outcome,
                content,
            } => server_frame::Msg::ToolCallEnded(ToolCallEnded {
                session_id: session_id.clone(),
                call_id,
                outcome: outcome as i32,
                content,
            }),
            #[allow(unreachable_patterns)]
            _ => continue,
        };
        if !send_frame(ws, request_id, msg).await {
            return ControlFlow::Break(());
        }
    }
    // Disconnect forces recovery from authoritative history.
    warn!("the turn watching this connection stopped reporting; closing it");
    ControlFlow::Break(())
}

#[tracing::instrument(name = "server.session_status", skip_all, fields(session_id))]
async fn session_status(
    reads: &Reader,
    supervisor: &Supervisor,
    engine: &Engine,
    session_id: &str,
) -> anyhow::Result<arc_proto::v1::SessionStatus> {
    let session = reads
        .sessions()?
        .into_iter()
        .find(|s| s.id == session_id)
        .ok_or_else(|| anyhow::anyhow!("session not found"))?;
    let role = SessionRole::try_from(session.role).unwrap_or_default();
    let runner = supervisor.status_runner(role, &session.provider, &session.model);
    let fallback = runner
        .as_ref()
        .map_or(arc_core::provider::Thinking::Default, |runner| {
            runner.thinking
        });
    let mut status = arc_proto::v1::SessionStatus {
        session_id: session_id.to_owned(),
        model: session.model.clone(),
        codex: session.provider == "codex",
        ..Default::default()
    };
    engine
        .session_thinking(session_id, fallback)?
        .label()
        .clone_into(&mut status.effective_thinking);
    if let Some(runner) = &runner {
        status.supported_thinking = runner
            .provider
            .supported_efforts(&session.model)
            .iter()
            .map(|thinking| thinking.label().to_owned())
            .collect();
    }
    if let Some((context, observed_at)) = reads.context_status(session_id)? {
        status.context = Some(context);
        status.context_observed_at = observed_at;
    }
    if let Some(runner) = &runner {
        if status.codex {
            "Codex".clone_into(&mut status.allowance_source);
            if let Ok(Some(allowance)) = runner.provider.allowance().await {
                status.allowance_observed_at = allowance.observed_at;
                status.allowance_stale = allowance.stale;
                status.allowance = allowance
                    .primary
                    .into_iter()
                    .chain(allowance.secondary)
                    .chain(allowance.tertiary)
                    .map(|window| arc_proto::v1::AllowanceWindow {
                        remaining_percent: remaining_percent(window.remaining_percent),
                        resets_at: window.resets_at_unix_seconds,
                        window_seconds: window.window_seconds,
                        label: window.label.unwrap_or_default(),
                    })
                    .collect();
            }
        }
    }
    status.turn_running = Some(supervisor.turn_running(session_id));
    Ok(status)
}

#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn remaining_percent(value: f64) -> u32 {
    value.clamp(0.0, 100.0).floor() as u32
}

fn accepted(session_id: String) -> server_frame::Msg {
    server_frame::Msg::MessageAccepted(MessageAccepted { session_id })
}

async fn compact_session(
    engine: &Engine,
    supervisor: &Supervisor,
    session_id: &str,
    instructions: &str,
) -> server_frame::Msg {
    if engine.turn_is_live(session_id) {
        return error_frame(
            "turn_running",
            format!("session {session_id} has a live turn"),
        );
    }
    let compacted = match supervisor.turn_runner(session_id) {
        Ok(served_by) => engine.compact(&served_by, session_id, instructions).await,
        Err(error) => Err(error),
    };
    match compacted {
        Ok(true) => accepted(session_id.to_owned()),
        Ok(false) => error_frame(
            "nothing_to_compact",
            "No older messages outside the recent context.",
        ),
        Err(error) => session_error(error),
    }
}

fn create_session(engine: &Engine, create: &CreateSession) -> server_frame::Msg {
    let role = SessionRole::try_from(create.role).unwrap_or(SessionRole::Unspecified);
    if role != SessionRole::Chat {
        error_frame(
            "unsupported_role",
            format!("cannot directly open a {} session", role_label(role)),
        )
    } else if !create.project.is_empty() {
        error_frame(
            "unsupported",
            "the project registry is retired; leave project empty and pass the working directory",
        )
    } else {
        engine
            .chat_runner()
            .and_then(|runner| {
                engine.create_session_with_directory(
                    runner,
                    &create.choice,
                    &create.working_directory,
                    &create.thinking,
                )
            })
            .map_or_else(session_error, accepted)
    }
}

async fn refuse(ws: &mut Socket, request_id: u64) {
    send_frame(
        ws,
        request_id,
        error_frame("bad_frame", "not a decodable ClientFrame"),
    )
    .await;
    let _ = ws.close(None).await;
}

async fn send_frame(ws: &mut Socket, request_id: u64, msg: server_frame::Msg) -> bool {
    let frame = ServerFrame {
        request_id,
        msg: Some(msg),
    };
    match tokio::time::timeout(
        WIRE_WRITE_DEADLINE,
        ws.send(WsMessage::binary(frame.encode_to_vec())),
    )
    .await
    {
        Ok(Ok(())) => true,
        Ok(Err(error)) => {
            warn!(%error, "dropping a frame: the client went away");
            false
        }
        Err(_) => {
            warn!(
                secs = WIRE_WRITE_DEADLINE.as_secs(),
                "a client stopped reading; closing its connection"
            );
            false
        }
    }
}

fn stream_end(reply: &Reply) -> server_frame::Msg {
    let usage = reply.usage.unwrap_or_default();
    server_frame::Msg::StreamEnd(StreamEnd {
        session_id: reply.session_id.clone(),
        input_tokens: usage.input_tokens,
        output_tokens: usage.output_tokens,
        partial: reply.partial,
        step_capped: reply.step_capped,
        grounding_json: reply.grounding_json.clone(),
        queued: false,
    })
}

fn session_history(
    reads: &Reader,
    session_id: &str,
) -> Result<SessionHistory, arc_core::projection::Error> {
    let entries = reads.transcript(session_id)?;
    Ok(SessionHistory {
        session_id: session_id.to_owned(),
        entries,
        parent_session: String::new(),
        fork_point: 0,
        branches: Vec::new(),
    })
}

fn session_error(error: SessionError) -> server_frame::Msg {
    warn!(%error, code = error_code(&error), "request failed");
    error_frame(error_code(&error), error)
}

fn error_frame(code: &str, msg: impl std::fmt::Display) -> server_frame::Msg {
    server_frame::Msg::Error(WireError {
        code: code.to_owned(),
        msg: msg.to_string(),
    })
}

fn error_code(error: &SessionError) -> &'static str {
    match error {
        SessionError::InvalidRewind => "invalid_rewind",
        SessionError::EmptyMessage => "empty_message",
        SessionError::Attachment(_) => "invalid_attachment",
        SessionError::AttachmentsUnsupported { .. } => "unsupported_attachment",
        SessionError::NoRunner { .. } => "no_runner",
        SessionError::EmptyReply | SessionError::IncompleteReply { .. } => "empty_reply",
        SessionError::CompactionFailed { .. } => "compaction_failed",
        SessionError::Cancelled => "cancelled",
        SessionError::RoleMismatch { .. } => "role_mismatch",
        SessionError::ModelMismatch { .. } => "model_mismatch",
        SessionError::MissingChoice { .. } => "missing_choice",
        SessionError::AmbiguousChoice { .. } => "ambiguous_choice",
        SessionError::Provider(_) => "provider",
        SessionError::UnknownChoice { .. } => "unknown_choice",
        SessionError::UnknownSession { .. } => "unknown_session",
        SessionError::UnsupportedThinking { .. } => "unsupported_thinking",
        SessionError::ThinkingWhileBusy { .. } => "thinking_while_busy",
        SessionError::HistoricalSession { .. } => "historical_session",
        #[allow(unreachable_patterns)]
        _ => "internal",
    }
}

fn kind(frame: &ClientFrame) -> &'static str {
    match frame.msg {
        Some(client_frame::Msg::SendMessage(_)) => "send_message",
        Some(client_frame::Msg::ListSessions(_)) => "list_sessions",
        Some(client_frame::Msg::FetchHistory(_)) => "fetch_history",
        Some(client_frame::Msg::FetchStatus(_)) => "fetch_status",
        Some(client_frame::Msg::SetSessionModel(_)) => "set_session_model",
        Some(client_frame::Msg::SetSessionThinking(_)) => "set_session_thinking",
        Some(client_frame::Msg::MemoryReviewList(_)) => "memory_review_list",
        Some(client_frame::Msg::ListMemoryRecords(_)) => "list_memory_records",
        Some(client_frame::Msg::MemoryReviewAccept(_)) => "memory_review_accept",
        Some(client_frame::Msg::MemoryReviewDelete(_)) => "memory_review_delete",
        Some(client_frame::Msg::MemoryReviewRestore(_)) => "memory_review_restore",
        Some(client_frame::Msg::ListMemoryChanges(_)) => "list_memory_changes",
        Some(client_frame::Msg::ListJobs(_)) => "list_jobs",
        Some(client_frame::Msg::ListProjects(_)) => "list_projects",
        Some(client_frame::Msg::ListModels(_)) => "list_models",
        Some(client_frame::Msg::SelectModel(_)) => "select_model",
        Some(client_frame::Msg::Subscribe(_)) => "subscribe",
        Some(client_frame::Msg::CompactSession(_)) => "compact_session",
        Some(client_frame::Msg::CancelJob(_)) => "cancel_job",
        Some(client_frame::Msg::DropSteers(_)) => "drop_steers",
        Some(client_frame::Msg::CreateSession(_)) => "create_session",
        Some(client_frame::Msg::RewindSession(_)) => "rewind_session",
        Some(client_frame::Msg::ForkSession(_)) => "fork_session",
        Some(client_frame::Msg::MarkBranch(_)) => "mark_branch",
        Some(client_frame::Msg::CancelTurn(_)) => "cancel_turn",
        None => "unknown",
    }
}

fn session_info(summary: &SessionSummary) -> SessionInfo {
    SessionInfo {
        id: summary.id.clone(),
        title: summary.title.clone(),
        started_at: summary.started_at.map(timestamp),
        preview: summary.preview.clone(),
        last_at: summary.last_at.map(timestamp),
        role: summary.role,
        project: summary.project.clone().unwrap_or_default(),
        folder: summary
            .working_directory
            .as_deref()
            .map(|dir| {
                std::path::Path::new(dir)
                    .file_name()
                    .and_then(|name| name.to_str())
                    .unwrap_or(dir)
                    .to_owned()
            })
            .unwrap_or_default(),
        dispatched_by: summary.dispatched_by.clone(),
        source: summary.source,
        parent_session: summary.parent_session.clone(),
        disposition: summary.disposition,
        provider: summary.provider.clone(),
        model: summary.model.clone(),
    }
}

fn timestamp(micros: i64) -> Timestamp {
    Timestamp {
        seconds: micros.div_euclid(1_000_000),
        nanos: i32::try_from(micros.rem_euclid(1_000_000) * 1_000).expect("sub-second nanos"),
    }
}

fn flow(connected: bool) -> ControlFlow<()> {
    if connected {
        ControlFlow::Continue(())
    } else {
        ControlFlow::Break(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex as StdMutex;

    use arc_core::log::Log;
    use arc_core::projection::Projection;
    use arc_core::provider::{
        AccountAllowance, AllowanceWindow, CompletionDelta, CompletionRequest, CompletionStream,
        Error as ProviderError, Message, Provider, Stop, Thinking, ToolCall,
    };
    use arc_core::session::{Engine, Runner};
    use arc_core::store::Store;
    use arc_core::testkit::{Canned, ScriptedProvider, Step, done_reply, replay_log, usage};
    use arc_core::tool::{Registry, ToolSource};
    use arc_proto::v1::{
        CancelJob, CancelTurn, ClientFrame, CompactSession, CreateSession, DropSteers, Event,
        FetchHistory, ForkSession, ImageAttachment, ListJobs, ListMemoryChanges, ListMemoryRecords,
        ListModels, ListProjects, ListSessions, MarkBranch, MemoryReviewAccept, MemoryReviewDelete,
        MemoryReviewList, MemoryReviewRestore, Notification, Role, SelectModel, SendMessage,
        ServerFrame, SessionActivity, SessionCreated, SessionHistory, SessionInfo, SessionRole,
        Source, Subscribe, ToolOutcome, branch_marked, client_frame, event, notification,
        server_frame, session_event,
    };
    use futures::future::BoxFuture;
    use futures::{StreamExt as _, stream};
    use prost::Message as _;
    use tempfile::TempDir;
    use tokio::net::TcpListener;
    use tokio::sync::{broadcast, oneshot};
    use tokio::task::JoinHandle;
    use tokio_tungstenite::MaybeTlsStream;
    use tokio_tungstenite::WebSocketStream;
    use tokio_tungstenite::tungstenite::Message as WsMessage;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::tungstenite::http::header::ORIGIN;

    use super::*;
    use crate::turns::Supervisor;

    const PATIENCE: Duration = Duration::from_secs(5);
    const NOTIFICATION_BUFFER: usize = 256;

    #[derive(Debug)]
    enum Script {
        Echo,
        Canned(VecDeque<Vec<Result<CompletionDelta, ProviderError>>>),
    }

    #[derive(Debug)]
    struct MockProvider {
        script: StdMutex<Script>,
        captured: StdMutex<Vec<CompletionRequest>>,
    }

    impl MockProvider {
        fn new(script: Script) -> Arc<Self> {
            Arc::new(Self {
                script: StdMutex::new(script),
                captured: StdMutex::new(Vec::new()),
            })
        }

        fn requests(&self) -> Vec<CompletionRequest> {
            self.captured.lock().expect("captured").clone()
        }
    }

    impl Provider for MockProvider {
        fn name(&self) -> &'static str {
            "mock"
        }

        fn supports_images(&self) -> bool {
            true
        }

        fn supported_efforts(&self, _model: &str) -> Vec<Thinking> {
            vec![Thinking::Low, Thinking::High]
        }

        fn complete(
            &self,
            request: CompletionRequest,
        ) -> BoxFuture<'_, Result<CompletionStream, ProviderError>> {
            Box::pin(async move {
                let items = match &mut *self.script.lock().expect("script") {
                    Script::Echo => {
                        let last = request
                            .messages
                            .iter()
                            .rev()
                            .find_map(|m| match m {
                                Message::Text {
                                    role: Role::User,
                                    content,
                                    ..
                                } => Some(content.clone()),
                                Message::UserWithAttachments { content, .. } => {
                                    Some(content.clone())
                                }
                                _ => None,
                            })
                            .unwrap_or_default();
                        vec![
                            Ok(CompletionDelta::Text(format!("re: {last}"))),
                            Ok(CompletionDelta::Done {
                                usage: usage(),
                                stop: Stop::EndTurn,
                            }),
                        ]
                    }
                    Script::Canned(calls) => calls.pop_front().expect("script exhausted"),
                };
                self.captured.lock().expect("captured").push(request);
                Ok(Box::pin(stream::iter(items)) as CompletionStream)
            })
        }
    }

    struct Harness {
        addr: SocketAddr,
        provider: Arc<MockProvider>,
        supervisor: Arc<Supervisor>,
        notifier: broadcast::Sender<Notification>,
        shutdown: Option<oneshot::Sender<()>>,
        server: JoinHandle<()>,
        dir: TempDir,
    }

    impl Harness {
        async fn start(script: Script) -> Self {
            Self::with_tools(script, Registry::new(512)).await
        }

        async fn with_tools(script: Script, registry: Registry) -> Self {
            Self::with_seed_catalog(script, registry, Vec::new(), None).await
        }

        async fn with_chat_provider(chat_provider: Arc<dyn Provider>, registry: Registry) -> Self {
            let runner = default_runner(chat_provider);
            let catalog = vec![(runner.model.clone(), runner)];
            Self::with_seed_catalog(Script::Echo, registry, Vec::new(), Some(catalog)).await
        }

        async fn with_menu(
            choices: Vec<(&str, &str, Arc<dyn Provider>)>,
            registry: Registry,
        ) -> Self {
            let model_choices = choices
                .into_iter()
                .map(|(name, model, provider)| {
                    (
                        name.to_owned(),
                        Runner {
                            role: SessionRole::Chat,
                            provider,
                            model: model.to_owned(),
                            thinking: Thinking::Default,
                            system: Some("be terse".to_owned()),
                            compact_at: None,
                            context_window: None,
                            editing: arc_core::tool::Editing::Replacement,
                        },
                    )
                })
                .collect();
            Self::with_seed_catalog(Script::Echo, registry, Vec::new(), Some(model_choices)).await
        }

        async fn with_seed_for_test(
            script: Script,
            registry: Registry,
            events: Vec<Event>,
        ) -> Self {
            Self::with_seed_catalog(script, registry, events, None).await
        }

        async fn with_seed_catalog(
            script: Script,
            registry: Registry,
            events: Vec<Event>,
            supplied_catalog: Option<Vec<(String, Runner)>>,
        ) -> Self {
            let dir = TempDir::new().expect("temp dir");
            let mut log = Log::open(dir.path()).expect("open log");
            for event in events {
                log.append(event).expect("seed");
            }
            // a file, not :memory:, so the read handle can open the same index
            let index = dir.path().join("index.db");
            let mut projection = Projection::open(&index).expect("open projection");
            arc_core::projection::replay(log.reader().expect("reader"), &mut projection)
                .expect("replay");
            let provider = MockProvider::new(script);
            let (notifier, _receiver) = broadcast::channel(NOTIFICATION_BUFFER);
            let catalog = supplied_catalog.unwrap_or_else(|| {
                let runner = default_runner(Arc::clone(&provider) as Arc<dyn Provider>);
                vec![(runner.model.clone(), runner)]
            });
            let engine = Arc::new(
                Engine::new(Store::new(log, projection), registry)
                    .with_catalog(catalog)
                    .with_notifier(notifier.clone()),
            );
            let reads = Arc::new(Reader::open(&index).expect("open reads"));
            let supervisor =
                Arc::new(Supervisor::new(Arc::clone(&engine)).with_notifier(notifier.clone()));

            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let addr = listener.local_addr().expect("local addr");
            let (shutdown, signal) = oneshot::channel();
            let kept = notifier.clone();
            let server = tokio::spawn(serve(
                listener,
                engine,
                reads,
                Arc::clone(&supervisor),
                notifier,
                async {
                    let _ = signal.await;
                },
            ));

            Self {
                addr,
                provider,
                supervisor,
                notifier: kept,
                shutdown: Some(shutdown),
                server,
                dir,
            }
        }

        fn logged_events(&self) -> Vec<session_event::Event> {
            replay_log(self.dir.path())
        }

        async fn connect(&self) -> Client {
            let (ws, _) = tokio_tungstenite::connect_async(format!("ws://{}", self.addr))
                .await
                .expect("connect");
            ws
        }

        async fn handshake(
            &self,
            origin_headers: &[&str],
        ) -> Result<Client, tokio_tungstenite::tungstenite::Error> {
            let mut request = format!("ws://{}", self.addr)
                .into_client_request()
                .expect("request");
            for origin in origin_headers {
                request
                    .headers_mut()
                    .append(ORIGIN, origin.parse().expect("origin header"));
            }
            tokio_tungstenite::connect_async(request)
                .await
                .map(|(ws, _)| ws)
        }

        async fn stop(&mut self) {
            let _ = self.shutdown.take().expect("not stopped twice").send(());
            tokio::time::timeout(PATIENCE, &mut self.server)
                .await
                .expect("server stops within the grace")
                .expect("server task");
            self.supervisor.shutdown().await;
        }
    }

    fn default_runner(provider: Arc<dyn Provider>) -> Runner {
        Runner {
            role: SessionRole::Chat,
            provider,
            model: "test-model".to_owned(),
            thinking: Thinking::Default,
            system: Some(arc_core::SYSTEM_PROMPT.to_owned()),
            compact_at: None,
            context_window: None,
            editing: arc_core::tool::Editing::Replacement,
        }
    }

    type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

    async fn send(ws: &mut Client, request_id: u64, msg: client_frame::Msg) {
        let frame = ClientFrame {
            request_id,
            msg: Some(msg),
        };
        ws.send(WsMessage::binary(frame.encode_to_vec()))
            .await
            .expect("send");
    }

    fn say(session_id: &str, content: &str) -> client_frame::Msg {
        client_frame::Msg::SendMessage(SendMessage {
            session_id: session_id.to_owned(),
            content: content.to_owned(),
            attachments: Vec::new(),
        })
    }

    async fn next_message(ws: &mut Client) -> Option<WsMessage> {
        tokio::time::timeout(PATIENCE, ws.next())
            .await
            .expect("a message within PATIENCE")
            .map(|message| message.expect("websocket read"))
    }

    async fn next_frame(ws: &mut Client) -> ServerFrame {
        match next_message(ws).await {
            Some(WsMessage::Binary(bytes)) => ServerFrame::decode(bytes).expect("decode"),
            other => panic!("expected a binary frame, got {other:?}"),
        }
    }

    async fn turn(ws: &mut Client, request_id: u64) -> (String, String, server_frame::Msg) {
        let accepted = next_frame(ws).await;
        assert_eq!(accepted.request_id, request_id, "request_id is echoed");
        let session_id = match accepted.msg {
            Some(server_frame::Msg::MessageAccepted(m)) => m.session_id,
            other => panic!("expected MessageAccepted first, got {other:?}"),
        };
        assert!(!session_id.is_empty(), "the session must be named");

        let mut text = String::new();
        loop {
            let frame = next_frame(ws).await;
            assert_eq!(frame.request_id, request_id, "request_id is echoed");
            match frame.msg {
                Some(server_frame::Msg::Delta(delta)) => {
                    assert_eq!(delta.session_id, session_id, "deltas carry the session");
                    text.push_str(&delta.text);
                }
                Some(closing) => return (session_id, text, closing),
                None => panic!("a server frame with no message"),
            }
        }
    }

    use arc_proto::v1::history_entry;

    fn said(answer: &SessionHistory) -> Vec<(Role, &str)> {
        answer
            .entries
            .iter()
            .filter_map(|entry| match entry.entry.as_ref() {
                Some(history_entry::Entry::Message(m)) => Some((
                    Role::try_from(m.role).expect("a known role"),
                    m.content.as_str(),
                )),
                _ => None,
            })
            .collect()
    }

    fn ended(msg: server_frame::Msg) -> StreamEnd {
        match msg {
            server_frame::Msg::StreamEnd(end) => end,
            other => panic!("expected StreamEnd, got {other:?}"),
        }
    }

    fn failed(msg: server_frame::Msg) -> WireError {
        match msg {
            server_frame::Msg::Error(error) => error,
            other => panic!("expected Error, got {other:?}"),
        }
    }

    async fn history(ws: &mut Client, request_id: u64, session_id: &str) -> SessionHistory {
        send(
            ws,
            request_id,
            client_frame::Msg::FetchHistory(FetchHistory {
                session_id: session_id.to_owned(),
            }),
        )
        .await;
        let frame = next_frame(ws).await;
        assert_eq!(frame.request_id, request_id);
        match frame.msg {
            Some(server_frame::Msg::SessionHistory(history)) => {
                assert_eq!(
                    history.session_id, session_id,
                    "the answer names its session"
                );
                history
            }
            other => panic!("expected SessionHistory, got {other:?}"),
        }
    }

    async fn list(ws: &mut Client, request_id: u64) -> Vec<SessionInfo> {
        send(
            ws,
            request_id,
            client_frame::Msg::ListSessions(ListSessions {}),
        )
        .await;
        let frame = next_frame(ws).await;
        assert_eq!(frame.request_id, request_id);
        match frame.msg {
            Some(server_frame::Msg::SessionList(list)) => list.sessions,
            other => panic!("expected SessionList, got {other:?}"),
        }
    }

    async fn create_session(
        ws: &mut Client,
        request_id: u64,
        role: SessionRole,
        project: &str,
        directory: &str,
        choice: &str,
    ) -> server_frame::Msg {
        send(
            ws,
            request_id,
            client_frame::Msg::CreateSession(CreateSession {
                role: role as i32,
                project: project.to_owned(),
                choice: choice.to_owned(),
                working_directory: directory.to_owned(),
                thinking: String::new(),
            }),
        )
        .await;
        let frame = next_frame(ws).await;
        assert_eq!(frame.request_id, request_id);
        frame.msg.expect("a server frame with no message")
    }

    fn messages_for(harness: &Harness, session_id: &str) -> Vec<(Role, String)> {
        harness
            .logged_events()
            .into_iter()
            .filter_map(|event| match event {
                session_event::Event::MessageAppended(m) if m.session_id == session_id => {
                    Some((Role::try_from(m.role).expect("a known role"), m.content))
                }
                _ => None,
            })
            .collect()
    }

    async fn wait_for_messages(harness: &Harness, session_id: &str, want: usize) {
        for _ in 0..400 {
            if messages_for(harness, session_id).len() >= want {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("timed out waiting for {want} messages in session {session_id}");
    }

    #[tokio::test]
    async fn websocket_origin_policy_rejects_all_browser_origins() {
        let mut harness = Harness::start(Script::Echo).await;
        assert!(harness.handshake(&[]).await.is_ok(), "no Origin is allowed");
        for origins in [
            vec!["https://erebor.taile59ef0.ts.net"],
            vec!["https://evil.example"],
            vec!["null"],
            vec!["not an origin"],
            vec!["https://erebor.taile59ef0.ts.net", "https://evil.example"],
        ] {
            let response = harness
                .handshake(&origins)
                .await
                .expect_err("origin rejected");
            assert!(
                matches!(response, tokio_tungstenite::tungstenite::Error::Http(ref response) if response.status() == 403),
                "{response:?}"
            );
        }
        harness.stop().await;
    }

    #[tokio::test]
    async fn unsupported_historical_requests_return_errors_and_keep_the_connection() {
        let mut harness = Harness::start(Script::Echo).await;
        let mut ws = harness.connect().await;

        let frames: Vec<client_frame::Msg> = vec![
            client_frame::Msg::ListJobs(ListJobs {}),
            client_frame::Msg::CancelJob(CancelJob {
                session_id: "s-1".to_owned(),
            }),
            client_frame::Msg::DropSteers(DropSteers {
                session_id: "s-1".to_owned(),
            }),
            client_frame::Msg::ListProjects(ListProjects {}),
            client_frame::Msg::ForkSession(ForkSession {
                session_id: "s-1".to_owned(),
                fork_point: 0,
                choice: String::new(),
            }),
            client_frame::Msg::MarkBranch(MarkBranch {
                session_id: "s-1".to_owned(),
                disposition: branch_marked::Disposition::Real as i32,
            }),
            client_frame::Msg::MemoryReviewList(MemoryReviewList { since_micros: 0 }),
            client_frame::Msg::ListMemoryRecords(ListMemoryRecords {}),
            client_frame::Msg::MemoryReviewAccept(MemoryReviewAccept {
                record_id: "mr-1".to_owned(),
            }),
            client_frame::Msg::MemoryReviewDelete(MemoryReviewDelete {
                record_id: "mr-1".to_owned(),
            }),
            client_frame::Msg::MemoryReviewRestore(MemoryReviewRestore {
                record_id: "mr-1".to_owned(),
                deleted_seq: 1,
            }),
            client_frame::Msg::ListMemoryChanges(ListMemoryChanges {}),
        ];
        for (index, frame) in frames.into_iter().enumerate() {
            let request_id = index as u64 + 1;
            send(&mut ws, request_id, frame).await;
            let reply = next_frame(&mut ws).await;
            assert_eq!(reply.request_id, request_id);
            let error = failed(reply.msg.expect("a message"));
            assert_eq!(error.code, "unsupported");
            assert!(!error.msg.is_empty());
        }

        send(&mut ws, 99, say("", "still here")).await;
        let (_, text, closing) = turn(&mut ws, 99).await;
        assert_eq!(text, "re: still here");
        assert!(!ended(closing).partial);

        harness.stop().await;
    }

    #[tokio::test]
    async fn rewind_preserves_the_original_and_only_inherits_the_prefix() {
        let mut harness = Harness::start(Script::Echo).await;
        let mut ws = harness.connect().await;
        send(&mut ws, 1, say("", "first")).await;
        let (original, _, _) = turn(&mut ws, 1).await;
        let picture = ImageAttachment {
            name: "screen.png".into(),
            media_type: "image/png".into(),
            data: b"\x89PNG\r\n\x1a\nrewind".to_vec(),
        };
        send(
            &mut ws,
            2,
            client_frame::Msg::SendMessage(SendMessage {
                session_id: original.clone(),
                content: "second".into(),
                attachments: vec![picture.clone()],
            }),
        )
        .await;
        turn(&mut ws, 2).await;
        let before = history(&mut ws, 3, &original).await;
        let mut client = arc_core::client::Client::connect(&format!("ws://{}", harness.addr))
            .await
            .unwrap();
        assert!(
            client
                .rewind_session(&original, before.entries[1].seq)
                .await
                .is_err()
        );
        let draft = client
            .rewind_session(&original, before.entries[2].seq)
            .await
            .unwrap();
        assert_eq!(draft.content, "second");
        assert_eq!(draft.attachments, [picture]);
        assert_ne!(draft.session_id, original);
        let child = &draft.session_id;
        assert_eq!(
            history(&mut ws, 4, child).await.entries,
            before.entries[..2]
        );
        assert!(
            client
                .rewind_session(child, before.entries[2].seq)
                .await
                .is_err()
        );
        send(&mut ws, 5, say(child, "instead")).await;
        turn(&mut ws, 5).await;
        assert!(harness.provider.requests().iter().any(|request| matches!(request.messages.as_slice(), [Message::Text {content: first, ..}, Message::Text {role: Role::Assistant, ..}, Message::Text {content: last, ..}] if first == "first" && last == "instead")));
        assert_eq!(history(&mut ws, 6, &original).await, before);
        let again = client
            .rewind_session(child, before.entries[0].seq)
            .await
            .unwrap();
        assert_eq!(again.content, "first");
        assert!(
            history(&mut ws, 7, &again.session_id)
                .await
                .entries
                .is_empty()
        );
        let mut rebuilt = Projection::open(&harness.dir.path().join("rebuilt.db")).unwrap();
        let log = Log::open(harness.dir.path()).unwrap();
        arc_core::projection::replay(log.reader().unwrap(), &mut rebuilt).unwrap();
        let reader = Reader::open(&harness.dir.path().join("rebuilt.db")).unwrap();
        assert_eq!(
            reader.transcript(child).unwrap(),
            history(&mut ws, 8, child).await.entries
        );
        harness.stop().await;
    }

    #[tokio::test]
    async fn picture_bytes_cross_the_wire_and_history_shows_a_placeholder() {
        let mut harness = Harness::start(Script::Echo).await;
        let mut ws = harness.connect().await;
        send(
            &mut ws,
            7,
            client_frame::Msg::SendMessage(SendMessage {
                session_id: String::new(),
                content: "describe".to_owned(),
                attachments: vec![ImageAttachment {
                    name: "/tmp/screen.png".to_owned(),
                    media_type: "ignored".to_owned(),
                    data: b"\x89PNG\r\n\x1a\nwire bytes".to_vec(),
                }],
            }),
        )
        .await;
        let (session_id, text, _) = turn(&mut ws, 7).await;
        assert_eq!(text, "re: describe");

        let request = &harness.provider.requests()[0];
        assert!(matches!(
            &request.messages[0],
            Message::UserWithAttachments { attachments, .. }
                if attachments[0].name == "screen.png"
                    && attachments[0].media_type == "image/png"
                    && attachments[0].data == b"\x89PNG\r\n\x1a\nwire bytes"
        ));
        let history = history(&mut ws, 8, &session_id).await;
        let message = said(&history)
            .into_iter()
            .find(|(role, _)| *role == Role::User)
            .expect("user message");
        assert_eq!(message.1, "[image: screen.png]\ndescribe");

        harness.stop().await;
    }

    #[tokio::test]
    async fn a_message_into_a_live_turn_is_queued_and_answered_inside_it() {
        let gate = Arc::new(tokio::sync::Notify::new());
        let chat_provider = ScriptedProvider::scripted_steps(vec![
            Step::Gated {
                before: vec![Ok(CompletionDelta::Text("first".to_owned()))],
                notify: Arc::clone(&gate),
                after: vec![Ok(CompletionDelta::Done {
                    usage: usage(),
                    stop: Stop::EndTurn,
                })],
            },
            Step::Immediate(vec![
                Ok(CompletionDelta::Text(" and second".to_owned())),
                Ok(CompletionDelta::Done {
                    usage: usage(),
                    stop: Stop::EndTurn,
                }),
            ]),
        ]) as Arc<dyn Provider>;

        let mut harness = Harness::with_chat_provider(chat_provider, Registry::new(512)).await;
        let mut ws = harness.connect().await;

        send(&mut ws, 1, say("", "hello")).await;
        let session_id = match next_frame(&mut ws).await.msg {
            Some(server_frame::Msg::MessageAccepted(m)) => m.session_id,
            other => panic!("expected MessageAccepted, got {other:?}"),
        };
        wait_for_messages(&harness, &session_id, 1).await;

        let mut second_ws = harness.connect().await;
        let url = format!("ws://{}", harness.addr);
        let mut status_client = arc_core::client::Client::connect(&url).await.unwrap();
        assert_eq!(
            status_client
                .fetch_status(&session_id)
                .await
                .unwrap()
                .turn_running,
            Some(true)
        );
        send(&mut second_ws, 2, say(&session_id, "and another thing")).await;
        match next_frame(&mut second_ws).await.msg {
            Some(server_frame::Msg::MessageAccepted(m)) => assert_eq!(m.session_id, session_id),
            other => panic!("expected MessageAccepted, got {other:?}"),
        }
        let queued = ended(next_frame(&mut second_ws).await.msg.expect("a message"));
        assert!(
            queued.queued,
            "the sender is told its message joined a turn already running"
        );
        assert_eq!((queued.input_tokens, queued.output_tokens), (0, 0));
        assert_eq!(
            status_client
                .fetch_status(&session_id)
                .await
                .unwrap()
                .turn_running,
            Some(true),
            "a queued steer does not make the shared session idle"
        );

        gate.notify_one();

        let mut text = String::new();
        let closing = loop {
            let frame = next_frame(&mut ws).await;
            assert_eq!(frame.request_id, 1, "one stream, one request");
            match frame.msg {
                Some(server_frame::Msg::Delta(delta)) => text.push_str(&delta.text),
                Some(closing) => break closing,
                None => panic!("a server frame with no message"),
            }
        };
        assert_eq!(
            text, "first and second",
            "the answer to the queued message streams in the turn that took it"
        );
        assert!(!ended(closing).queued);
        assert_eq!(
            status_client
                .fetch_status(&session_id)
                .await
                .unwrap()
                .turn_running,
            Some(false)
        );

        assert_eq!(
            messages_for(&harness, &session_id),
            [
                (Role::User, "hello".to_owned()),
                (Role::Assistant, "first".to_owned()),
                (Role::User, "and another thing".to_owned()),
                (Role::Assistant, " and second".to_owned()),
            ],
            "the queued message landed at the turn's next step boundary"
        );

        harness.stop().await;
    }

    #[tokio::test]
    async fn a_connection_dropped_mid_turn_never_stops_the_turn() {
        let gate = Arc::new(tokio::sync::Notify::new());
        let chat_provider = ScriptedProvider::scripted_steps(vec![Step::Gated {
            before: vec![Ok(CompletionDelta::Text("working".to_owned()))],
            notify: Arc::clone(&gate),
            after: vec![
                Ok(CompletionDelta::Text(" and done".to_owned())),
                Ok(CompletionDelta::Done {
                    usage: usage(),
                    stop: Stop::EndTurn,
                }),
            ],
        }]) as Arc<dyn Provider>;

        let mut harness = Harness::with_chat_provider(chat_provider, Registry::new(512)).await;
        let mut ws = harness.connect().await;

        send(&mut ws, 1, say("", "hello")).await;
        let session_id = match next_frame(&mut ws).await.msg {
            Some(server_frame::Msg::MessageAccepted(m)) => m.session_id,
            other => panic!("expected MessageAccepted, got {other:?}"),
        };
        wait_for_messages(&harness, &session_id, 1).await;

        drop(ws);
        gate.notify_one();
        wait_for_messages(&harness, &session_id, 2).await;

        let reply = harness
            .logged_events()
            .into_iter()
            .find_map(|event| match event {
                session_event::Event::MessageAppended(m)
                    if m.session_id == session_id && m.role == Role::Assistant as i32 =>
                {
                    Some(m)
                }
                _ => None,
            })
            .expect("the turn finished without its connection");
        assert_eq!(reply.content, "working and done");
        assert!(
            !reply.partial,
            "the turn ran to a whole reply, not a cut one"
        );

        harness.stop().await;
    }

    #[tokio::test]
    async fn status_round_trips_the_latest_measurement_and_survives_client_reconnect() {
        let mut harness = Harness::start(Script::Echo).await;
        let mut ws = harness.connect().await;
        send(&mut ws, 1, say("", "status")).await;
        let (session_id, _, _) = turn(&mut ws, 1).await;
        let url = format!("ws://{}", harness.addr);
        let mut client = arc_core::client::Client::connect(&url).await.unwrap();
        let first = client.fetch_status(&session_id).await.unwrap();
        assert_eq!(
            first.context.as_ref().unwrap().input_tokens,
            usage().input_tokens
        );
        assert_eq!(first.context.as_ref().unwrap().context_window, None);
        assert!(first.context_observed_at > 0);
        assert!(!first.codex);
        assert!(first.allowance.is_empty());
        assert_eq!(first.supported_thinking, ["low", "high"]);
        drop(client);
        let mut client = arc_core::client::Client::connect(&url).await.unwrap();
        assert_eq!(client.fetch_status(&session_id).await.unwrap(), first);
        assert!(client.fetch_status("missing").await.is_err());
        harness.stop().await;
    }

    #[derive(Debug)]
    struct CodexMock;

    impl Provider for CodexMock {
        fn name(&self) -> &'static str {
            "codex"
        }

        fn allowance(&self) -> BoxFuture<'_, Result<Option<AccountAllowance>, ProviderError>> {
            Box::pin(async {
                Ok(Some(AccountAllowance {
                    observed_at: 42,
                    stale: false,
                    primary: Some(AllowanceWindow {
                        remaining_percent: 73.8,
                        window_seconds: Some(18_000),
                        resets_at_unix_seconds: Some(1234),
                        label: Some("5h".to_owned()),
                    }),
                    secondary: None,
                    tertiary: None,
                }))
            })
        }

        fn supported_efforts(&self, _model: &str) -> Vec<Thinking> {
            vec![Thinking::Medium, Thinking::High]
        }

        fn complete(
            &self,
            request: CompletionRequest,
        ) -> BoxFuture<'_, Result<CompletionStream, ProviderError>> {
            Box::pin(async move {
                let text = request
                    .messages
                    .last()
                    .map(|message| match message {
                        Message::Text { content, .. } => format!("re: {content}"),
                        Message::UserWithAttachments { content, .. } => {
                            format!("re: {content}")
                        }
                        _ => "re:".to_owned(),
                    })
                    .unwrap_or_default();
                Ok(Box::pin(stream::iter(vec![
                    Ok(CompletionDelta::Text(text)),
                    Ok(CompletionDelta::Done {
                        usage: usage(),
                        stop: Stop::EndTurn,
                    }),
                ])) as CompletionStream)
            })
        }
    }

    #[tokio::test]
    async fn status_reports_codex_allowance() {
        let mut harness = Harness::with_chat_provider(
            Arc::new(CodexMock) as Arc<dyn Provider>,
            Registry::new(512),
        )
        .await;
        let mut ws = harness.connect().await;
        send(&mut ws, 1, say("", "hello")).await;
        let (session_id, _, _) = turn(&mut ws, 1).await;
        let url = format!("ws://{}", harness.addr);
        let mut client = arc_core::client::Client::connect(&url).await.unwrap();
        let status = client.fetch_status(&session_id).await.unwrap();
        assert!(status.codex);
        assert_eq!(status.allowance_source, "Codex");
        assert_eq!(status.allowance_observed_at, 42);
        assert_eq!(status.supported_thinking, ["medium", "high"]);
        assert_eq!(status.allowance.len(), 1);
        assert_eq!(status.allowance[0].remaining_percent, 73);
        assert_eq!(status.allowance[0].label, "5h");
        harness.stop().await;
    }

    #[tokio::test]
    async fn an_empty_message_is_an_error_the_connection_survives() {
        let mut harness = Harness::start(Script::Echo).await;
        let mut ws = harness.connect().await;

        send(&mut ws, 1, say("", "   \n\t ")).await;
        let frame = next_frame(&mut ws).await;

        assert_eq!(frame.request_id, 1);
        let error = failed(frame.msg.expect("a message"));
        assert_eq!(error.code, "empty_message");
        assert!(!error.msg.is_empty(), "the code comes with an explanation");

        send(&mut ws, 2, say("", "hello")).await;
        let (_, text, closing) = turn(&mut ws, 2).await;
        assert_eq!(text, "re: hello");
        assert!(!ended(closing).partial);

        harness.stop().await;
    }

    #[tokio::test]
    async fn a_cut_stream_ends_partial() {
        let cut = vec![Ok(CompletionDelta::Text("half a th".to_owned()))];
        let mut harness = Harness::start(Script::Canned(VecDeque::from([cut]))).await;
        let mut ws = harness.connect().await;

        send(&mut ws, 1, say("", "hello")).await;
        let (session_id, text, closing) = turn(&mut ws, 1).await;

        assert_eq!(text, "half a th", "the client saw what was appended");
        let end = ended(closing);
        assert_eq!(end.session_id, session_id);
        assert!(end.partial, "a cut stream says so on the wire");
        assert_eq!((end.input_tokens, end.output_tokens), (0, 0));

        harness.stop().await;
    }

    #[tokio::test]
    async fn reasoning_and_tool_activity_are_forwarded_in_turn_order() {
        let script = Script::Canned(VecDeque::from([
            vec![
                Ok(CompletionDelta::Reasoning("let me look".to_owned())),
                Ok(CompletionDelta::ToolCall(ToolCall {
                    id: "t1".to_owned(),
                    index: 0,
                    name: "lookup".to_owned(),
                    arguments: r#"{"q":1}"#.to_owned(),
                    provider_roundtrip: Vec::new(),
                })),
                Ok(CompletionDelta::Done {
                    usage: usage(),
                    stop: Stop::ToolCalls,
                }),
            ],
            vec![
                Ok(CompletionDelta::Text("answer".to_owned())),
                Ok(CompletionDelta::Done {
                    usage: usage(),
                    stop: Stop::EndTurn,
                }),
            ],
        ]));
        let mut registry = Registry::new(512);
        registry.register(Box::new(Canned {
            name: "lookup",
            content: "found it",
            ok: true,
            source: ToolSource::Builtin,
        }));
        let mut harness = Harness::with_tools(script, registry).await;
        let mut ws = harness.connect().await;

        send(&mut ws, 1, say("", "hi")).await;

        let accepted = next_frame(&mut ws).await;
        let session_id = match accepted.msg {
            Some(server_frame::Msg::MessageAccepted(m)) => m.session_id,
            other => panic!("expected MessageAccepted first, got {other:?}"),
        };

        let mut middle = Vec::new();
        let end = loop {
            let frame = next_frame(&mut ws).await;
            assert_eq!(frame.request_id, 1, "request_id is echoed");
            match frame.msg.expect("a message") {
                server_frame::Msg::StreamEnd(end) => break end,
                msg => middle.push(msg),
            }
        };

        assert_eq!(
            middle,
            [
                server_frame::Msg::ReasoningDelta(ReasoningDelta {
                    session_id: session_id.clone(),
                    text: "let me look".to_owned(),
                }),
                server_frame::Msg::ToolCallStarted(ToolCallStarted {
                    session_id: session_id.clone(),
                    call_id: "t1".to_owned(),
                    index: 0,
                    name: "lookup".to_owned(),
                    arguments_json: r#"{"q":1}"#.to_owned(),
                }),
                server_frame::Msg::ToolCallEnded(ToolCallEnded {
                    session_id: session_id.clone(),
                    call_id: "t1".to_owned(),
                    outcome: ToolOutcome::Ok as i32,
                    content: "found it".to_owned(),
                }),
                server_frame::Msg::Delta(Delta {
                    session_id: session_id.clone(),
                    text: "answer".to_owned(),
                }),
            ]
        );
        assert_eq!(end.session_id, session_id);

        harness.stop().await;
    }

    #[tokio::test]
    async fn history_carries_tool_entries_alongside_prose_messages() {
        let script = Script::Canned(VecDeque::from([
            vec![
                Ok(CompletionDelta::ToolCall(ToolCall {
                    id: "t1".to_owned(),
                    index: 0,
                    name: "lookup".to_owned(),
                    arguments: "{}".to_owned(),
                    provider_roundtrip: Vec::new(),
                })),
                Ok(CompletionDelta::Done {
                    usage: usage(),
                    stop: Stop::ToolCalls,
                }),
            ],
            vec![
                Ok(CompletionDelta::Text("answer".to_owned())),
                Ok(CompletionDelta::Done {
                    usage: usage(),
                    stop: Stop::EndTurn,
                }),
            ],
        ]));
        let mut registry = Registry::new(512);
        registry.register(Box::new(Canned {
            name: "lookup",
            content: "found it",
            ok: true,
            source: ToolSource::Builtin,
        }));
        let mut harness = Harness::with_tools(script, registry).await;
        let mut ws = harness.connect().await;

        send(&mut ws, 1, say("", "hi")).await;
        let accepted = next_frame(&mut ws).await;
        let session_id = match accepted.msg {
            Some(server_frame::Msg::MessageAccepted(m)) => m.session_id,
            other => panic!("expected MessageAccepted, got {other:?}"),
        };
        loop {
            if let Some(server_frame::Msg::StreamEnd(_)) = next_frame(&mut ws).await.msg {
                break;
            }
        }

        let answer = history(&mut ws, 2, &session_id).await;

        let prose = |role: Role, content: &str| arc_proto::v1::HistoryMessage {
            role: role as i32,
            content: content.to_owned(),
            partial: false,
            source: match role {
                Role::Assistant => Source::Model as i32,
                _ => Source::User as i32,
            },
            ..Default::default()
        };
        assert_eq!(
            answer.entries[..3],
            [
                arc_proto::v1::HistoryEntry {
                    entry: Some(history_entry::Entry::Message(prose(Role::User, "hi"))),
                    seq: 1,
                },
                arc_proto::v1::HistoryEntry {
                    entry: Some(history_entry::Entry::ToolCall(
                        arc_proto::v1::HistoryToolCall {
                            call_id: "t1".to_owned(),
                            name: "lookup".to_owned(),
                            arguments_json: "{}".to_owned(),
                        }
                    )),
                    seq: 3,
                },
                arc_proto::v1::HistoryEntry {
                    entry: Some(history_entry::Entry::ToolResult(
                        arc_proto::v1::HistoryToolResult {
                            call_id: "t1".to_owned(),
                            outcome: ToolOutcome::Ok as i32,
                            truncated: false,
                            content: "found it".to_owned(),
                        }
                    )),
                    seq: 4,
                },
            ],
            "the projection→history path stamps every entry with its log seq"
        );
        let Some(history_entry::Entry::Message(final_message)) = &answer.entries[3].entry else {
            panic!(
                "expected the final assistant message, got {:?}",
                answer.entries[3]
            );
        };
        assert_eq!(final_message.role, Role::Assistant as i32);
        assert_eq!(final_message.content, "answer");
        assert_eq!(final_message.source, Source::Model as i32);
        assert_eq!(
            (final_message.input_tokens, final_message.output_tokens),
            (2 * usage().input_tokens, 2 * usage().output_tokens),
            "usage accumulates across both completion steps"
        );
        assert_eq!(
            said(&answer),
            [(Role::User, "hi"), (Role::Assistant, "answer")],
            "the prose reads in order with the tool entries between"
        );

        harness.stop().await;
    }

    #[tokio::test]
    async fn bad_bytes_get_bad_frame_and_end_the_connection() {
        let mut harness = Harness::start(Script::Echo).await;
        let mut ws = harness.connect().await;

        ws.send(WsMessage::binary(vec![0x0a, 0xff, 0xff]))
            .await
            .expect("send");

        let frame = next_frame(&mut ws).await;
        assert_eq!(frame.request_id, 0, "no request id could be recovered");
        assert_eq!(failed(frame.msg.expect("a message")).code, "bad_frame");

        match next_message(&mut ws).await {
            Some(WsMessage::Close(_)) | None => {}
            other => panic!("expected the connection to close, got {other:?}"),
        }

        harness.stop().await;
    }

    #[tokio::test]
    async fn shutdown_closes_an_idle_connection() {
        let mut harness = Harness::start(Script::Echo).await;
        let mut ws = harness.connect().await;

        send(&mut ws, 1, say("", "hello")).await;
        turn(&mut ws, 1).await;

        harness.stop().await;

        match next_message(&mut ws).await {
            Some(WsMessage::Close(_)) | None => {}
            other => panic!("expected the connection to close, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn cancel_turn_on_a_live_chat_turn_ends_it_as_a_partial_reply() {
        let gate = Arc::new(tokio::sync::Notify::new());
        let chat_provider = ScriptedProvider::scripted_steps(vec![Step::Gated {
            before: vec![Ok(CompletionDelta::Text("working".to_owned()))],
            notify: Arc::clone(&gate),
            after: vec![Ok(CompletionDelta::Done {
                usage: usage(),
                stop: Stop::EndTurn,
            })],
        }]) as Arc<dyn Provider>;

        let mut harness = Harness::with_chat_provider(chat_provider, Registry::new(512)).await;
        let mut ws = harness.connect().await;

        send(&mut ws, 1, say("", "hello")).await;
        let accepted = next_frame(&mut ws).await;
        let session_id = match accepted.msg {
            Some(server_frame::Msg::MessageAccepted(m)) => m.session_id,
            other => panic!("expected MessageAccepted, got {other:?}"),
        };
        wait_for_messages(&harness, &session_id, 1).await;

        let mut cancel_ws = harness.connect().await;
        send(
            &mut cancel_ws,
            2,
            client_frame::Msg::CancelTurn(CancelTurn {
                session_id: session_id.clone(),
            }),
        )
        .await;
        let answer = next_frame(&mut cancel_ws).await;
        assert_eq!(answer.request_id, 2);
        match answer.msg {
            Some(server_frame::Msg::MessageAccepted(m)) => assert_eq!(m.session_id, session_id),
            other => panic!("expected MessageAccepted, got {other:?}"),
        }

        let mut text = String::new();
        let closing = loop {
            let frame = next_frame(&mut ws).await;
            assert_eq!(frame.request_id, 1);
            match frame.msg {
                Some(server_frame::Msg::Delta(delta)) => text.push_str(&delta.text),
                Some(closing) => break closing,
                None => panic!("a server frame with no message"),
            }
        };
        assert_eq!(text, "working");
        assert!(
            ended(closing).partial,
            "the cancelled turn lands as a partial reply, not an error"
        );

        let assistant = harness
            .logged_events()
            .into_iter()
            .find_map(|event| match event {
                session_event::Event::MessageAppended(m)
                    if m.session_id == session_id && m.role == Role::Assistant as i32 =>
                {
                    Some(m)
                }
                _ => None,
            })
            .expect("the partial reply landed durably");
        assert_eq!(assistant.content, "working");
        assert!(assistant.partial);

        harness.stop().await;
    }

    #[tokio::test]
    async fn compact_session_refuses_a_live_turn() {
        let gate = Arc::new(tokio::sync::Notify::new());
        let chat_provider = ScriptedProvider::scripted_steps(vec![Step::Gated {
            before: vec![Ok(CompletionDelta::Text("working".to_owned()))],
            notify: Arc::clone(&gate),
            after: vec![Ok(CompletionDelta::Done {
                usage: usage(),
                stop: Stop::EndTurn,
            })],
        }]) as Arc<dyn Provider>;

        let mut harness = Harness::with_chat_provider(chat_provider, Registry::new(512)).await;
        let mut ws = harness.connect().await;

        send(&mut ws, 1, say("", "hello")).await;
        let accepted = next_frame(&mut ws).await;
        let session_id = match accepted.msg {
            Some(server_frame::Msg::MessageAccepted(m)) => m.session_id,
            other => panic!("expected MessageAccepted, got {other:?}"),
        };
        wait_for_messages(&harness, &session_id, 1).await;

        let mut compact_ws = harness.connect().await;
        send(
            &mut compact_ws,
            2,
            client_frame::Msg::CompactSession(CompactSession {
                instructions: String::new(),
                session_id: session_id.clone(),
            }),
        )
        .await;
        let answer = next_frame(&mut compact_ws).await;
        assert_eq!(answer.request_id, 2);
        assert_eq!(failed(answer.msg.expect("a message")).code, "turn_running");

        gate.notify_one();
        loop {
            let frame = next_frame(&mut ws).await;
            if matches!(frame.msg, Some(server_frame::Msg::StreamEnd(_))) {
                break;
            }
        }

        harness.stop().await;
    }

    #[tokio::test]
    async fn compact_session_reports_when_everything_is_recent() {
        let mut harness = Harness::start(Script::Echo).await;
        let mut ws = harness.connect().await;

        send(&mut ws, 1, say("", "hello")).await;
        let (session_id, _, _closing) = turn(&mut ws, 1).await;

        send(
            &mut ws,
            2,
            client_frame::Msg::CompactSession(CompactSession {
                instructions: String::new(),
                session_id: session_id.clone(),
            }),
        )
        .await;
        let answer = next_frame(&mut ws).await;
        assert_eq!(answer.request_id, 2);
        assert_eq!(failed(answer.msg.unwrap()).code, "nothing_to_compact");
        harness.stop().await;
    }

    #[tokio::test]
    async fn create_session_uses_the_working_directory_and_agents_md() {
        let mut harness = Harness::start(Script::Echo).await;
        let mut ws = harness.connect().await;
        let root = tempfile::tempdir().expect("directory");
        std::fs::write(root.path().join("AGENTS.md"), "Use jj.\n").expect("agents");

        let created = create_session(
            &mut ws,
            1,
            SessionRole::Chat,
            "",
            &root.path().display().to_string(),
            "",
        )
        .await;
        let session_id = match created {
            server_frame::Msg::MessageAccepted(accepted) => accepted.session_id,
            other => panic!("expected MessageAccepted, got {other:?}"),
        };
        send(&mut ws, 2, say(&session_id, "hello")).await;
        let (served, reply, closing) = turn(&mut ws, 2).await;
        assert_eq!(served, session_id);
        assert_eq!(reply, "re: hello");
        assert!(!ended(closing).partial);

        let system = harness.provider.requests().pop().unwrap().system.unwrap();
        assert!(system.contains("Working directory: "), "{system}");
        assert!(system.contains("Use jj."), "{system}");
        assert!(system.starts_with(arc_core::SYSTEM_PROMPT.trim_end()));
        assert!(!system.contains("Project:"), "{system}");
        assert!(harness.logged_events().iter().any(|event| matches!(
            event,
            session_event::Event::SessionCreated(created)
                if created.session_id == session_id
                    && created.project.is_empty()
                    && created.working_directory == root.path().display().to_string()
        )));

        let sessions = list(&mut ws, 3).await;
        let summary = sessions
            .iter()
            .find(|s| s.id == session_id)
            .expect("the session is listed");
        assert_eq!(summary.role, SessionRole::Chat as i32);
        assert_eq!(summary.source, Source::User as i32);

        harness.stop().await;
    }

    #[tokio::test]
    async fn create_session_rejects_projects_and_non_chat_roles() {
        let mut harness = Harness::start(Script::Echo).await;
        let mut ws = harness.connect().await;

        let project = create_session(&mut ws, 1, SessionRole::Chat, "arc", "", "").await;
        assert_eq!(failed(project).code, "unsupported");

        let role = create_session(&mut ws, 2, SessionRole::Executor, "", "", "").await;
        assert_eq!(failed(role).code, "unsupported_role");

        harness.stop().await;
    }

    #[tokio::test]
    async fn create_chat_session_rejects_unknown_choice_and_accepts_a_turn() {
        let mut harness = Harness::start(Script::Echo).await;
        let mut ws = harness.connect().await;

        let response = create_session(&mut ws, 1, SessionRole::Chat, "", "", "unconfigured").await;
        assert_eq!(failed(response).code, "unknown_choice");

        let created = create_session(&mut ws, 2, SessionRole::Chat, "", "", "").await;
        let id = match created {
            server_frame::Msg::MessageAccepted(accepted) => accepted.session_id,
            other => panic!("expected session id, got {other:?}"),
        };
        send(&mut ws, 3, say(&id, "hello")).await;
        let (served, reply, _) = turn(&mut ws, 3).await;
        assert_eq!(served, id);
        assert_eq!(reply, "re: hello");

        harness.stop().await;
    }

    #[tokio::test]
    async fn historical_code_session_cannot_resume() {
        let id = "historical-code";
        let event = Event {
            seq: 0,
            ts: None,
            source: Source::User as i32,
            payload: Some(event::Payload::Session(arc_proto::v1::SessionEvent {
                event: Some(session_event::Event::SessionCreated(SessionCreated {
                    session_id: id.to_owned(),
                    role: arc_core::provider::LEGACY_DIRECT_ROLE,
                    provider: "mock".to_owned(),
                    model: "test-model".to_owned(),
                    ..Default::default()
                })),
            })),
        };
        let mut harness =
            Harness::with_seed_for_test(Script::Echo, Registry::new(512), vec![event]).await;
        let mut ws = harness.connect().await;
        let sessions = list(&mut ws, 1).await;
        assert_eq!(sessions[0].role, arc_core::provider::LEGACY_DIRECT_ROLE);
        assert_eq!(sessions[0].model, "test-model");

        send(&mut ws, 2, say(id, "continue")).await;
        let reply = next_frame(&mut ws).await;
        assert_eq!(failed(reply.msg.expect("error")).code, "historical_session");
        assert!(harness.provider.requests().is_empty());
        harness.stop().await;
    }

    #[tokio::test]
    async fn the_model_menu_lists_and_a_selection_answers_with_the_new_pick() {
        let provider = MockProvider::new(Script::Echo);
        let provider_dyn = Arc::clone(&provider) as Arc<dyn Provider>;
        let mut harness = Harness::with_menu(
            vec![
                ("astra", "gpt-6-astra", Arc::clone(&provider_dyn)),
                ("sol", "gpt-6-sol", provider_dyn),
            ],
            Registry::new(512),
        )
        .await;
        let mut ws = harness.connect().await;

        send(&mut ws, 1, client_frame::Msg::ListModels(ListModels {})).await;
        let frame = next_frame(&mut ws).await;
        let listed = match frame.msg {
            Some(server_frame::Msg::ModelList(list)) => list.choices,
            other => panic!("expected ModelList, got {other:?}"),
        };
        assert_eq!(listed.len(), 2, "{listed:?}");
        assert!(listed.iter().all(|c| c.role == SessionRole::Chat as i32));
        assert_eq!(listed[0].name, "astra");
        assert!(listed[0].selected, "the first choice is the pick");
        assert_eq!(listed[1].name, "sol");
        assert!(!listed[1].selected);

        send(
            &mut ws,
            2,
            client_frame::Msg::SelectModel(SelectModel {
                role: SessionRole::Chat as i32,
                choice: "nope".to_owned(),
            }),
        )
        .await;
        let frame = next_frame(&mut ws).await;
        match frame.msg {
            Some(server_frame::Msg::Error(error)) => assert_eq!(error.code, "unknown_choice"),
            other => panic!("expected Error, got {other:?}"),
        }

        send(
            &mut ws,
            3,
            client_frame::Msg::SelectModel(SelectModel {
                role: SessionRole::Chat as i32,
                choice: "sol".to_owned(),
            }),
        )
        .await;
        let frame = next_frame(&mut ws).await;
        match frame.msg {
            Some(server_frame::Msg::ModelList(list)) => {
                assert_eq!(list.choices.len(), 2);
                assert!(list.choices.iter().any(|c| c.name == "sol" && c.selected));
            }
            other => panic!("expected ModelList, got {other:?}"),
        }

        let created = create_session(&mut ws, 4, SessionRole::Chat, "", "", "").await;
        let session_id = match created {
            server_frame::Msg::MessageAccepted(accepted) => accepted.session_id,
            other => panic!("expected MessageAccepted, got {other:?}"),
        };
        send(&mut ws, 5, say(&session_id, "hello")).await;
        let (_, reply, _) = turn(&mut ws, 5).await;
        assert_eq!(reply, "re: hello");
        assert_eq!(provider.requests().pop().unwrap().model, "gpt-6-sol");

        send(
            &mut ws,
            6,
            client_frame::Msg::SetSessionModel(arc_proto::v1::SetSessionModel {
                session_id: session_id.clone(),
                choice: "astra".into(),
                thinking: "high".into(),
            }),
        )
        .await;
        let Some(server_frame::Msg::SessionStatus(status)) = next_frame(&mut ws).await.msg else {
            panic!("expected updated status");
        };
        assert_eq!(status.model, "gpt-6-astra");
        assert_eq!(status.effective_thinking, "high");
        send(&mut ws, 7, say(&session_id, "continue")).await;
        turn(&mut ws, 7).await;
        let request = provider.requests().pop().unwrap();
        assert_eq!(request.model, "gpt-6-astra");
        assert_eq!(request.thinking, Thinking::High);
        assert_eq!(request.messages.len(), 3);
        send(&mut ws, 8, say("", "new")).await;
        turn(&mut ws, 8).await;
        assert_eq!(provider.requests().pop().unwrap().model, "gpt-6-astra");

        harness.stop().await;
    }

    async fn subscribe(ws: &mut Client, request_id: u64) {
        send(ws, request_id, client_frame::Msg::Subscribe(Subscribe {})).await;
    }

    fn counted_text(deltas: usize) -> String {
        (0..deltas).fold(String::new(), |mut text, index| {
            let _ = std::fmt::Write::write_fmt(&mut text, format_args!("{index} "));
            text
        })
    }

    async fn closes(ws: &mut Client) {
        loop {
            let next = tokio::time::timeout(PATIENCE, ws.next())
                .await
                .expect("the connection closes within PATIENCE");
            match next {
                None | Some(Ok(WsMessage::Close(_)) | Err(_)) => return,
                Some(Ok(WsMessage::Ping(_) | WsMessage::Pong(_) | WsMessage::Frame(_))) => {}
                Some(Ok(WsMessage::Binary(bytes))) => panic!(
                    "a lagged subscriber was sent a frame instead of a close: {:?}",
                    ServerFrame::decode(bytes)
                ),
                Some(Ok(WsMessage::Text(text))) => {
                    panic!("a lagged subscriber was sent text instead of a close: {text}")
                }
            }
        }
    }

    #[tokio::test]
    async fn a_subscribed_connection_is_pushed_session_activity_and_appended_notifications() {
        let gate = Arc::new(tokio::sync::Notify::new());
        let chat_provider = ScriptedProvider::scripted_steps(vec![Step::Gated {
            before: vec![Ok(CompletionDelta::Text("done".to_owned()))],
            notify: Arc::clone(&gate),
            after: vec![Ok(CompletionDelta::Done {
                usage: usage(),
                stop: Stop::EndTurn,
            })],
        }]) as Arc<dyn Provider>;
        let mut harness = Harness::with_chat_provider(chat_provider, Registry::new(512)).await;

        let mut subscriber = harness.connect().await;
        subscribe(&mut subscriber, 9).await;

        let mut ws = harness.connect().await;
        send(&mut ws, 1, say("", "hello")).await;
        let accepted = next_frame(&mut ws).await;
        let session_id = match accepted.msg {
            Some(server_frame::Msg::MessageAccepted(m)) => m.session_id,
            other => panic!("expected MessageAccepted, got {other:?}"),
        };
        gate.notify_one();
        loop {
            if matches!(
                next_frame(&mut ws).await.msg,
                Some(server_frame::Msg::StreamEnd(_))
            ) {
                break;
            }
        }

        let mut saw_running = false;
        let mut saw_idle = false;
        let mut saw_append = false;
        for _ in 0..20 {
            if saw_running && saw_idle && saw_append {
                break;
            }
            let frame = next_frame(&mut subscriber).await;
            assert_eq!(
                frame.request_id, 9,
                "pushes carry the subscribe's request id"
            );
            match frame.msg.expect("a message") {
                server_frame::Msg::Notification(Notification {
                    event: Some(notification::Event::SessionActivity(activity)),
                }) if activity.session_id == session_id => {
                    if activity.running {
                        saw_running = true;
                    } else {
                        saw_idle = true;
                    }
                }
                server_frame::Msg::Notification(Notification {
                    event: Some(notification::Event::SessionAppended(appended)),
                }) if appended.session_id == session_id => saw_append = true,
                server_frame::Msg::Notification(_) => {}
                other => panic!("expected a Notification, got {other:?}"),
            }
        }
        assert!(saw_running, "the session reported its turn starting");
        assert!(saw_idle, "the session reported its turn ending");
        assert!(saw_append, "a durable append was pushed");

        harness.stop().await;
    }

    #[tokio::test]
    async fn a_lagged_subscriber_loses_its_connection_and_recovers_from_history() {
        let gate = Arc::new(tokio::sync::Notify::new());
        let chat_provider = ScriptedProvider::scripted_steps(vec![
            Step::Gated {
                before: vec![Ok(CompletionDelta::Text("part one ".to_owned()))],
                notify: Arc::clone(&gate),
                after: vec![
                    Ok(CompletionDelta::Text("part two".to_owned())),
                    Ok(CompletionDelta::Done {
                        usage: usage(),
                        stop: Stop::EndTurn,
                    }),
                ],
            },
            Step::Immediate(done_reply("noted")),
        ]) as Arc<dyn Provider>;
        let mut harness = Harness::with_chat_provider(chat_provider, Registry::new(512)).await;

        let mut ws = harness.connect().await;
        subscribe(&mut ws, 9).await;
        send(&mut ws, 2, say("", "hello")).await;
        let accepted = next_frame(&mut ws).await;
        assert!(matches!(
            accepted.msg,
            Some(server_frame::Msg::MessageAccepted(_))
        ));
        let first = next_frame(&mut ws).await;
        assert!(matches!(first.msg, Some(server_frame::Msg::Delta(_))));

        // inside forward, so its subscription is not polled: push past capacity
        for index in 0..NOTIFICATION_BUFFER + 64 {
            let _ = harness.notifier.send(Notification {
                event: Some(notification::Event::SessionActivity(SessionActivity {
                    session_id: format!("elsewhere-{index}"),
                    running: true,
                })),
            });
        }
        // the last notification it loses is a real append from another turn
        let mut other = harness.connect().await;
        send(&mut other, 3, say("", "hello")).await;
        let (lost_session, answer, _) = turn(&mut other, 3).await;
        assert_eq!(answer, "noted");

        gate.notify_one();
        let second = next_frame(&mut ws).await;
        match second.msg {
            Some(server_frame::Msg::Delta(delta)) => assert_eq!(delta.text, "part two"),
            other => panic!("expected the second delta, got {other:?}"),
        }
        let end = next_frame(&mut ws).await;
        assert!(matches!(end.msg, Some(server_frame::Msg::StreamEnd(_))));

        closes(&mut ws).await;

        // recovery is the reconnect's snapshot, with no further append
        let mut fresh = harness.connect().await;
        let history = history(&mut fresh, 4, &lost_session).await;
        assert!(
            said(&history).contains(&(Role::Assistant, "noted")),
            "the append whose notification was lost is in history: {:?}",
            said(&history)
        );

        harness.stop().await;
    }

    #[tokio::test]
    async fn a_reading_client_gets_a_whole_burst_and_its_stream_end() {
        const DELTAS: usize = NOTIFICATION_BUFFER;

        let mut script: Vec<_> = (0..DELTAS)
            .map(|index| Ok(CompletionDelta::Text(format!("{index} "))))
            .collect();
        script.push(Ok(CompletionDelta::Done {
            usage: usage(),
            stop: Stop::EndTurn,
        }));
        let chat_provider =
            ScriptedProvider::scripted_steps(vec![Step::Immediate(script)]) as Arc<dyn Provider>;
        let mut harness = Harness::with_chat_provider(chat_provider, Registry::new(512)).await;

        let mut ws = harness.connect().await;
        send(&mut ws, 1, say("", "burst")).await;
        let (session_id, text, closing) = turn(&mut ws, 1).await;

        let expected = counted_text(DELTAS);
        assert_eq!(text, expected, "a reading client keeps up with a burst");
        assert!(!ended(closing).partial);

        let history = history(&mut ws, 2, &session_id).await;
        assert_eq!(
            said(&history),
            [(Role::User, "burst"), (Role::Assistant, expected.as_str())]
        );

        harness.stop().await;
    }

    #[tokio::test]
    async fn a_notification_never_interleaves_a_streaming_turns_frames() {
        let gate = Arc::new(tokio::sync::Notify::new());
        let chat_provider = ScriptedProvider::scripted_steps(vec![Step::Gated {
            before: vec![Ok(CompletionDelta::Text("part one ".to_owned()))],
            notify: Arc::clone(&gate),
            after: vec![
                Ok(CompletionDelta::Text("part two".to_owned())),
                Ok(CompletionDelta::Done {
                    usage: usage(),
                    stop: Stop::EndTurn,
                }),
            ],
        }]) as Arc<dyn Provider>;
        let mut harness = Harness::with_chat_provider(chat_provider, Registry::new(512)).await;
        let mut ws = harness.connect().await;
        subscribe(&mut ws, 9).await;

        send(&mut ws, 2, say("", "hello")).await;
        let accepted = next_frame(&mut ws).await;
        assert_eq!(accepted.request_id, 2);
        assert!(matches!(
            accepted.msg,
            Some(server_frame::Msg::MessageAccepted(_))
        ));
        let first_delta = next_frame(&mut ws).await;
        assert_eq!(first_delta.request_id, 2);
        match &first_delta.msg {
            Some(server_frame::Msg::Delta(delta)) => assert_eq!(delta.text, "part one "),
            other => panic!("expected the first delta, got {other:?}"),
        }

        let notification = Notification {
            event: Some(notification::Event::SessionActivity(SessionActivity {
                session_id: "elsewhere".to_owned(),
                running: true,
            })),
        };
        let _ = harness.notifier.send(notification.clone());

        gate.notify_one();

        let second_delta = next_frame(&mut ws).await;
        assert_eq!(second_delta.request_id, 2, "no push interleaves mid-turn");
        match &second_delta.msg {
            Some(server_frame::Msg::Delta(delta)) => assert_eq!(delta.text, "part two"),
            other => panic!("expected the second delta, got {other:?}"),
        }
        let end = next_frame(&mut ws).await;
        assert_eq!(end.request_id, 2, "no push interleaves mid-turn");
        assert!(matches!(end.msg, Some(server_frame::Msg::StreamEnd(_))));

        loop {
            let pushed = next_frame(&mut ws).await;
            assert_eq!(pushed.request_id, 9);
            let Some(server_frame::Msg::Notification(push)) = pushed.msg else {
                panic!("expected a deferred notification");
            };
            if push == notification {
                break;
            }
        }

        harness.stop().await;
    }
}
