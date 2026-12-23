use std::time::Duration;

use arc_core::session::{EngineEvent, Error as SessionError, Inbound, Reply, Runner};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use super::{Shared, TurnEvent, notify_session_activity, runner_for};

pub(super) const EVENT_BUFFER: usize = 64;
// Let healthy forwarders drain finite bursts before detaching.
const DISPLAY_GRACE: Duration = Duration::from_millis(10);

pub(super) struct Task {
    pub(super) session_id: String,
    pub(super) inbound: Inbound,
    pub(super) attached: Option<mpsc::Sender<TurnEvent>>,
}

enum TurnOutcome {
    Success(Reply),
    Failed(SessionError),
}

pub(super) async fn run_task(
    shared: Shared,
    mut runner: Runner,
    task: Task,
    mut inbox_rx: mpsc::UnboundedReceiver<Inbound>,
) {
    let Task {
        session_id,
        mut inbound,
        mut attached,
    } = task;

    loop {
        let outcome = run_turn(&shared, &runner, &session_id, &inbound, &mut attached).await;
        let reply = match outcome {
            TurnOutcome::Success(reply) => reply,
            TurnOutcome::Failed(error) => {
                finish_now(&shared, &mut inbox_rx, &session_id);
                end_attached(&mut attached, &session_id, Some(Err(error))).await;
                return;
            }
        };

        if shared.auto_title && !reply.partial {
            let engine = shared.engine.clone();
            let model = runner.clone();
            let completed = reply.clone();
            let handle = tokio::spawn(async move {
                if let Err(error) = engine.title_first_exchange(&model, &completed).await {
                    warn!(%error, "could not save conversation title");
                }
            });
            shared.handles.lock().expect("handles").push(handle);
        }
        let next = next_inbound(&shared, &mut inbox_rx, &session_id);
        let done = next.is_none();
        if let Some(next_inbound) = next {
            match runner_for(&shared, &session_id) {
                Ok(next_runner) => {
                    runner = next_runner;
                    inbound = next_inbound;
                }
                Err(error) => {
                    warn!(%session_id, %error, "the next turn cannot use the pinned model");
                    finish_now(&shared, &mut inbox_rx, &session_id);
                    end_attached(&mut attached, &session_id, Some(Err(error))).await;
                    return;
                }
            }
        }
        end_attached(&mut attached, &session_id, Some(Ok(reply))).await;
        if done {
            return;
        }
    }
}

fn next_inbound(
    shared: &Shared,
    inbox_rx: &mut mpsc::UnboundedReceiver<Inbound>,
    session_id: &str,
) -> Option<Inbound> {
    let mut live = shared.live.lock().expect("live");
    if let Ok(inbound) = inbox_rx.try_recv() {
        Some(inbound)
    } else {
        live.remove(session_id);
        notify_session_activity(shared, session_id, false);
        None
    }
}

fn finish_now(shared: &Shared, inbox_rx: &mut mpsc::UnboundedReceiver<Inbound>, session_id: &str) {
    let mut live = shared.live.lock().expect("live");
    live.remove(session_id);
    notify_session_activity(shared, session_id, false);
    drop(live);
    let mut dropped = 0_usize;
    while inbox_rx.try_recv().is_ok() {
        dropped += 1;
    }
    if dropped > 0 {
        warn!(
            session_id,
            dropped, "dropping queued messages as the session's task ends"
        );
    }
}

async fn end_attached(
    attached: &mut Option<mpsc::Sender<TurnEvent>>,
    session_id: &str,
    ended: Option<Result<Reply, SessionError>>,
) {
    let Some(events) = attached.take() else {
        return;
    };
    if let Some(ended) = ended {
        let _ = deliver(&events, session_id, TurnEvent::Ended(ended)).await;
    }
}

async fn run_turn(
    shared: &Shared,
    runner: &Runner,
    session_id: &str,
    inbound: &Inbound,
    attached: &mut Option<mpsc::Sender<TurnEvent>>,
) -> TurnOutcome {
    let (events, mut rx) = mpsc::channel(EVENT_BUFFER);
    let send = shared.engine.send_message_from_with_attachments(
        runner,
        Some(session_id),
        &inbound.content,
        inbound.source,
        inbound.attachments.clone(),
        events,
    );
    tokio::pin!(send);

    loop {
        tokio::select! {
            result = &mut send => {
                while let Ok(event) = rx.try_recv() {
                    forward_event(event, session_id, attached).await;
                }
                return match result {
                    Ok(reply) => {
                        info!(
                            session_id = %session_id,
                            input_tokens = reply.usage.map_or(0, |usage| usage.input_tokens),
                            output_tokens = reply.usage.map_or(0, |usage| usage.output_tokens),
                            "turn completed"
                        );
                        TurnOutcome::Success(reply)
                    }
                    Err(error) => {
                        warn!(session_id = %session_id, %error, "turn failed");
                        TurnOutcome::Failed(error)
                    }
                };
            }
            event = rx.recv() => {
                let Some(event) = event else { continue };
                forward_event(event, session_id, attached).await;
            }
        }
    }
}

async fn forward_event(
    event: EngineEvent,
    session_id: &str,
    attached: &mut Option<mpsc::Sender<TurnEvent>>,
) {
    match &event {
        EngineEvent::Accepted { .. }
        | EngineEvent::Delta(_)
        | EngineEvent::Reasoning(_)
        | EngineEvent::ToolCallStarted { .. }
        | EngineEvent::ToolCallEnded { .. } => {}
        #[allow(unreachable_patterns)]
        _ => return,
    }
    debug!(session_id, ?event, "turn event");
    let Some(events) = attached.clone() else {
        return;
    };
    if !deliver(&events, session_id, TurnEvent::Engine(event)).await {
        *attached = None;
    }
}

async fn deliver(events: &mpsc::Sender<TurnEvent>, session_id: &str, event: TurnEvent) -> bool {
    match events.try_send(event) {
        Ok(()) => true,
        Err(mpsc::error::TrySendError::Closed(_)) => {
            info!(session_id, "the connection watching this turn went away");
            false
        }
        Err(mpsc::error::TrySendError::Full(returned)) => {
            match tokio::time::timeout(DISPLAY_GRACE, events.send(returned)).await {
                Ok(Ok(())) => true,
                Ok(Err(_)) => {
                    info!(session_id, "the connection watching this turn went away");
                    false
                }
                Err(_) => {
                    warn!(
                        session_id,
                        "a connection fell behind its turn; detaching it so the turn keeps running"
                    );
                    false
                }
            }
        }
    }
}
