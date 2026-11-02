use std::sync::Arc;
use std::time::Duration;

use arc_core::footprint::{self, Mark};
use arc_core::provider::Usage;
use arc_core::runtime::View;
use arc_core::session::{
    DispatchedJob, EngineEvent, Error as SessionError, Inbound, Reply, Runner,
};
use arc_proto::v1::{
    Budget, ImageAttachment, Notification, ReasoningDelta, Source, job_info, notification,
};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tracing::{debug, info, warn};

use super::handback::{
    handback_cancelled, handback_clean, handback_failed, handback_over_budget, handback_user_reply,
};
use super::status::notify_job_changed;
use super::{
    Shared, TurnEvent, bound_root, notify_session_activity, route_cancels, route_continues,
    runner_for, spawn_dispatched,
};

pub(super) const EVENT_BUFFER: usize = 64;
const JOB_SILENCE_TIMEOUT: Duration = Duration::from_secs(600);
// Let healthy forwarders drain finite bursts before detaching.
const DISPLAY_GRACE: Duration = Duration::from_millis(10);

pub(super) struct Task {
    pub(super) job: DispatchedJob,
    pub(super) dispatched: bool,
    pub(super) source: Source,
    pub(super) attachments: Vec<ImageAttachment>,
    pub(super) attached: Option<mpsc::Sender<TurnEvent>>,
    pub(super) spent_tokens: u64,
}

struct Channels<'a> {
    inbox: &'a mut mpsc::UnboundedReceiver<Inbound>,
    drop_rx: &'a mut mpsc::UnboundedReceiver<()>,
    cancel: &'a mut watch::Receiver<bool>,
    attached: &'a mut Option<mpsc::Sender<TurnEvent>>,
}

#[derive(Clone, Copy)]
enum EndReason {
    Failed,
    Cancelled,
}

pub(super) async fn run_task(
    shared: Shared,
    view: Arc<View>,
    runner: Runner,
    task: Task,
    mut inbox_rx: mpsc::UnboundedReceiver<Inbound>,
    mut cancel_rx: watch::Receiver<bool>,
    mut drop_rx: mpsc::UnboundedReceiver<()>,
) {
    let Task {
        job,
        dispatched,
        source,
        attachments,
        mut attached,
        mut spent_tokens,
    } = task;
    let session_id = job.session_id.clone();
    let start = Instant::now();
    let mut inbound = Inbound {
        content: job.brief.clone(),
        source,
        attachments,
    };
    let mut view = view;
    let mut runner = runner;
    let mut first = true;

    loop {
        let mark = if dispatched {
            footprint_mark(&shared, &view, &job).await
        } else {
            None
        };
        let outcome = {
            let mut channels = Channels {
                inbox: &mut inbox_rx,
                drop_rx: &mut drop_rx,
                cancel: &mut cancel_rx,
                attached: &mut attached,
            };
            run_turn(
                &shared,
                &view,
                &runner,
                &session_id,
                &inbound,
                dispatched,
                &mut channels,
            )
            .await
        };
        let mut reply = match outcome {
            TurnOutcome::Success(reply) => reply,
            TurnOutcome::Stopped(reason, error) => {
                end_task(&shared, &job, dispatched, &mut inbox_rx, start, reason);
                end_attached(&mut attached, &session_id, error.map(Err)).await;
                return;
            }
        };

        spent_tokens += usage_tokens(reply.usage);
        if dispatched {
            if let Some(info) = shared.statuses.record_tokens(&session_id, spent_tokens) {
                notify_job_changed(shared.notifier.as_ref(), &shared.engine, info);
            }
        }
        reply.jobs.clear();
        reply.continues.clear();
        reply.cancels.clear();

        drain_dropped(&mut drop_rx, &mut inbox_rx, &shared, &session_id);
        let cancelled = *cancel_rx.borrow();
        // before any stop is acted on: the turn that crossed a budget still
        // reports what it did
        if dispatched {
            let footprint = footprint_since(&shared, &view, &job, mark, reply.seq).await;
            if !first && inbound.source == Source::User {
                handback_user_reply(&shared, &job, footprint.as_deref());
            } else {
                handback_clean(&shared, &job, footprint.as_deref());
            }
        }
        let breach = if dispatched && !cancelled {
            budget_breach(job.budget.as_ref(), spent_tokens, start.elapsed())
        } else {
            None
        };
        let next = if cancelled || breach.is_some() {
            None
        } else {
            next_inbound(&shared, &mut inbox_rx, &session_id)
        };
        end_attached(&mut attached, &session_id, Some(Ok(reply))).await;

        if cancelled {
            end_task(
                &shared,
                &job,
                dispatched,
                &mut inbox_rx,
                start,
                EndReason::Cancelled,
            );
            return;
        }
        if let Some(breach) = breach {
            warn_over_budget(&session_id, &breach);
            finish_now(&shared, &mut inbox_rx, &session_id);
            if let Some(info) =
                shared
                    .statuses
                    .finish(&session_id, job_info::State::OverBudget, start.elapsed())
            {
                notify_job_changed(shared.notifier.as_ref(), &shared.engine, info);
            }
            handback_over_budget(&shared, &job, &breach);
            return;
        }

        let Some(next) = next else {
            break;
        };
        if dispatched {
            if let Some(info) = shared.statuses.record_steer_consumed(&session_id) {
                notify_job_changed(shared.notifier.as_ref(), &shared.engine, info);
            }
        }
        // a queued turn begins from one snapshot: the view and its runner together
        let fresh = shared.engine.runtime();
        let identity = if next.source == Source::User || !dispatched {
            shared.identity.as_deref()
        } else {
            None
        };
        match runner_for(&shared, &fresh, &session_id, identity) {
            Ok(next_runner) => {
                view = fresh;
                runner = next_runner;
            }
            Err(error) => {
                warn!(%session_id, %error, "the next turn cannot use the pinned model");
                end_task(
                    &shared,
                    &job,
                    dispatched,
                    &mut inbox_rx,
                    start,
                    EndReason::Failed,
                );
                end_attached(&mut attached, &session_id, Some(Err(error))).await;
                return;
            }
        }
        inbound = next;
        first = false;
    }

    if dispatched {
        if let Some(info) =
            shared
                .statuses
                .finish(&session_id, job_info::State::Finished, start.elapsed())
        {
            notify_job_changed(shared.notifier.as_ref(), &shared.engine, info);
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

async fn end_attached(
    attached: &mut Option<mpsc::Sender<TurnEvent>>,
    session_id: &str,
    ended: Option<Result<Reply, SessionError>>,
) {
    let Some(events) = attached.take() else {
        return;
    };
    if let Some(ended) = ended {
        deliver(&events, session_id, TurnEvent::Ended(ended)).await;
    }
}

async fn footprint_mark(shared: &Shared, view: &View, job: &DispatchedJob) -> Option<Mark> {
    let project = view.projects.get(&job.project)?;
    let root = bound_root(shared, view, &job.session_id, &job.project)?;
    footprint::mark(&root, &project.command_prefix).await
}

async fn footprint_since(
    shared: &Shared,
    view: &View,
    job: &DispatchedJob,
    mark: Option<Mark>,
    reply_seq: u64,
) -> Option<String> {
    let observation = match (view.projects.get(&job.project), mark) {
        (Some(project), Some(mark)) => {
            match bound_root(shared, view, &job.session_id, &job.project) {
                Some(root) => footprint::since(&mark, &root, &project.command_prefix).await,
                None => None,
            }
        }
        _ => None,
    };
    let confirmed = shared
        .engine
        .changed_paths_for_reply(&job.session_id, reply_seq)
        .map_err(|error| tracing::warn!(%error, "could not read confirmed file operations"))
        .ok()
        .flatten();
    Some(footprint::report(
        confirmed.as_deref(),
        observation.as_deref(),
    ))
}

fn end_task(
    shared: &Shared,
    job: &DispatchedJob,
    dispatched: bool,
    inbox_rx: &mut mpsc::UnboundedReceiver<Inbound>,
    start: Instant,
    reason: EndReason,
) {
    finish_now(shared, inbox_rx, &job.session_id);
    if !dispatched {
        return;
    }
    if let Some(info) =
        shared
            .statuses
            .finish(&job.session_id, job_info::State::Failed, start.elapsed())
    {
        notify_job_changed(shared.notifier.as_ref(), &shared.engine, info);
    }
    match reason {
        EndReason::Failed => handback_failed(shared, job),
        EndReason::Cancelled => handback_cancelled(shared, job),
    }
}

enum TurnOutcome {
    Success(Reply),
    Stopped(EndReason, Option<SessionError>),
}

fn usage_tokens(usage: Option<Usage>) -> u64 {
    usage.map_or(0, |usage| {
        u64::from(usage.input_tokens) + u64::from(usage.output_tokens)
    })
}

pub(super) enum BudgetBreach {
    Tokens { spent: u64, allowed: u64 },
    WallClock { elapsed: u64, allowed: u64 },
}

fn budget_breach(
    budget: Option<&Budget>,
    spent_tokens: u64,
    elapsed: Duration,
) -> Option<BudgetBreach> {
    let budget = budget?;
    if budget.total_tokens > 0 && spent_tokens >= budget.total_tokens {
        return Some(BudgetBreach::Tokens {
            spent: spent_tokens,
            allowed: budget.total_tokens,
        });
    }
    if budget.wall_clock_seconds > 0 && elapsed.as_secs() >= u64::from(budget.wall_clock_seconds) {
        return Some(BudgetBreach::WallClock {
            elapsed: elapsed.as_secs(),
            allowed: u64::from(budget.wall_clock_seconds),
        });
    }
    None
}

fn warn_over_budget(session_id: &str, breach: &BudgetBreach) {
    match breach {
        BudgetBreach::Tokens { spent, allowed } => warn!(
            session_id,
            spent, allowed, "job over its token budget; stopping at the next turn boundary"
        ),
        BudgetBreach::WallClock { elapsed, allowed } => warn!(
            session_id,
            elapsed, allowed, "job over its wall-clock budget; stopping at the next turn boundary"
        ),
    }
}

fn track_tool_calls(event: &EngineEvent, pending_tool_calls: &mut u32) {
    match event {
        EngineEvent::ToolCallStarted { .. } => *pending_tool_calls += 1,
        EngineEvent::ToolCallEnded { .. } => {
            *pending_tool_calls -= 1;
        }
        _ => {}
    }
}

fn handle_job_event(event: &EngineEvent, shared: &Shared, session_id: &str) {
    match event {
        EngineEvent::ToolCallStarted {
            name,
            arguments_json,
            ..
        } => {
            if let Some(info) = shared
                .statuses
                .record_tool_step(session_id, name, arguments_json)
            {
                notify_job_changed(shared.notifier.as_ref(), &shared.engine, info);
            }
        }
        // no socket initiated this turn, so the broadcast is the only path
        // a watching client has to the model's thinking
        EngineEvent::Reasoning(text) => {
            shared.statuses.touch_engine(session_id);
            if let Some(notifier) = shared.notifier.as_ref() {
                let _ = notifier.send(Notification {
                    event: Some(notification::Event::JobReasoning(ReasoningDelta {
                        session_id: session_id.to_owned(),
                        text: text.clone(),
                    })),
                });
            }
        }
        _ => shared.statuses.touch_engine(session_id),
    }
}

async fn handle_event(
    event: EngineEvent,
    shared: &Shared,
    session_id: &str,
    dispatched: bool,
    pending_tool_calls: &mut u32,
    deadline: &mut Instant,
    attached: &mut Option<mpsc::Sender<TurnEvent>>,
) {
    if let EngineEvent::JobsReady {
        jobs,
        continues,
        cancels,
    } = event
    {
        spawn_dispatched(shared, jobs);
        route_continues(shared, continues);
        route_cancels(shared, cancels);
        return;
    }
    track_tool_calls(&event, pending_tool_calls);
    if dispatched {
        handle_job_event(&event, shared, session_id);
    }
    debug!(session_id, ?event, "turn event");
    *deadline = Instant::now() + JOB_SILENCE_TIMEOUT;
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

async fn run_turn(
    shared: &Shared,
    view: &Arc<View>,
    runner: &Runner,
    session_id: &str,
    inbound: &Inbound,
    dispatched: bool,
    channels: &mut Channels<'_>,
) -> TurnOutcome {
    let (events, mut rx) = mpsc::channel(EVENT_BUFFER);
    let send = shared.engine.send_message_from_with_attachments_in(
        Arc::clone(view),
        runner,
        Some(session_id),
        &inbound.content,
        inbound.source,
        inbound.attachments.clone(),
        events,
    );
    tokio::pin!(send);

    let mut deadline = Instant::now() + JOB_SILENCE_TIMEOUT;
    let mut pending_tool_calls: u32 = 0;
    let mut cancel_live = true;
    let mut drop_live = true;

    loop {
        tokio::select! {
            result = &mut send => {
                while let Ok(event) = rx.try_recv() {
                    handle_event(event, shared, session_id, dispatched, &mut pending_tool_calls, &mut deadline, channels.attached).await;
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
                        TurnOutcome::Stopped(EndReason::Failed, Some(error))
                    }
                };
            }
            event = rx.recv() => {
                let Some(event) = event else { continue };
                handle_event(event, shared, session_id, dispatched, &mut pending_tool_calls, &mut deadline, channels.attached).await;
            }
            () = tokio::time::sleep_until(deadline), if dispatched && pending_tool_calls == 0 => {
                warn!(
                    session_id = %session_id,
                    timeout_secs = JOB_SILENCE_TIMEOUT.as_secs(),
                    "job turn silent past the timeout; failing it"
                );
                return TurnOutcome::Stopped(EndReason::Failed, None);
            }
            changed = channels.cancel.changed(), if cancel_live => match changed {
                Ok(()) => {
                    info!(session_id = %session_id, "turn cancelled by the user");
                    return TurnOutcome::Stopped(EndReason::Cancelled, Some(SessionError::Cancelled));
                }
                Err(_) => cancel_live = false,
            },
            dropped = channels.drop_rx.recv(), if drop_live => match dropped {
                Some(()) => drop_queued(channels.inbox, shared, session_id),
                None => drop_live = false,
            },
        }
    }
}

fn drop_queued(inbox_rx: &mut mpsc::UnboundedReceiver<Inbound>, shared: &Shared, session_id: &str) {
    let mut dropped = 0_usize;
    while inbox_rx.try_recv().is_ok() {
        dropped += 1;
    }
    if dropped > 0 {
        warn!(session_id, dropped, "dropping queued messages on request");
    }
    if let Some(info) = shared.statuses.drop_queued(session_id) {
        notify_job_changed(shared.notifier.as_ref(), &shared.engine, info);
    }
}

fn drain_dropped(
    drop_rx: &mut mpsc::UnboundedReceiver<()>,
    inbox_rx: &mut mpsc::UnboundedReceiver<Inbound>,
    shared: &Shared,
    session_id: &str,
) {
    let mut requested = false;
    while drop_rx.try_recv().is_ok() {
        requested = true;
    }
    if requested {
        drop_queued(inbox_rx, shared, session_id);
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
    shared.statuses.drop_queued(session_id);
    if dropped > 0 {
        warn!(
            session_id,
            dropped, "dropping queued messages as the session's task ends"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use arc_core::log::Log;
    use arc_core::projection::Projection;
    use arc_core::provider::{CompletionDelta, Error as ProviderError, Stop};
    use arc_core::session::{Engine, ProjectSpec};
    use arc_core::store::Store;
    use arc_core::testkit::{ScriptedProvider, Step, call, done_reply, runner, tool_stop, usage};
    use arc_core::tool::Registry;
    use arc_core::tool::ToolSource;
    use arc_core::tool::workspace::{Grant, Mode};
    use arc_proto::v1::{Role, SessionRole, job_info};
    use tempfile::TempDir;

    use crate::jobs::SendOutcome;
    use crate::jobs::Supervisor;
    use crate::jobs::handback::NO_REPLY;
    use crate::jobs::tests_common::testkit::{
        GatedTool, child_session, child_user_messages, engine_for_project, executor_runner,
        only_job, parent_session, steer, wait_for_message_count, wait_for_tool_call_issued,
    };

    fn counted_text(deltas: usize) -> String {
        (0..deltas).fold(String::new(), |mut text, index| {
            let _ = std::fmt::Write::write_fmt(&mut text, format_args!("{index} "));
            text
        })
    }

    async fn wait_until_stopped(supervisor: &Supervisor, session_id: &str) {
        for _ in 0..400 {
            if !supervisor.turn_running(session_id) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("timed out waiting for session {session_id} to stop");
    }

    #[tokio::test]
    async fn a_full_display_queue_detaches_the_connection_and_the_reply_still_lands() {
        const DELTAS: usize = EVENT_BUFFER * 3;

        let dir = TempDir::new().expect("temp dir");
        let root = dir.path().join("proj");
        std::fs::create_dir_all(&root).expect("mkdir proj");

        let mut script: Vec<_> = (0..DELTAS)
            .map(|index| Ok(CompletionDelta::Text(format!("{index} "))))
            .collect();
        script.push(Ok(CompletionDelta::Done {
            usage: usage(),
            stop: Stop::EndTurn,
        }));
        let chat_provider = ScriptedProvider::scripted_steps(vec![Step::Immediate(script)]);

        let engine = engine_for_project(&dir, &root);
        let supervisor = Supervisor::for_test(Arc::clone(&engine), BTreeMap::new())
            .with_chat(runner(&chat_provider));

        let SendOutcome::Started { session_id, events } = supervisor
            .send(None, "count", Source::User, Vec::new(), true)
            .expect("send the turn")
        else {
            panic!("a new session starts its turn");
        };
        // nothing ever drains this: the display is stuck for the whole turn
        let mut events = events.expect("an attached turn");

        wait_until_stopped(&supervisor, &session_id).await;

        let expected = counted_text(DELTAS);
        assert_eq!(
            child_user_messages(dir.path(), &session_id),
            [
                (Role::User, "count".to_owned()),
                (Role::Assistant, expected),
            ],
            "the model finished the whole reply without its display"
        );

        let mut delivered = 0;
        while events.try_recv().is_ok() {
            delivered += 1;
        }
        assert_eq!(
            delivered, EVENT_BUFFER,
            "the display held a bounded queue and was then detached"
        );
        assert!(
            events.is_closed(),
            "the detached display's channel is closed, not merely idle"
        );

        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn a_queue_full_at_the_turn_end_loses_only_the_ending() {
        const DELTAS: usize = EVENT_BUFFER - 1;

        let dir = TempDir::new().expect("temp dir");
        let root = dir.path().join("proj");
        std::fs::create_dir_all(&root).expect("mkdir proj");

        let mut script: Vec<_> = (0..DELTAS)
            .map(|index| Ok(CompletionDelta::Text(format!("{index} "))))
            .collect();
        script.push(Ok(CompletionDelta::Done {
            usage: usage(),
            stop: Stop::EndTurn,
        }));
        let chat_provider = ScriptedProvider::scripted_steps(vec![Step::Immediate(script)]);

        let engine = engine_for_project(&dir, &root);
        let supervisor = Supervisor::for_test(Arc::clone(&engine), BTreeMap::new())
            .with_chat(runner(&chat_provider));

        let SendOutcome::Started { session_id, events } = supervisor
            .send(None, "count", Source::User, Vec::new(), true)
            .expect("send the turn")
        else {
            panic!("a new session starts its turn");
        };
        // exactly the queue's depth, so the ending finds no room
        let mut events = events.expect("an attached turn");

        wait_until_stopped(&supervisor, &session_id).await;

        let expected = counted_text(DELTAS);
        assert_eq!(
            child_user_messages(dir.path(), &session_id),
            [
                (Role::User, "count".to_owned()),
                (Role::Assistant, expected),
            ],
            "the reply landed whole without its ending"
        );

        for _ in 0..400 {
            if events.is_closed() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            events.is_closed(),
            "the stream ends by closing for the client to refetch"
        );

        let mut delivered = Vec::new();
        while let Ok(event) = events.try_recv() {
            delivered.push(event);
        }
        assert_eq!(delivered.len(), EVENT_BUFFER, "every event fit");
        assert!(
            delivered
                .iter()
                .all(|event| !matches!(event, TurnEvent::Ended(_))),
            "the ending did not fit a saturated queue"
        );

        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn a_cancelled_turn_is_not_held_up_by_a_stalled_display() {
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path().join("proj");
        std::fs::create_dir_all(&root).expect("mkdir proj");

        let before: Vec<_> = (0..EVENT_BUFFER * 2)
            .map(|index| Ok(CompletionDelta::Text(format!("{index} "))))
            .collect();
        let chat_provider = ScriptedProvider::scripted_steps(vec![Step::Gated {
            before,
            notify: Arc::new(tokio::sync::Notify::new()),
            after: done_reply("never reached"),
        }]);

        let engine = engine_for_project(&dir, &root);
        let supervisor = Supervisor::for_test(Arc::clone(&engine), BTreeMap::new())
            .with_chat(runner(&chat_provider));

        let SendOutcome::Started { session_id, events } = supervisor
            .send(None, "count", Source::User, Vec::new(), true)
            .expect("send the turn")
        else {
            panic!("a new session starts its turn");
        };
        let events = events.expect("an attached turn");

        for _ in 0..400 {
            if events.is_closed() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(events.is_closed(), "the stalled display was detached");
        assert!(
            supervisor.turn_running(&session_id),
            "the turn is still live while its display is gone"
        );

        assert!(supervisor.cancel(&session_id));
        wait_until_stopped(&supervisor, &session_id).await;

        assert_eq!(
            child_user_messages(dir.path(), &session_id),
            [(Role::User, "count".to_owned())],
            "the cancelled turn appended no reply"
        );

        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn a_failed_turn_drops_queued_steers_and_removes_the_live_entry() {
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path().join("proj");
        std::fs::create_dir_all(&root).expect("mkdir proj");

        let chat_provider = ScriptedProvider::scripted(vec![]);
        let notify = Arc::new(tokio::sync::Notify::new());
        let executor_provider = ScriptedProvider::scripted_steps(vec![Step::Gated {
            before: Vec::new(),
            notify: Arc::clone(&notify),
            after: vec![Err(ProviderError::InvalidRequest("boom".to_owned()))],
        }]);

        let engine = engine_for_project(&dir, &root);
        let child_id = child_session(&engine, &chat_provider);

        let runners =
            BTreeMap::from([(SessionRole::Executor, executor_runner(&executor_provider))]);
        let (activity_tx, mut activity_rx) = tokio::sync::broadcast::channel(16);
        let supervisor =
            Supervisor::for_test(Arc::clone(&engine), runners).with_notifier(activity_tx);

        supervisor.spawn(DispatchedJob {
            session_id: child_id.clone(),
            parent_session: "s-parent".to_owned(),
            role: SessionRole::Executor,
            project: "arc".to_owned(),
            brief: "fix the failing test".to_owned(),
            budget: None,
        });

        assert!(steer(&supervisor, &child_id, "too late"));
        assert!(supervisor.turn_running(&child_id));
        notify.notify_one();
        supervisor.shutdown().await;

        assert!(
            !steer(&supervisor, &child_id, "later still"),
            "a failed job removed its live entry; nothing is left to read a steer"
        );
        let activities: Vec<_> = std::iter::from_fn(|| activity_rx.try_recv().ok())
            .filter_map(|notification| match notification.event {
                Some(arc_proto::v1::notification::Event::SessionActivity(activity))
                    if activity.session_id == child_id =>
                {
                    Some(activity.running)
                }
                _ => None,
            })
            .collect();
        assert_eq!(activities, [true, false]);
        assert_eq!(
            child_user_messages(dir.path(), &child_id),
            [(Role::User, "fix the failing test".to_owned())],
            "the queued steer was dropped, not processed, after the failed turn"
        );
    }

    #[tokio::test]
    async fn a_wall_clock_only_budget_stops_the_job_once_elapsed_time_exceeds_it() {
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path().join("proj");
        std::fs::create_dir_all(&root).expect("mkdir proj");

        tokio::time::pause();

        let chat_provider = ScriptedProvider::scripted(vec![]);
        let notify = Arc::new(tokio::sync::Notify::new());
        let executor_provider = ScriptedProvider::scripted_steps(vec![Step::Gated {
            before: vec![Ok(CompletionDelta::Text("first".to_owned()))],
            notify: Arc::clone(&notify),
            after: vec![Ok(CompletionDelta::Done {
                usage: usage(),
                stop: Stop::EndTurn,
            })],
        }]);

        let engine = engine_for_project(&dir, &root);
        let child_id = child_session(&engine, &chat_provider);

        let runners =
            BTreeMap::from([(SessionRole::Executor, executor_runner(&executor_provider))]);
        let supervisor = Supervisor::for_test(Arc::clone(&engine), runners);

        supervisor.spawn(DispatchedJob {
            session_id: child_id.clone(),
            parent_session: "s-parent".to_owned(),
            role: SessionRole::Executor,
            project: "arc".to_owned(),
            brief: "fix the failing test".to_owned(),
            budget: Some(Budget {
                total_tokens: 0,
                wall_clock_seconds: 1,
            }),
        });

        assert!(
            steer(&supervisor, &child_id, "too late"),
            "the job is still live when queued"
        );
        wait_for_message_count(dir.path(), &child_id, 1).await;
        tokio::time::advance(Duration::from_secs(2)).await;
        notify.notify_one();
        supervisor.shutdown().await;

        assert!(
            !steer(&supervisor, &child_id, "later still"),
            "the over-budget job removed its live entry"
        );
        assert_eq!(
            child_user_messages(dir.path(), &child_id),
            [
                (Role::User, "fix the failing test".to_owned()),
                (Role::Assistant, "first".to_owned()),
            ],
            "the brief turn ran to completion; the queued steer was dropped, not processed"
        );
    }

    #[tokio::test]
    async fn usage_accumulates_across_turns_and_stops_the_job_once_the_combined_total_crosses_the_cap()
     {
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path().join("proj");
        std::fs::create_dir_all(&root).expect("mkdir proj");

        let chat_provider = ScriptedProvider::scripted(vec![]);
        let notify = Arc::new(tokio::sync::Notify::new());
        let executor_provider = ScriptedProvider::scripted_steps(vec![
            Step::Gated {
                before: vec![Ok(CompletionDelta::Text("on it".to_owned()))],
                notify: Arc::clone(&notify),
                after: vec![Ok(CompletionDelta::Done {
                    usage: usage(),
                    stop: Stop::EndTurn,
                })],
            },
            Step::Immediate(done_reply("first steer done")),
        ]);

        let engine = engine_for_project(&dir, &root);
        let child_id = child_session(&engine, &chat_provider);

        let runners =
            BTreeMap::from([(SessionRole::Executor, executor_runner(&executor_provider))]);
        let supervisor = Supervisor::for_test(Arc::clone(&engine), runners);

        supervisor.spawn(DispatchedJob {
            session_id: child_id.clone(),
            parent_session: "s-parent".to_owned(),
            role: SessionRole::Executor,
            project: "arc".to_owned(),
            brief: "fix the failing test".to_owned(),
            budget: Some(Budget {
                total_tokens: 10,
                wall_clock_seconds: 0,
            }),
        });

        assert!(steer(&supervisor, &child_id, "first steer"));
        assert!(steer(&supervisor, &child_id, "second steer"));
        notify.notify_one();
        supervisor.shutdown().await;

        assert!(
            !steer(&supervisor, &child_id, "third steer"),
            "the over-budget job removed its live entry"
        );
        assert_eq!(
            child_user_messages(dir.path(), &child_id),
            [
                (Role::User, "fix the failing test".to_owned()),
                (Role::Assistant, "on it".to_owned()),
                (Role::User, "first steer".to_owned()),
                (Role::Assistant, "first steer done".to_owned()),
            ],
            "the first steer ran; the second never did once the combined usage crossed the cap"
        );
    }

    #[tokio::test]
    async fn a_provider_silent_past_the_timeout_fails_the_turn_and_hands_back_that_it_failed() {
        tokio::time::pause();

        let dir = TempDir::new().expect("temp dir");
        let root = dir.path().join("proj");
        std::fs::create_dir_all(&root).expect("mkdir proj");

        let chat_provider = ScriptedProvider::scripted(vec![]);
        // never notified: the stream never yields anything at all
        let gate = Arc::new(tokio::sync::Notify::new());
        let executor_provider = ScriptedProvider::scripted_steps(vec![Step::Gated {
            before: Vec::new(),
            notify: gate,
            after: Vec::new(),
        }]);

        let engine = engine_for_project(&dir, &root);
        let parent_id = parent_session(&engine, &chat_provider);
        let child_id = child_session(&engine, &chat_provider);

        let runners =
            BTreeMap::from([(SessionRole::Executor, executor_runner(&executor_provider))]);
        let supervisor = Supervisor::for_test(Arc::clone(&engine), runners);

        supervisor.spawn(DispatchedJob {
            session_id: child_id.clone(),
            parent_session: parent_id.clone(),
            role: SessionRole::Executor,
            project: "arc".to_owned(),
            brief: "fix the failing test".to_owned(),
            budget: None,
        });

        wait_for_message_count(dir.path(), &child_id, 1).await;
        tokio::time::advance(JOB_SILENCE_TIMEOUT + Duration::from_secs(1)).await;
        supervisor.shutdown().await;

        let job = only_job(supervisor.list());
        assert_eq!(
            job.state,
            job_info::State::Failed as i32,
            "a stream silent past the timeout fails the turn"
        );
        assert_eq!(
            child_user_messages(dir.path(), &parent_id),
            [(
                Role::User,
                format!("Job {child_id} stopped: the turn failed.\n{NO_REPLY}")
            )],
            "the silence timeout hands back like any other failed turn"
        );
    }

    #[tokio::test]
    async fn a_pending_tool_call_suspends_the_silence_timeout_while_it_runs() {
        tokio::time::pause();

        let dir = TempDir::new().expect("temp dir");
        let root = dir.path().join("proj");
        std::fs::create_dir_all(&root).expect("mkdir proj");

        let tool_gate = Arc::new(tokio::sync::Notify::new());
        let executor_provider = ScriptedProvider::scripted_steps(vec![
            Step::Immediate(vec![Ok(call("c1", 0, "slow_tool", "{}")), Ok(tool_stop())]),
            Step::Immediate(done_reply("finished after the slow tool")),
        ]);

        let mut registry = Registry::new(512);
        registry.register(Box::new(GatedTool {
            notify: Arc::clone(&tool_gate),
        }));
        let log = Log::open(dir.path()).expect("open log");
        let projection = Projection::in_memory().expect("open projection");
        let engine = Arc::new(
            Engine::new(Store::new(log, projection), registry).with_projects(BTreeMap::from([(
                "arc".to_owned(),
                ProjectSpec {
                    sources: vec![ToolSource::Builtin],
                    grants: vec![Grant::new(&root, Mode::ReadWrite)],
                    command_prefix: Vec::new(),
                    description: String::new(),
                },
            )])),
        );

        let bootstrap_provider = ScriptedProvider::scripted(vec![]);
        let child_id = engine
            .create_bound_session(
                &runner(&bootstrap_provider),
                "arc",
                SessionRole::Executor,
                None,
            )
            .expect("create the child durably");

        let runners =
            BTreeMap::from([(SessionRole::Executor, executor_runner(&executor_provider))]);
        let supervisor = Supervisor::for_test(Arc::clone(&engine), runners);

        supervisor.spawn(DispatchedJob {
            session_id: child_id.clone(),
            parent_session: "s-parent".to_owned(),
            role: SessionRole::Executor,
            project: "arc".to_owned(),
            brief: "run the slow tool".to_owned(),
            budget: None,
        });

        wait_for_tool_call_issued(dir.path(), &child_id).await;
        // well past JOB_SILENCE_TIMEOUT, but the tool call is still pending
        tokio::time::advance(JOB_SILENCE_TIMEOUT * 2).await;
        tool_gate.notify_one();
        supervisor.shutdown().await;

        assert_eq!(
            only_job(supervisor.list()).state,
            job_info::State::Finished as i32,
            "a pending tool call is activity, not silence"
        );
    }
    /// A turn holds the generation it started with; the next queued turn
    /// resolves its view and runner together from the newer one.
    #[tokio::test]
    async fn a_queued_turn_uses_the_view_and_runner_it_resolves_together() {
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path().join("proj");
        std::fs::create_dir_all(&root).expect("mkdir proj");

        let gate = Arc::new(tokio::sync::Notify::new());
        let old_provider = ScriptedProvider::scripted_steps(vec![Step::Gated {
            before: vec![Ok(CompletionDelta::Text("old".to_owned()))],
            notify: Arc::clone(&gate),
            after: done_reply(" answer"),
        }]);
        let new_provider =
            ScriptedProvider::scripted_steps(vec![Step::Immediate(done_reply("new"))]);

        let engine = engine_for_project(&dir, &root);
        let supervisor = Supervisor::for_test(Arc::clone(&engine), BTreeMap::new())
            .with_chat(runner(&old_provider));

        let SendOutcome::Started { session_id, events } = supervisor
            .send(None, "first", Source::User, Vec::new(), true)
            .expect("send the turn")
        else {
            panic!("a new session starts its turn");
        };
        let events = events.expect("an attached turn");

        assert!(steer(&supervisor, &session_id, "second"));
        // the same pin, served by a different provider after a reload
        supervisor.publish_chat(runner(&new_provider));
        gate.notify_one();

        wait_until_stopped(&supervisor, &session_id).await;

        assert_eq!(
            old_provider.requests().len(),
            1,
            "the running turn kept the generation it began with"
        );
        assert_eq!(
            new_provider.requests().len(),
            1,
            "the queued turn resolved its runner from the newer generation"
        );
        assert_eq!(
            child_user_messages(dir.path(), &session_id),
            [
                (Role::User, "first".to_owned()),
                (Role::Assistant, "old answer".to_owned()),
                (Role::User, "second".to_owned()),
                (Role::Assistant, "new".to_owned()),
            ]
        );
        assert!(events.is_closed(), "the display saw the task end");

        supervisor.shutdown().await;
    }

    /// A repointed pin fails the queued turn instead of riding the old runner.
    #[tokio::test]
    async fn a_queued_turn_fails_when_its_resolved_model_is_gone() {
        let dir = TempDir::new().expect("temp dir");
        let root = dir.path().join("proj");
        std::fs::create_dir_all(&root).expect("mkdir proj");

        let gate = Arc::new(tokio::sync::Notify::new());
        let old_provider = ScriptedProvider::scripted_steps(vec![Step::Gated {
            before: vec![Ok(CompletionDelta::Text("old".to_owned()))],
            notify: Arc::clone(&gate),
            after: done_reply(" answer"),
        }]);
        let replacement = ScriptedProvider::scripted(vec![]);

        let engine = engine_for_project(&dir, &root);
        let supervisor = Supervisor::for_test(Arc::clone(&engine), BTreeMap::new())
            .with_chat(runner(&old_provider));

        let SendOutcome::Started { session_id, events } = supervisor
            .send(None, "first", Source::User, Vec::new(), true)
            .expect("send the turn")
        else {
            panic!("a new session starts its turn");
        };
        let events = events.expect("an attached turn");

        assert!(steer(&supervisor, &session_id, "second"));
        let mut repointed = runner(&replacement);
        repointed.model = "other-model".to_owned();
        supervisor.publish_chat(repointed);
        gate.notify_one();

        wait_until_stopped(&supervisor, &session_id).await;

        assert_eq!(
            old_provider.requests().len(),
            1,
            "the old provider served only the turn that already had it"
        );
        assert!(
            replacement.requests().is_empty(),
            "a pin that no longer resolves never falls back to another model"
        );
        assert_eq!(
            child_user_messages(dir.path(), &session_id),
            [
                (Role::User, "first".to_owned()),
                (Role::Assistant, "old answer".to_owned()),
            ],
            "the queued turn failed without appending a message or a notice"
        );
        // the display already took the first turn's ending and was detached
        assert!(events.is_closed(), "the failed task closed its display");

        supervisor.shutdown().await;
    }
}
