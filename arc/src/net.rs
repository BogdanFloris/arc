use arc_core::client::{Client, Error, Turn, TurnEvent};
use arc_proto::v1::{MemoryRecord, Notification, Source, notification};
use tokio::sync::mpsc;

use crate::app::{Command, MemoryChange, NetEvent, RecordDetail, ReviewEntry};

pub async fn run_status(
    url: String,
    mut session: tokio::sync::watch::Receiver<Option<String>>,
    events: mpsc::UnboundedSender<NetEvent>,
) {
    let mut client: Option<Client> = None;
    let mut refresh = tokio::time::interval(std::time::Duration::from_secs(30));
    refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            changed = session.changed() => if changed.is_err() { return; },
            _ = refresh.tick() => {}
        }
        let Some(id) = session.borrow_and_update().clone() else {
            continue;
        };
        let fetch = tokio::time::timeout(std::time::Duration::from_secs(15), async {
            if client.is_none() {
                client = Some(Client::connect(&url).await?);
            }
            client.as_mut().expect("connected").fetch_status(&id).await
        });
        let result = tokio::select! {
            result = fetch => result,
            changed = session.changed() => {
                if changed.is_err() { return; }
                client = None;
                session.mark_changed();
                continue;
            }
        };
        if let Ok(Ok(status)) = result {
            let _ = events.send(NetEvent::SessionStatus(status));
        } else {
            client = None;
            let _ = events.send(NetEvent::StatusUnavailable(id));
        }
    }
}

fn branch_label(branch: &arc_proto::v1::BranchPointer) -> String {
    if branch.title.is_empty() {
        branch.session_id.chars().take(8).collect()
    } else {
        branch.title.clone()
    }
}

const RETRY_MIN: std::time::Duration = std::time::Duration::from_millis(250);
const RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(30);

struct Retry {
    next: std::time::Duration,
    due: Option<tokio::time::Instant>,
}

impl Retry {
    fn new() -> Self {
        Self {
            next: RETRY_MIN,
            due: None,
        }
    }

    fn arm(&mut self) {
        self.due = Some(tokio::time::Instant::now() + self.next);
        self.next = (self.next * 2).min(RETRY_MAX);
    }

    // true when a lost connection is back, so the app must resync
    fn recovered(&mut self) -> bool {
        let lost = self.due.take().is_some();
        self.next = RETRY_MIN;
        lost
    }
}

enum Wake {
    Command(Option<Command>),
    Retry,
}

fn reconnected(retry: &mut Retry, events: &mpsc::UnboundedSender<NetEvent>) {
    if retry.recovered() {
        let _ = events.send(NetEvent::Reconnected);
    }
}

async fn wait_for(due: Option<tokio::time::Instant>) {
    match due {
        Some(due) => tokio::time::sleep_until(due).await,
        None => std::future::pending().await,
    }
}

// with no request in flight, a pushed frame just sits unread in the socket;
// selecting over commands and the client's own frame read is what makes
// notifications arrive without a poll timer
pub async fn run(
    url: String,
    mut commands: mpsc::UnboundedReceiver<Command>,
    events: mpsc::UnboundedSender<NetEvent>,
) {
    let mut client: Option<Client> = None;
    let mut retry = Retry::new();

    loop {
        let Some(mut connected) = client.take() else {
            let due = retry.due;
            let wake = tokio::select! {
                command = commands.recv() => Wake::Command(command),
                () = wait_for(due) => Wake::Retry,
            };
            match wake {
                Wake::Command(None) => return,
                Wake::Command(Some(command)) => match connect(&url, &events).await {
                    Ok(fresh) => {
                        reconnected(&mut retry, &events);
                        client = handle_or_send(fresh, command, &url, &events).await;
                    }
                    Err(error) => {
                        let _ = events.send(NetEvent::Disconnected {
                            reason: error.to_string(),
                        });
                    }
                },
                Wake::Retry => match connect(&url, &events).await {
                    Ok(fresh) => {
                        tracing::debug!("reconnected after a lost connection");
                        reconnected(&mut retry, &events);
                        client = Some(fresh);
                    }
                    Err(error) => tracing::debug!(%error, "reconnect attempt failed"),
                },
            }
            if client.is_none() {
                retry.arm();
            }
            continue;
        };

        client = tokio::select! {
            command = commands.recv() => match command {
                Some(command) => handle_or_send(connected, command, &url, &events).await,
                None => return,
            },
            result = connected.next_notification() => match result {
                Ok(notification) => {
                    let mut refetch = review_changed(&notification);
                    dispatch(notification, &events);
                    while let Some(next) = connected.poll_notification() {
                        refetch |= review_changed(&next);
                        dispatch(next, &events);
                    }
                    if refetch {
                        match memory_changes(&mut connected).await {
                            Ok(event) => {
                                let _ = events.send(event);
                                Some(connected)
                            }
                            Err(Error::Server { code, msg }) => {
                                let _ = events.send(NetEvent::RequestFailed { code, msg });
                                Some(connected)
                            }
                            Err(error) => {
                                let _ = events.send(NetEvent::Disconnected {
                                    reason: error.to_string(),
                                });
                                None
                            }
                        }
                    } else {
                        Some(connected)
                    }
                }
                Err(error) => {
                    let _ = events.send(NetEvent::Disconnected {
                        reason: error.to_string(),
                    });
                    None
                }
            },
        };
        if client.is_none() {
            retry.arm();
        }
    }
}

async fn handle_or_send(
    client: Client,
    command: Command,
    url: &str,
    events: &mpsc::UnboundedSender<NetEvent>,
) -> Option<Client> {
    if let Command::Send {
        session_id,
        content,
        attachments,
    } = command
    {
        let url = url.to_owned();
        let events = events.clone();
        tokio::spawn(async move {
            let result = async {
                let mut client = Client::connect(&url).await?;
                send(
                    &mut client,
                    session_id.as_deref(),
                    &content,
                    attachments.clone(),
                    &events,
                )
                .await
            }
            .await;
            if let Err(error) = result {
                let (code, msg) = failure(error);
                send_unconfirmed(&events, session_id, &content, &attachments, code, msg);
            }
        });
        Some(client)
    } else {
        handle(client, command, events).await
    }
}

pub async fn run_metadata(
    url: String,
    mut requests: mpsc::UnboundedReceiver<()>,
    events: mpsc::UnboundedSender<NetEvent>,
) {
    let mut client: Option<Client> = None;
    loop {
        if let Some(connected) = client.as_mut() {
            tokio::select! {
                request = requests.recv() => {
                    if request.is_none() {
                        return;
                    }
                }
                notification = connected.next_notification() => match notification {
                    Ok(Notification {
                        event: Some(notification::Event::SessionAppended(_)),
                    }) => {}
                    Ok(_) => continue,
                    Err(error) => {
                        tracing::warn!(%error, "session metadata subscription failed");
                        client = None;
                        continue;
                    }
                }
            }
        } else if requests.recv().await.is_none() {
            return;
        }
        while requests.try_recv().is_ok() {}
        if let Some(connected) = client.as_mut() {
            while connected.poll_notification().is_some() {}
        }
        let result = async {
            if client.is_none() {
                let mut connected = Client::connect(&url).await?;
                connected.subscribe().await?;
                client = Some(connected);
            }
            client.as_mut().expect("connected").list_sessions().await
        }
        .await;
        match result {
            Ok(sessions) => {
                let _ = events.send(NetEvent::Sessions(sessions));
            }
            Err(error) => {
                tracing::warn!(%error, "session metadata refresh failed");
                client = None;
            }
        }
    }
}

pub async fn run_control(
    url: String,
    mut commands: mpsc::UnboundedReceiver<Command>,
    events: mpsc::UnboundedSender<NetEvent>,
) {
    let mut client: Option<Client> = None;
    while let Some(command) = commands.recv().await {
        let scope = match &command {
            Command::SendLive { session_id, .. }
            | Command::FetchThinkingStatus { session_id }
            | Command::SetThinking { session_id, .. } => Some(session_id.clone()),
            _ => None,
        };
        let steer = match &command {
            Command::SendLive {
                session_id,
                content,
                attachments,
            } => Some((session_id.clone(), content.clone(), attachments.clone())),
            _ => None,
        };
        let report = |code: String, msg: String, lost: bool| {
            if let Some((session_id, content, attachments)) = &steer {
                send_unconfirmed(
                    &events,
                    Some(session_id.clone()),
                    content,
                    attachments,
                    code,
                    msg,
                );
            } else if scope.is_some() {
                let _ = events.send(NetEvent::Turn {
                    session_id: scope.clone(),
                    acknowledged: false,
                    event: TurnEvent::Failed { code, msg },
                });
            } else if lost {
                let _ = events.send(NetEvent::Disconnected { reason: msg });
            } else {
                let _ = events.send(NetEvent::RequestFailed { code, msg });
            }
        };
        let mut connected = match client.take() {
            Some(connected) => connected,
            None => match Client::connect(&url).await {
                Ok(connected) => connected,
                Err(error) => {
                    let (code, msg) = failure(error);
                    report(code, msg, true);
                    continue;
                }
            },
        };
        let result = match command {
            Command::CancelTurn { session_id } => {
                connected.cancel_turn(&session_id).await.map(|()| true)
            }
            Command::FetchThinkingStatus { session_id } => {
                connected.fetch_status(&session_id).await.map(|status| {
                    let _ = events.send(NetEvent::SessionStatus(status));
                    true
                })
            }
            Command::SetThinking {
                session_id,
                thinking,
            } => connected
                .set_session_thinking(&session_id, &thinking)
                .await
                .map(|status| {
                    let _ = events.send(NetEvent::ThinkingSet(status));
                    true
                }),
            Command::SendLive {
                session_id,
                content,
                attachments,
            } => {
                send(
                    &mut connected,
                    Some(&session_id),
                    &content,
                    attachments,
                    &events,
                )
                .await
            }
            _ => {
                client = Some(connected);
                continue;
            }
        };
        match result {
            Ok(true) => client = Some(connected),
            Ok(false) => client = None,
            Err(Error::Server { code, msg }) => {
                report(code, msg, false);
                client = Some(connected);
            }
            Err(error) => {
                let (code, msg) = failure(error);
                report(code, msg, true);
            }
        }
    }
}

async fn connect(url: &str, events: &mpsc::UnboundedSender<NetEvent>) -> Result<Client, Error> {
    let mut client = Client::connect(url).await?;
    client.subscribe().await?;
    if let Ok(event) = memory_changes(&mut client).await {
        let _ = events.send(event);
    }
    // best-effort: the indicator seeds on the next push if this fails
    let since = chrono::Utc::now().timestamp_micros() - arc_core::projection::REVIEW_WINDOW_MICROS;
    if let Ok(items) = client.review_items(since).await {
        let pending = u32::try_from(items.len()).unwrap_or(u32::MAX);
        let _ = events.send(NetEvent::ReviewChanged(pending));
    }
    if let Ok(projects) = client.projects().await {
        let _ = events.send(NetEvent::ProjectsSeeded(projects));
    }
    Ok(client)
}

fn review_changed(notification: &Notification) -> bool {
    matches!(
        notification.event,
        Some(notification::Event::ReviewChanged(_))
    )
}

fn dispatch(notification: Notification, events: &mpsc::UnboundedSender<NetEvent>) {
    match notification.event {
        Some(notification::Event::SessionAppended(appended)) => {
            let _ = events.send(NetEvent::SessionAppended {
                session_id: appended.session_id,
            });
        }
        Some(notification::Event::JobChanged(job)) => {
            let _ = events.send(NetEvent::JobChanged(job));
        }
        Some(notification::Event::ReviewChanged(changed)) => {
            let _ = events.send(NetEvent::ReviewChanged(changed.pending));
        }
        Some(notification::Event::JobReasoning(delta)) => {
            let _ = events.send(NetEvent::JobReasoning {
                session_id: delta.session_id,
                text: delta.text,
            });
        }
        Some(notification::Event::ModelsChanged(list)) => {
            let _ = events.send(NetEvent::ModelItems(list.choices));
        }
        Some(notification::Event::ProjectsChanged(list)) => {
            let _ = events.send(NetEvent::ProjectsSeeded(list.projects));
        }
        Some(notification::Event::SessionActivity(_)) | None => {}
    }
}

async fn handle(
    client: Client,
    command: Command,
    events: &mpsc::UnboundedSender<NetEvent>,
) -> Option<Client> {
    if matches!(
        command,
        Command::ReviewDelete { .. } | Command::MemoryRestore { .. }
    ) {
        return memory_action(client, command, events).await;
    }
    let mut client = client;
    let result = match command {
        Command::List => client
            .list_sessions()
            .await
            .map(|sessions| Some(NetEvent::Sessions(sessions))),
        Command::History { session_id } => history(&mut client, &session_id).await.map(Some),
        Command::ReviewList { since_micros } => {
            review_list(&mut client, since_micros).await.map(Some)
        }
        Command::MemoryList => memory_list(&mut client).await.map(Some),
        Command::MemoryChanges => memory_changes(&mut client).await.map(Some),
        Command::FetchRecord {
            record_id,
            generation,
        } => fetch_record(&mut client, record_id, generation)
            .await
            .map(Some),
        Command::ReviewAccept { record_id } => {
            client.review_accept(&record_id).await.map(|()| None)
        }
        Command::ListJobs => client
            .jobs()
            .await
            .map(|jobs| Some(NetEvent::JobItems(jobs))),
        Command::ListModels => client
            .models()
            .await
            .map(|items| Some(NetEvent::ModelItems(items))),
        Command::SelectModel { role, choice } => client
            .select_model(role, &choice)
            .await
            .map(|items| Some(NetEvent::ModelItems(items))),
        Command::CancelJob { session_id } => client.cancel_job(&session_id).await.map(|()| None),
        Command::DropSteers { session_id } => client.drop_steers(&session_id).await.map(|()| None),
        Command::CreateSession {
            role,
            project,
            choice,
            working_directory,
        } => client
            .create_session_in_directory(role, &project, &choice, &working_directory)
            .await
            .map(|session_id| Some(NetEvent::SessionCreated { session_id })),
        Command::ForkSession {
            session_id,
            fork_point,
            choice,
        } => client
            .fork_session_with_choice(&session_id, fork_point, &choice)
            .await
            .map(|session_id| Some(NetEvent::SessionForked { session_id })),
        Command::MarkBranch {
            session_id,
            disposition,
        } => match client.mark_branch(&session_id, disposition).await {
            Ok(()) => client
                .list_sessions()
                .await
                .map(|sessions| Some(NetEvent::Sessions(sessions))),
            Err(error) => Err(error),
        },
        Command::CompactSession { session_id } => client
            .compact_session(&session_id)
            .await
            .map(|()| Some(NetEvent::Compacted { session_id })),
        Command::FetchThinkingStatus { session_id } => client
            .fetch_status(&session_id)
            .await
            .map(|status| Some(NetEvent::SessionStatus(status))),
        Command::SetThinking {
            session_id,
            thinking,
        } => client
            .set_session_thinking(&session_id, &thinking)
            .await
            .map(|status| Some(NetEvent::ThinkingSet(status))),
        // main.rs writes the OSC 52 sequence itself; this never reaches the
        // socket, and CancelTurn/SendLive go to run_control's own connection
        Command::Send { .. }
        | Command::CancelTurn { .. }
        | Command::SendLive { .. }
        | Command::ReviewDelete { .. }
        | Command::MemoryRestore { .. }
        | Command::Yank(_) => Ok(None),
    };
    match result {
        Ok(event) => {
            if let Some(event) = event {
                let _ = events.send(event);
            }
            Some(client)
        }
        Err(Error::Server { code, msg }) => {
            let _ = events.send(NetEvent::RequestFailed { code, msg });
            Some(client)
        }
        Err(error) => {
            let _ = events.send(NetEvent::Disconnected {
                reason: error.to_string(),
            });
            None
        }
    }
}

// Other errors can follow a durable append.
fn definite_refusal(code: &str) -> bool {
    matches!(
        code,
        "unknown_record" | "memory_conflict" | "unknown_deletion"
    )
}

async fn memory_action(
    mut client: Client,
    command: Command,
    events: &mpsc::UnboundedSender<NetEvent>,
) -> Option<Client> {
    let (name, outcome) = match command {
        Command::ReviewDelete { record_id } => (
            "removal",
            client
                .review_delete(&record_id)
                .await
                .map(|()| NetEvent::MemoryRemoved { record_id }),
        ),
        Command::MemoryRestore {
            record_id,
            deleted_seq,
        } => (
            "undo",
            client
                .review_restore(&record_id, deleted_seq)
                .await
                .map(|()| NetEvent::MemoryRestored { record_id }),
        ),
        _ => unreachable!("only memory actions reach here"),
    };
    match outcome {
        Ok(event) => {
            let _ = events.send(event);
            Some(client)
        }
        Err(Error::Server { code, msg }) => {
            let msg = if definite_refusal(&code) {
                msg
            } else {
                format!("{msg} — the {name} may or may not have been applied; refresh to check")
            };
            let _ = events.send(NetEvent::RequestFailed { code, msg });
            Some(client)
        }
        Err(error) => {
            let _ = events.send(NetEvent::RequestFailed {
                code: "uncertain".to_owned(),
                msg: format!(
                    "connection lost during the {name}; the daemon may have applied it — refresh to check ({error})"
                ),
            });
            None
        }
    }
}

async fn history(client: &mut Client, session_id: &str) -> Result<NetEvent, Error> {
    let answer = client.fetch_history(session_id).await?;
    Ok(NetEvent::History {
        branches: answer
            .branches
            .into_iter()
            .map(|b| (b.fork_point, branch_label(&b)))
            .collect(),
        session_id: session_id.to_owned(),
        entries: answer.entries,
        parent_session: answer.parent_session,
        fork_point: answer.fork_point,
    })
}

#[tracing::instrument(name = "net.review_list", skip_all, fields(since_micros))]
async fn review_list(client: &mut Client, since_micros: i64) -> Result<NetEvent, Error> {
    let items = client.review_items(since_micros).await?;
    let entries = items
        .into_iter()
        .filter_map(|item| {
            let record = item.record?;
            Some(ReviewEntry {
                id: record.id,
                kind: record.kind,
                namespace: record.namespace,
                title: record.title,
                summary: record.summary,
                body: record.body,
                supersedes: item
                    .supersedes
                    .into_iter()
                    .map(|p| (p.id, p.title))
                    .collect(),
            })
        })
        .collect();
    Ok(NetEvent::ReviewItems(entries))
}

#[tracing::instrument(name = "net.memory_changes", skip_all, fields(changes = tracing::field::Empty, revision = tracing::field::Empty))]
async fn memory_changes(client: &mut Client) -> Result<NetEvent, Error> {
    let answer = client.memory_changes().await?;
    let span = tracing::Span::current();
    span.record("changes", answer.changes.len());
    span.record("revision", answer.revision);
    Ok(NetEvent::MemoryChanges {
        changes: answer.changes.into_iter().map(memory_change).collect(),
        revision: answer.revision,
    })
}

#[tracing::instrument(name = "net.record", skip_all, fields(record_id, found = tracing::field::Empty))]
async fn fetch_record(
    client: &mut Client,
    record_id: String,
    generation: u64,
) -> Result<NetEvent, Error> {
    let record = client
        .active_memory_records()
        .await?
        .into_iter()
        .find(|record| record.id == record_id)
        .map(record_detail);
    tracing::Span::current().record("found", record.is_some());
    Ok(NetEvent::RecordFetched {
        record_id,
        generation,
        record,
    })
}

fn memory_change(change: arc_proto::v1::MemoryChange) -> MemoryChange {
    MemoryChange {
        seq: change.seq,
        at: change.at.as_ref().map(micros),
        source: Source::try_from(change.source).unwrap_or(Source::Unspecified),
        action: change.action,
        record_id: change.record_id,
        superseded_id: change.superseded_id,
        namespace: change.namespace,
        kind: change.kind,
        title: change.title,
        summary: change.summary,
    }
}

fn record_detail(record: MemoryRecord) -> RecordDetail {
    RecordDetail {
        provenance: record
            .provenance
            .map(|provenance| {
                provenance
                    .entries
                    .into_iter()
                    .map(|entry| (entry.session_id, entry.ts.as_ref().map(micros)))
                    .collect()
            })
            .unwrap_or_default(),
        id: record.id,
        kind: record.kind,
        namespace: record.namespace,
        title: record.title,
        summary: record.summary,
        body: record.body,
        status: record.status,
    }
}

fn micros(ts: &prost_types::Timestamp) -> i64 {
    ts.seconds
        .saturating_mul(1_000_000)
        .saturating_add(i64::from(ts.nanos) / 1_000)
}

#[tracing::instrument(name = "net.memory_list", skip_all)]
async fn memory_list(client: &mut Client) -> Result<NetEvent, Error> {
    let entries = client
        .active_memory_records()
        .await?
        .into_iter()
        .map(|record| ReviewEntry {
            id: record.id,
            kind: record.kind,
            namespace: record.namespace,
            title: record.title,
            summary: record.summary,
            body: record.body,
            supersedes: Vec::new(),
        })
        .collect();
    Ok(NetEvent::MemoryItems(entries))
}

async fn send(
    client: &mut Client,
    session_id: Option<&str>,
    content: &str,
    attachments: Vec<arc_proto::v1::ImageAttachment>,
    events: &mpsc::UnboundedSender<NetEvent>,
) -> Result<bool, Error> {
    let tracked = attachments.clone();
    let turn = if attachments.is_empty() {
        client.send_message(session_id, content).await?
    } else {
        client
            .send_message_with_attachments(session_id, content, attachments)
            .await?
    };
    drive_turn(
        turn,
        events,
        tracked,
        session_id.map(str::to_owned),
        content,
    )
    .await
}

async fn drive_turn(
    mut turn: Turn<'_>,
    events: &mpsc::UnboundedSender<NetEvent>,
    attachments: Vec<arc_proto::v1::ImageAttachment>,
    mut session_id: Option<String>,
    content: &str,
) -> Result<bool, Error> {
    let mut accepted = false;
    loop {
        let event = match turn.next().await {
            Ok(Some(event)) => event,
            Ok(None) => break,
            Err(error) => {
                let (code, msg) = failure(error);
                if accepted {
                    let _ = events.send(NetEvent::Turn {
                        session_id,
                        acknowledged: true,
                        event: TurnEvent::Failed { code, msg },
                    });
                } else {
                    send_unconfirmed(events, session_id, content, &attachments, code, msg);
                }
                return Ok(false);
            }
        };
        match &event {
            TurnEvent::Accepted { session_id: id } => {
                session_id = Some(id.clone());
                accepted = true;
                if !attachments.is_empty() {
                    let _ = events.send(NetEvent::AttachmentsAccepted(attachments.clone()));
                }
            }
            // refused before acceptance: nothing landed, so the text returns
            TurnEvent::Failed { code, msg } if !accepted => {
                send_unconfirmed(
                    events,
                    session_id.clone(),
                    content,
                    &attachments,
                    code.clone(),
                    msg.clone(),
                );
                return Ok(false);
            }
            _ => {}
        }
        let _ = events.send(NetEvent::Turn {
            session_id: session_id.clone(),
            acknowledged: accepted,
            event,
        });
    }
    Ok(true)
}

fn failure(error: Error) -> (String, String) {
    match error {
        Error::Server { code, msg } => (code, msg),
        error => ("disconnected".to_owned(), error.to_string()),
    }
}

// no acknowledgement proves nothing either way: this request's own text and
// pictures go back to the composer, and nothing is replayed
fn send_unconfirmed(
    events: &mpsc::UnboundedSender<NetEvent>,
    session_id: Option<String>,
    content: &str,
    attachments: &[arc_proto::v1::ImageAttachment],
    code: String,
    msg: String,
) {
    let _ = events.send(NetEvent::SendUnconfirmed {
        session_id,
        content: content.to_owned(),
        attachments: attachments.to_vec(),
        code,
        msg,
    });
}

pub(crate) fn map_turn_event(event: TurnEvent) -> NetEvent {
    match event {
        TurnEvent::Accepted { session_id } => NetEvent::Accepted { session_id },
        TurnEvent::Delta(text) => NetEvent::Delta(text),
        TurnEvent::Reasoning(text) => NetEvent::Reasoning(text),
        TurnEvent::ToolCallStarted {
            call_id,
            name,
            arguments_json,
            ..
        } => NetEvent::ToolStarted {
            call_id,
            name,
            arguments_json,
        },
        TurnEvent::ToolCallEnded {
            call_id,
            outcome,
            content,
        } => NetEvent::ToolEnded {
            call_id,
            outcome,
            content,
        },
        TurnEvent::End {
            input_tokens,
            output_tokens,
            partial,
            step_capped,
            grounding_json,
            queued,
        } => NetEvent::End {
            partial,
            input_tokens,
            output_tokens,
            step_capped,
            grounding_json,
            queued,
        },
        TurnEvent::Failed { code, msg } => NetEvent::Failed { code, msg },
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::definite_refusal;

    use arc_proto::v1::{
        ClientFrame, Delta, JobInfo, JobList, MemoryChanges, MemoryReviewItems, MessageAccepted,
        ProjectList, ServerFrame, SessionList, StreamEnd, client_frame, server_frame,
    };
    use futures::{SinkExt as _, StreamExt as _};
    use prost::Message as _;
    use tokio::net::TcpListener;
    use tokio_tungstenite::WebSocketStream;
    use tokio_tungstenite::tungstenite::Message as WsMessage;

    use super::*;

    const PATIENCE: Duration = Duration::from_secs(5);

    async fn expect_frame(ws: &mut WebSocketStream<tokio::net::TcpStream>) -> ClientFrame {
        loop {
            match ws
                .next()
                .await
                .expect("a client frame")
                .expect("no io error")
            {
                WsMessage::Binary(bytes) => return ClientFrame::decode(bytes).expect("decode"),
                WsMessage::Ping(_) | WsMessage::Pong(_) => {}
                other => panic!("expected a binary frame, got {other:?}"),
            }
        }
    }

    async fn reply(
        ws: &mut WebSocketStream<tokio::net::TcpStream>,
        request_id: u64,
        msg: server_frame::Msg,
    ) {
        let frame = ServerFrame {
            request_id,
            msg: Some(msg),
        };
        ws.send(WsMessage::binary(frame.encode_to_vec()))
            .await
            .expect("send");
    }

    async fn next_event(events: &mut mpsc::UnboundedReceiver<NetEvent>) -> NetEvent {
        let event = tokio::time::timeout(PATIENCE, events.recv())
            .await
            .expect("an event arrives within PATIENCE")
            .expect("the event channel stays open");
        match event {
            NetEvent::Turn { event, .. } => map_turn_event(event),
            event => event,
        }
    }

    // every browsing connection opens the same way: subscribe, then the three seeds
    async fn serve_subscription(ws: &mut WebSocketStream<tokio::net::TcpStream>) {
        assert!(
            matches!(
                expect_frame(ws).await.msg,
                Some(client_frame::Msg::Subscribe(_))
            ),
            "a browsing connection subscribes before anything else"
        );
        let changes = expect_frame(ws).await;
        assert!(matches!(
            changes.msg,
            Some(client_frame::Msg::ListMemoryChanges(_))
        ));
        reply(
            ws,
            changes.request_id,
            server_frame::Msg::MemoryChanges(MemoryChanges {
                changes: vec![],
                revision: 0,
            }),
        )
        .await;
        let review = expect_frame(ws).await;
        assert!(matches!(
            review.msg,
            Some(client_frame::Msg::MemoryReviewList(_))
        ));
        reply(
            ws,
            review.request_id,
            server_frame::Msg::MemoryReviewItems(MemoryReviewItems { items: vec![] }),
        )
        .await;
        let projects = expect_frame(ws).await;
        assert!(matches!(
            projects.msg,
            Some(client_frame::Msg::ListProjects(_))
        ));
        reply(
            ws,
            projects.request_id,
            server_frame::Msg::ProjectList(ProjectList { projects: vec![] }),
        )
        .await;
    }

    #[tokio::test]
    async fn a_metadata_failure_does_not_end_the_turn_and_the_next_refresh_reconnects() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("address"));
        let (requests, receiver) = mpsc::unbounded_channel();
        let retry = requests.clone();
        let server = tokio::spawn(async move {
            for fail in [true, false] {
                let (stream, _) = listener.accept().await.expect("connection");
                let mut ws = tokio_tungstenite::accept_async(stream)
                    .await
                    .expect("handshake");
                assert!(matches!(
                    expect_frame(&mut ws).await.msg,
                    Some(client_frame::Msg::Subscribe(_))
                ));
                let request = expect_frame(&mut ws).await;
                assert!(matches!(
                    request.msg,
                    Some(client_frame::Msg::ListSessions(_))
                ));
                let response = if fail {
                    retry
                        .send(())
                        .expect("retry while first request is in flight");
                    server_frame::Msg::Error(arc_proto::v1::Error {
                        code: "busy".into(),
                        msg: "retry later".into(),
                    })
                } else {
                    server_frame::Msg::SessionList(SessionList { sessions: vec![] })
                };
                reply(&mut ws, request.request_id, response).await;
            }
        });
        let (events_tx, mut events) = mpsc::unbounded_channel();
        let task = tokio::spawn(run_metadata(url, receiver, events_tx));
        requests.send(()).expect("first refresh");
        assert_eq!(next_event(&mut events).await, NetEvent::Sessions(vec![]));
        drop(requests);
        task.await.expect("metadata task");
        server.await.expect("server");
        assert!(events.recv().await.is_none());
    }

    #[tokio::test]
    async fn metadata_bursts_coalesce_without_losing_in_flight_invalidations() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("address"));
        let (requests, receiver) = mpsc::unbounded_channel();
        let burst_requests = requests.clone();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("connection");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake");
            let subscription = expect_frame(&mut ws).await;
            assert!(matches!(
                subscription.msg,
                Some(client_frame::Msg::Subscribe(_))
            ));
            for version in 0..3 {
                let list = expect_frame(&mut ws).await;
                assert!(matches!(list.msg, Some(client_frame::Msg::ListSessions(_))));
                if version < 2 {
                    for _ in 0..64 {
                        burst_requests.send(()).expect("refresh request");
                        reply(
                            &mut ws,
                            subscription.request_id,
                            server_frame::Msg::Notification(Notification {
                                event: Some(notification::Event::SessionAppended(
                                    arc_proto::v1::SessionAppended {
                                        session_id: "session".into(),
                                    },
                                )),
                            }),
                        )
                        .await;
                    }
                }
                reply(
                    &mut ws,
                    list.request_id,
                    server_frame::Msg::SessionList(SessionList {
                        sessions: vec![arc_proto::v1::SessionInfo {
                            id: "session".into(),
                            title: format!("Title {version}"),
                            ..Default::default()
                        }],
                    }),
                )
                .await;
            }
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(100), ws.next())
                    .await
                    .is_err(),
                "bursts need only one follow-up snapshot each"
            );
        });
        let (events_tx, mut events) = mpsc::unbounded_channel();
        for _ in 0..64 {
            requests.send(()).expect("initial burst");
        }
        let task = tokio::spawn(run_metadata(url, receiver, events_tx));
        for version in 0..3 {
            let NetEvent::Sessions(sessions) = next_event(&mut events).await else {
                panic!("metadata snapshot")
            };
            assert_eq!(sessions[0].title, format!("Title {version}"));
        }
        tokio::time::timeout(PATIENCE, server)
            .await
            .expect("bounded requests")
            .expect("server");
        drop(requests);
        task.await.expect("metadata task");
        assert!(events.recv().await.is_none());
    }

    #[tokio::test]
    async fn metadata_arrives_while_a_turn_is_still_streaming() {
        metadata_push_during_turn(false).await;
        metadata_push_during_turn(true).await;
    }

    async fn metadata_push_during_turn(during_reply: bool) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("address"));
        let (release, wait) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("browsing connection");
            let mut browsing = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake");
            assert!(matches!(
                expect_frame(&mut browsing).await.msg,
                Some(client_frame::Msg::Subscribe(_))
            ));
            let changes = expect_frame(&mut browsing).await;
            assert!(matches!(
                changes.msg,
                Some(client_frame::Msg::ListMemoryChanges(_))
            ));
            reply(
                &mut browsing,
                changes.request_id,
                server_frame::Msg::MemoryChanges(MemoryChanges {
                    changes: vec![],
                    revision: 0,
                }),
            )
            .await;
            let review = expect_frame(&mut browsing).await;
            assert!(matches!(
                review.msg,
                Some(client_frame::Msg::MemoryReviewList(_))
            ));
            reply(
                &mut browsing,
                review.request_id,
                server_frame::Msg::MemoryReviewItems(MemoryReviewItems { items: vec![] }),
            )
            .await;
            let projects = expect_frame(&mut browsing).await;
            assert!(matches!(
                projects.msg,
                Some(client_frame::Msg::ListProjects(_))
            ));
            reply(
                &mut browsing,
                projects.request_id,
                server_frame::Msg::ProjectList(ProjectList { projects: vec![] }),
            )
            .await;
            let (stream, _) = listener.accept().await.expect("turn connection");
            let mut turn = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake");
            let request = expect_frame(&mut turn).await;
            assert!(matches!(
                request.msg,
                Some(client_frame::Msg::SendMessage(_))
            ));
            reply(
                &mut turn,
                request.request_id,
                server_frame::Msg::MessageAccepted(MessageAccepted {
                    session_id: "new".into(),
                }),
            )
            .await;
            let (stream, _) = listener.accept().await.expect("metadata connection");
            let mut metadata = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake");
            let subscription = expect_frame(&mut metadata).await;
            assert!(matches!(
                subscription.msg,
                Some(client_frame::Msg::Subscribe(_))
            ));
            let list = expect_frame(&mut metadata).await;
            let appended = server_frame::Msg::Notification(Notification {
                event: Some(notification::Event::SessionAppended(
                    arc_proto::v1::SessionAppended {
                        session_id: "new".into(),
                    },
                )),
            });
            if during_reply {
                reply(&mut metadata, subscription.request_id, appended.clone()).await;
            }
            assert!(matches!(list.msg, Some(client_frame::Msg::ListSessions(_))));
            reply(
                &mut metadata,
                list.request_id,
                server_frame::Msg::SessionList(SessionList {
                    sessions: vec![arc_proto::v1::SessionInfo {
                        id: "new".into(),
                        provider: "codex".into(),
                        model: "recorded".into(),
                        ..Default::default()
                    }],
                }),
            )
            .await;
            if !during_reply {
                reply(&mut metadata, subscription.request_id, appended).await;
            }
            let refresh = expect_frame(&mut metadata).await;
            assert!(matches!(
                refresh.msg,
                Some(client_frame::Msg::ListSessions(_))
            ));
            reply(
                &mut metadata,
                refresh.request_id,
                server_frame::Msg::SessionList(SessionList {
                    sessions: vec![arc_proto::v1::SessionInfo {
                        id: "new".into(),
                        title: "Saved task title".into(),
                        provider: "codex".into(),
                        model: "recorded".into(),
                        ..Default::default()
                    }],
                }),
            )
            .await;
            wait.await.expect("metadata received before turn ends");
            reply(
                &mut turn,
                request.request_id,
                server_frame::Msg::StreamEnd(StreamEnd {
                    session_id: "new".into(),
                    ..Default::default()
                }),
            )
            .await;
        });
        let (turn_commands, turn_rx) = mpsc::unbounded_channel();
        let (metadata_commands, metadata_rx) = mpsc::unbounded_channel();
        let (events_tx, mut events) = mpsc::unbounded_channel();
        let turn_task = tokio::spawn(run(url.clone(), turn_rx, events_tx.clone()));
        let metadata_task = tokio::spawn(run_metadata(url, metadata_rx, events_tx));
        turn_commands
            .send(Command::Send {
                session_id: Some("new".into()),
                content: "hello".into(),
                attachments: Vec::new(),
            })
            .expect("send");
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::MemoryChanges {
                changes: vec![],
                revision: 0
            }
        );
        assert_eq!(next_event(&mut events).await, NetEvent::ReviewChanged(0));
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::ProjectsSeeded(vec![])
        );
        assert!(matches!(
            next_event(&mut events).await,
            NetEvent::Accepted { .. }
        ));
        metadata_commands.send(()).expect("list");
        let NetEvent::Sessions(sessions) = next_event(&mut events).await else {
            panic!("metadata before end")
        };
        assert_eq!(sessions[0].model, "recorded");
        let NetEvent::Sessions(sessions) = next_event(&mut events).await else {
            panic!("title refresh before end")
        };
        assert_eq!(sessions[0].title, "Saved task title");
        assert_eq!(sessions[0].model, "recorded");
        release.send(()).expect("release turn");
        assert!(matches!(
            next_event(&mut events).await,
            NetEvent::End { .. }
        ));
        server.await.expect("server");
        drop(turn_commands);
        drop(metadata_commands);
        turn_task.await.expect("turn task");
        metadata_task.await.expect("metadata task");
    }

    #[tokio::test]
    async fn jobs_and_history_remain_available_before_the_parent_stream_finishes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("address"));
        let (release, wait) = tokio::sync::oneshot::channel();
        let job = JobInfo {
            session_id: "job".into(),
            parent_session: "parent".into(),
            ..Default::default()
        };
        let expected = job.clone();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("browse");
            let mut browse = tokio_tungstenite::accept_async(socket)
                .await
                .expect("handshake");
            let subscription = expect_frame(&mut browse).await;
            assert!(matches!(
                subscription.msg,
                Some(client_frame::Msg::Subscribe(_))
            ));
            let changes = expect_frame(&mut browse).await;
            assert!(matches!(
                changes.msg,
                Some(client_frame::Msg::ListMemoryChanges(_))
            ));
            reply(
                &mut browse,
                changes.request_id,
                server_frame::Msg::MemoryChanges(MemoryChanges {
                    changes: vec![],
                    revision: 0,
                }),
            )
            .await;
            let review = expect_frame(&mut browse).await;
            reply(
                &mut browse,
                review.request_id,
                server_frame::Msg::MemoryReviewItems(MemoryReviewItems { items: vec![] }),
            )
            .await;
            let projects = expect_frame(&mut browse).await;
            reply(
                &mut browse,
                projects.request_id,
                server_frame::Msg::ProjectList(ProjectList { projects: vec![] }),
            )
            .await;

            let (socket, _) = listener.accept().await.expect("turn");
            let mut turn = tokio_tungstenite::accept_async(socket)
                .await
                .expect("handshake");
            let send = expect_frame(&mut turn).await;
            assert!(matches!(send.msg, Some(client_frame::Msg::SendMessage(_))));
            reply(
                &mut turn,
                send.request_id,
                server_frame::Msg::MessageAccepted(MessageAccepted {
                    session_id: "parent".into(),
                }),
            )
            .await;
            reply(
                &mut browse,
                subscription.request_id,
                server_frame::Msg::Notification(Notification {
                    event: Some(notification::Event::JobChanged(job.clone())),
                }),
            )
            .await;

            let list = expect_frame(&mut browse).await;
            assert!(matches!(list.msg, Some(client_frame::Msg::ListJobs(_))));
            reply(
                &mut browse,
                list.request_id,
                server_frame::Msg::JobList(JobList { jobs: vec![job] }),
            )
            .await;
            let history = expect_frame(&mut browse).await;
            assert!(
                matches!(&history.msg, Some(client_frame::Msg::FetchHistory(request)) if request.session_id == "job")
            );
            reply(
                &mut browse,
                history.request_id,
                server_frame::Msg::SessionHistory(arc_proto::v1::SessionHistory {
                    session_id: "job".into(),
                    ..Default::default()
                }),
            )
            .await;

            wait.await.expect("parent held open through history");
            reply(
                &mut turn,
                send.request_id,
                server_frame::Msg::Delta(Delta {
                    session_id: "parent".into(),
                    text: "parent continues".into(),
                }),
            )
            .await;
            reply(
                &mut turn,
                send.request_id,
                server_frame::Msg::StreamEnd(StreamEnd {
                    session_id: "parent".into(),
                    ..Default::default()
                }),
            )
            .await;
        });

        let (commands, rx) = mpsc::unbounded_channel();
        let (tx, mut events) = mpsc::unbounded_channel();
        let task = tokio::spawn(run(url, rx, tx));
        commands
            .send(Command::Send {
                session_id: Some("parent".into()),
                content: "dispatch".into(),
                attachments: vec![],
            })
            .expect("send");
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::MemoryChanges {
                changes: vec![],
                revision: 0
            }
        );
        assert_eq!(next_event(&mut events).await, NetEvent::ReviewChanged(0));
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::ProjectsSeeded(vec![])
        );
        assert_eq!(
            tokio::time::timeout(PATIENCE, events.recv())
                .await
                .expect("accepted before timeout")
                .expect("accepted"),
            NetEvent::Turn {
                session_id: Some("parent".into()),
                acknowledged: true,
                event: TurnEvent::Accepted {
                    session_id: "parent".into()
                },
            }
        );
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::JobChanged(expected.clone())
        );
        commands.send(Command::ListJobs).expect("jobs");
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::JobItems(vec![expected])
        );
        commands
            .send(Command::History {
                session_id: "job".into(),
            })
            .expect("history");
        assert!(
            matches!(next_event(&mut events).await, NetEvent::History { session_id, .. } if session_id == "job")
        );
        release.send(()).expect("release");
        assert_eq!(
            tokio::time::timeout(PATIENCE, events.recv())
                .await
                .expect("delta before timeout")
                .expect("delta"),
            NetEvent::Turn {
                session_id: Some("parent".into()),
                acknowledged: true,
                event: TurnEvent::Delta("parent continues".into()),
            }
        );
        assert!(matches!(
            next_event(&mut events).await,
            NetEvent::End { .. }
        ));
        drop(commands);
        task.await.expect("net task");
        server.await.expect("server");
    }

    // a daemon restart looks like: the same address answers, but a fresh
    // accept — the client must re-dial and re-subscribe on its own
    #[test]
    fn only_the_three_refusal_codes_mean_nothing_was_written() {
        for code in ["unknown_record", "memory_conflict", "unknown_deletion"] {
            assert!(definite_refusal(code), "{code} is a refusal");
        }
        for code in ["internal", "uncertain", "provider"] {
            assert!(!definite_refusal(code), "{code} may follow a durable write");
        }
    }

    #[tokio::test]
    async fn a_browsing_command_reconnects_after_the_daemon_restarts() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("local addr"));

        let job = JobInfo {
            session_id: "s-job".to_owned(),
            ..Default::default()
        };
        let job_for_server = job.clone();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept 1");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake 1");
            serve_subscription(&mut ws).await;
            let list = expect_frame(&mut ws).await;
            assert!(matches!(list.msg, Some(client_frame::Msg::ListSessions(_))));
            reply(
                &mut ws,
                list.request_id,
                server_frame::Msg::SessionList(SessionList { sessions: vec![] }),
            )
            .await;
            ws.close(None).await.expect("close conn 1");
            drop(ws);

            let (stream, _) = listener.accept().await.expect("accept 2");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake 2");
            serve_subscription(&mut ws).await;
            let jobs = expect_frame(&mut ws).await;
            assert!(matches!(jobs.msg, Some(client_frame::Msg::ListJobs(_))));
            reply(
                &mut ws,
                jobs.request_id,
                server_frame::Msg::JobList(JobList {
                    jobs: vec![job_for_server],
                }),
            )
            .await;
        });

        let (commands, command_rx) = mpsc::unbounded_channel();
        let (event_tx, mut events) = mpsc::unbounded_channel();
        tokio::spawn(run(url, command_rx, event_tx));

        commands.send(Command::List).expect("net task alive");
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::MemoryChanges {
                changes: vec![],
                revision: 0
            },
            "connecting seeds the bounded change history"
        );
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::ReviewChanged(0),
            "connecting seeds the review indicator before the command runs"
        );
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::ProjectsSeeded(vec![]),
            "connecting also seeds the project list for local matching"
        );
        assert_eq!(next_event(&mut events).await, NetEvent::Sessions(vec![]));
        assert!(
            matches!(next_event(&mut events).await, NetEvent::Disconnected { .. }),
            "the daemon closing the socket surfaces on its own, with no command in flight"
        );

        commands.send(Command::ListJobs).expect("net task alive");
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::MemoryChanges {
                changes: vec![],
                revision: 0
            },
            "the reconnect re-reads the change history"
        );
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::ReviewChanged(0),
            "the reconnect seeds the indicator again"
        );
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::ProjectsSeeded(vec![]),
            "the reconnect seeds the project list again too"
        );
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::Reconnected,
            "recovery is announced once the subscription is back"
        );
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::JobItems(vec![job]),
            "a browsing command, not a send, drove the reconnect"
        );

        tokio::time::timeout(PATIENCE, server)
            .await
            .expect("server finishes within PATIENCE")
            .expect("server task");
    }

    #[tokio::test]
    async fn a_send_refused_before_acceptance_returns_its_text() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("local addr"));

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept subscription");
            let mut subscription = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake");
            serve_subscription(&mut subscription).await;

            let (stream, _) = listener.accept().await.expect("accept send");
            let mut send = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake");
            let frame = expect_frame(&mut send).await;
            assert!(matches!(frame.msg, Some(client_frame::Msg::SendMessage(_))));
            reply(
                &mut send,
                frame.request_id,
                server_frame::Msg::Error(arc_proto::v1::Error {
                    code: "busy".to_owned(),
                    msg: "the session is already streaming".to_owned(),
                }),
            )
            .await;
        });

        let (commands, command_rx) = mpsc::unbounded_channel();
        let (event_tx, mut events) = mpsc::unbounded_channel();
        tokio::spawn(run(url, command_rx, event_tx));

        commands
            .send(Command::Send {
                session_id: Some("s-1".to_owned()),
                content: "one".to_owned(),
                attachments: Vec::new(),
            })
            .expect("net task alive");
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::MemoryChanges {
                changes: vec![],
                revision: 0
            }
        );
        assert_eq!(next_event(&mut events).await, NetEvent::ReviewChanged(0));
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::ProjectsSeeded(vec![])
        );
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::SendUnconfirmed {
                session_id: Some("s-1".to_owned()),
                content: "one".to_owned(),
                attachments: Vec::new(),
                code: "busy".to_owned(),
                msg: "the session is already streaming".to_owned(),
            },
            "a refusal before acceptance never claims the turn started"
        );

        tokio::time::timeout(PATIENCE, server)
            .await
            .expect("server finishes within PATIENCE")
            .expect("server task");
    }

    #[tokio::test]
    async fn a_steer_that_never_reaches_the_daemon_returns_its_picture() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("local addr"));
        drop(listener);
        let picture = arc_proto::v1::ImageAttachment {
            name: "screen.png".to_owned(),
            media_type: "image/png".to_owned(),
            data: b"\x89PNG\r\n\x1a\npicture".to_vec(),
        };

        let (commands, command_rx) = mpsc::unbounded_channel();
        let (event_tx, mut events) = mpsc::unbounded_channel();
        tokio::spawn(run_control(url, command_rx, event_tx));

        commands
            .send(Command::SendLive {
                session_id: "s-1".to_owned(),
                content: "look at this".to_owned(),
                attachments: vec![picture.clone()],
            })
            .expect("control task alive");
        let returned = next_event(&mut events).await;
        assert!(
            matches!(
                returned,
                NetEvent::SendUnconfirmed {
                    ref attachments,
                    ref code,
                    ..
                } if attachments == std::slice::from_ref(&picture) && code == "disconnected"
            ),
            "the picture comes back with the steer that never left: {returned:?}"
        );
    }

    // a restart while the terminal sits idle still comes back on its own
    #[tokio::test]
    async fn an_idle_daemon_restart_reconnects_without_a_command() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("local addr"));

        let (release, wait) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept 1");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake 1");
            serve_subscription(&mut ws).await;
            let list = expect_frame(&mut ws).await;
            assert!(matches!(list.msg, Some(client_frame::Msg::ListSessions(_))));
            reply(
                &mut ws,
                list.request_id,
                server_frame::Msg::SessionList(SessionList { sessions: vec![] }),
            )
            .await;
            ws.close(None).await.expect("close conn 1");
            drop(ws);

            let (stream, _) = listener.accept().await.expect("accept 2");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake 2");
            serve_subscription(&mut ws).await;
            assert!(
                tokio::time::timeout(Duration::from_millis(200), ws.next())
                    .await
                    .is_err(),
                "recovery resubscribes and asks for nothing else"
            );
            wait.await.expect("hold the recovery open");
        });

        let (commands, command_rx) = mpsc::unbounded_channel();
        let (event_tx, mut events) = mpsc::unbounded_channel();
        tokio::spawn(run(url, command_rx, event_tx));

        commands.send(Command::List).expect("net task alive");
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::MemoryChanges {
                changes: vec![],
                revision: 0
            }
        );
        assert_eq!(next_event(&mut events).await, NetEvent::ReviewChanged(0));
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::ProjectsSeeded(vec![])
        );
        assert_eq!(next_event(&mut events).await, NetEvent::Sessions(vec![]));
        assert!(
            matches!(next_event(&mut events).await, NetEvent::Disconnected { .. }),
            "the restart surfaces as a lost socket"
        );

        assert_eq!(
            next_event(&mut events).await,
            NetEvent::MemoryChanges {
                changes: vec![],
                revision: 0
            },
            "the retry re-dials and reseeds without a command"
        );
        assert_eq!(next_event(&mut events).await, NetEvent::ReviewChanged(0));
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::ProjectsSeeded(vec![])
        );
        assert_eq!(next_event(&mut events).await, NetEvent::Reconnected);
        if let Ok(event) = tokio::time::timeout(Duration::from_millis(200), events.recv()).await {
            panic!("recovery says nothing the app did not ask for: {event:?}");
        }
        release.send(()).expect("release the server");

        tokio::time::timeout(PATIENCE, server)
            .await
            .expect("server finishes within PATIENCE")
            .expect("server task");
    }

    #[tokio::test]
    async fn a_reconnect_keeps_retrying_after_a_failed_attempt() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("local addr"));

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept 1");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake 1");
            serve_subscription(&mut ws).await;
            let list = expect_frame(&mut ws).await;
            assert!(matches!(list.msg, Some(client_frame::Msg::ListSessions(_))));
            reply(
                &mut ws,
                list.request_id,
                server_frame::Msg::SessionList(SessionList { sessions: vec![] }),
            )
            .await;
            ws.close(None).await.expect("close conn 1");
            drop(ws);

            let (refused, _) = listener.accept().await.expect("accept 2");
            drop(refused);

            let (stream, _) = listener.accept().await.expect("accept 3");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake 3");
            serve_subscription(&mut ws).await;
        });

        let (commands, command_rx) = mpsc::unbounded_channel();
        let (event_tx, mut events) = mpsc::unbounded_channel();
        tokio::spawn(run(url, command_rx, event_tx));

        commands.send(Command::List).expect("net task alive");
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::MemoryChanges {
                changes: vec![],
                revision: 0
            }
        );
        assert_eq!(next_event(&mut events).await, NetEvent::ReviewChanged(0));
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::ProjectsSeeded(vec![])
        );
        assert_eq!(next_event(&mut events).await, NetEvent::Sessions(vec![]));
        assert!(matches!(
            next_event(&mut events).await,
            NetEvent::Disconnected { .. }
        ));

        assert_eq!(
            next_event(&mut events).await,
            NetEvent::MemoryChanges {
                changes: vec![],
                revision: 0
            },
            "a refused attempt is not the end of the retries"
        );
        assert_eq!(next_event(&mut events).await, NetEvent::ReviewChanged(0));
        assert!(
            matches!(next_event(&mut events).await, NetEvent::ProjectsSeeded(_)),
            "the retry that handshakes recovers"
        );
        assert_eq!(next_event(&mut events).await, NetEvent::Reconnected);

        tokio::time::timeout(PATIENCE, server)
            .await
            .expect("server finishes within PATIENCE")
            .expect("server task");
    }

    #[tokio::test]
    async fn a_reconnect_never_resends_a_dropped_send() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("local addr"));
        let picture = arc_proto::v1::ImageAttachment {
            name: "screen.png".to_owned(),
            media_type: "image/png".to_owned(),
            data: b"\x89PNG\r\n\x1a\npicture".to_vec(),
        };

        let (release, wait) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept subscription");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake");
            serve_subscription(&mut ws).await;

            let (stream, _) = listener.accept().await.expect("accept send");
            let mut send = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake");
            let frame = expect_frame(&mut send).await;
            assert!(matches!(frame.msg, Some(client_frame::Msg::SendMessage(_))));
            send.close(None).await.expect("close the send socket");
            drop(send);

            ws.close(None).await.expect("close the subscription");
            drop(ws);

            let (stream, _) = listener.accept().await.expect("accept reconnect");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake");
            serve_subscription(&mut ws).await;
            assert!(
                tokio::time::timeout(Duration::from_millis(200), ws.next())
                    .await
                    .is_err(),
                "an unconfirmed send is never replayed by recovery"
            );
            wait.await.expect("hold the recovery open");
        });

        let (commands, command_rx) = mpsc::unbounded_channel();
        let (event_tx, mut events) = mpsc::unbounded_channel();
        tokio::spawn(run(url, command_rx, event_tx));

        commands
            .send(Command::Send {
                session_id: Some("s-1".to_owned()),
                content: "one".to_owned(),
                attachments: vec![picture.clone()],
            })
            .expect("net task alive");
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::MemoryChanges {
                changes: vec![],
                revision: 0
            }
        );
        assert_eq!(next_event(&mut events).await, NetEvent::ReviewChanged(0));
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::ProjectsSeeded(vec![])
        );

        let mut restored = 0;
        let mut unconfirmed = false;
        let mut lost = false;
        while !(unconfirmed && lost) {
            match next_event(&mut events).await {
                NetEvent::SendUnconfirmed {
                    session_id,
                    content,
                    attachments,
                    code,
                    msg,
                } => {
                    assert_eq!(session_id.as_deref(), Some("s-1"));
                    assert_eq!(content, "one");
                    assert_eq!(code, "disconnected", "{msg}");
                    assert_eq!(attachments, std::slice::from_ref(&picture));
                    restored += 1;
                    unconfirmed = true;
                }
                NetEvent::Disconnected { .. } => lost = true,
                other => panic!("nothing may claim the send landed: {other:?}"),
            }
        }
        assert_eq!(restored, 1, "a picture comes back exactly once");

        assert_eq!(
            next_event(&mut events).await,
            NetEvent::MemoryChanges {
                changes: vec![],
                revision: 0
            }
        );
        assert_eq!(next_event(&mut events).await, NetEvent::ReviewChanged(0));
        assert!(matches!(
            next_event(&mut events).await,
            NetEvent::ProjectsSeeded(_)
        ));
        assert_eq!(next_event(&mut events).await, NetEvent::Reconnected);
        if let Ok(event) = tokio::time::timeout(Duration::from_millis(200), events.recv()).await {
            panic!("the dropped send produces no second attempt: {event:?}");
        }
        release.send(()).expect("release the server");

        tokio::time::timeout(PATIENCE, server)
            .await
            .expect("server finishes within PATIENCE")
            .expect("server task");
    }

    #[tokio::test]
    async fn a_projects_changed_notification_reseeds_the_project_list() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("local addr"));

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake");
            let subscription = expect_frame(&mut ws).await;
            assert!(matches!(
                subscription.msg,
                Some(client_frame::Msg::Subscribe(_))
            ));
            let changes = expect_frame(&mut ws).await;
            reply(
                &mut ws,
                changes.request_id,
                server_frame::Msg::MemoryChanges(MemoryChanges {
                    changes: vec![],
                    revision: 0,
                }),
            )
            .await;
            let review = expect_frame(&mut ws).await;
            reply(
                &mut ws,
                review.request_id,
                server_frame::Msg::MemoryReviewItems(MemoryReviewItems { items: vec![] }),
            )
            .await;
            let projects = expect_frame(&mut ws).await;
            reply(
                &mut ws,
                projects.request_id,
                server_frame::Msg::ProjectList(ProjectList { projects: vec![] }),
            )
            .await;
            let list = expect_frame(&mut ws).await;
            assert!(matches!(list.msg, Some(client_frame::Msg::ListSessions(_))));
            reply(
                &mut ws,
                list.request_id,
                server_frame::Msg::SessionList(SessionList { sessions: vec![] }),
            )
            .await;
            reply(
                &mut ws,
                subscription.request_id,
                server_frame::Msg::Notification(Notification {
                    event: Some(notification::Event::ProjectsChanged(ProjectList {
                        projects: vec![arc_proto::v1::ProjectInfo {
                            name: "arc".to_owned(),
                            description: "harness".to_owned(),
                            root: "/home/bogdan/arc".to_owned(),
                        }],
                    })),
                }),
            )
            .await;
        });

        let (commands, command_rx) = mpsc::unbounded_channel();
        let (event_tx, mut events) = mpsc::unbounded_channel();
        tokio::spawn(run(url, command_rx, event_tx));

        commands.send(Command::List).expect("net task alive");
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::MemoryChanges {
                changes: vec![],
                revision: 0
            }
        );
        assert_eq!(next_event(&mut events).await, NetEvent::ReviewChanged(0));
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::ProjectsSeeded(vec![])
        );
        assert_eq!(next_event(&mut events).await, NetEvent::Sessions(vec![]));
        let NetEvent::ProjectsSeeded(projects) = next_event(&mut events).await else {
            panic!("a runtime reload reseeds the projects")
        };
        assert_eq!(projects[0].name, "arc");
        assert_eq!(projects[0].root, "/home/bogdan/arc");

        tokio::time::timeout(PATIENCE, server)
            .await
            .expect("server finishes within PATIENCE")
            .expect("server task");
    }

    #[tokio::test]
    async fn run_control_sends_cancel_turn_and_surfaces_a_refusal() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("local addr"));

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake");
            let frame = expect_frame(&mut ws).await;
            assert!(
                matches!(
                    &frame.msg,
                    Some(client_frame::Msg::CancelTurn(c)) if c.session_id == "s-idle"
                ),
                "got: {:?}",
                frame.msg
            );
            reply(
                &mut ws,
                frame.request_id,
                server_frame::Msg::Error(arc_proto::v1::Error {
                    code: "no_turn".to_owned(),
                    msg: "no turn is running on session s-idle".to_owned(),
                }),
            )
            .await;
        });

        let (commands, command_rx) = mpsc::unbounded_channel();
        let (event_tx, mut events) = mpsc::unbounded_channel();
        tokio::spawn(run_control(url, command_rx, event_tx));

        commands
            .send(Command::CancelTurn {
                session_id: "s-idle".to_owned(),
            })
            .expect("control task alive");
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::RequestFailed {
                code: "no_turn".to_owned(),
                msg: "no turn is running on session s-idle".to_owned(),
            }
        );

        tokio::time::timeout(PATIENCE, server)
            .await
            .expect("server finishes within PATIENCE")
            .expect("server task");
    }

    #[tokio::test]
    async fn a_send_live_queued_into_a_running_turn_emits_only_accepted_and_a_queued_end() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("local addr"));

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake");
            let frame = expect_frame(&mut ws).await;
            assert!(
                matches!(
                    &frame.msg,
                    Some(client_frame::Msg::SendMessage(m)) if m.session_id == "s-1"
                ),
                "got: {:?}",
                frame.msg
            );
            reply(
                &mut ws,
                frame.request_id,
                server_frame::Msg::MessageAccepted(MessageAccepted {
                    session_id: "s-1".to_owned(),
                }),
            )
            .await;
            reply(
                &mut ws,
                frame.request_id,
                server_frame::Msg::StreamEnd(StreamEnd {
                    session_id: "s-1".to_owned(),
                    queued: true,
                    ..Default::default()
                }),
            )
            .await;
        });

        let (commands, command_rx) = mpsc::unbounded_channel();
        let (event_tx, mut events) = mpsc::unbounded_channel();
        tokio::spawn(run_control(url, command_rx, event_tx));

        commands
            .send(Command::SendLive {
                session_id: "s-1".to_owned(),
                content: "no, use GPIO 4".to_owned(),
                attachments: Vec::new(),
            })
            .expect("control task alive");

        assert_eq!(
            next_event(&mut events).await,
            NetEvent::Accepted {
                session_id: "s-1".to_owned()
            }
        );
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::End {
                partial: false,
                input_tokens: 0,
                output_tokens: 0,
                step_capped: false,
                grounding_json: String::new(),
                queued: true,
            },
            "the real reply streams on whichever request holds the live turn"
        );

        tokio::time::timeout(PATIENCE, server)
            .await
            .expect("server finishes within PATIENCE")
            .expect("server task");
    }

    #[tokio::test]
    async fn a_send_live_with_picture_streams_on_its_own_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("local addr"));
        let attachment = arc_proto::v1::ImageAttachment {
            name: "screen.png".to_owned(),
            media_type: "image/png".to_owned(),
            data: b"\x89PNG\r\n\x1a\npicture".to_vec(),
        };
        let expected = attachment.clone();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("handshake");
            let frame = expect_frame(&mut ws).await;
            assert!(matches!(
                &frame.msg,
                Some(client_frame::Msg::SendMessage(m))
                    if m.session_id == "s-1" && m.attachments == [expected]
            ));
            reply(
                &mut ws,
                frame.request_id,
                server_frame::Msg::MessageAccepted(MessageAccepted {
                    session_id: "s-1".to_owned(),
                }),
            )
            .await;
            reply(
                &mut ws,
                frame.request_id,
                server_frame::Msg::Delta(Delta {
                    session_id: "s-1".to_owned(),
                    text: "on it".to_owned(),
                }),
            )
            .await;
            reply(
                &mut ws,
                frame.request_id,
                server_frame::Msg::StreamEnd(StreamEnd {
                    session_id: "s-1".to_owned(),
                    queued: false,
                    ..Default::default()
                }),
            )
            .await;
        });

        let (commands, command_rx) = mpsc::unbounded_channel();
        let (event_tx, mut events) = mpsc::unbounded_channel();
        tokio::spawn(run_control(url, command_rx, event_tx));

        commands
            .send(Command::SendLive {
                session_id: "s-1".to_owned(),
                content: "one more thing".to_owned(),
                attachments: vec![attachment.clone()],
            })
            .expect("control task alive");

        assert_eq!(
            next_event(&mut events).await,
            NetEvent::AttachmentsAccepted(vec![attachment])
        );
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::Accepted {
                session_id: "s-1".to_owned()
            }
        );
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::Delta("on it".to_owned())
        );
        assert_eq!(
            next_event(&mut events).await,
            NetEvent::End {
                partial: false,
                input_tokens: 0,
                output_tokens: 0,
                step_capped: false,
                grounding_json: String::new(),
                queued: false,
            },
            "the previous turn had just ended, so this one runs and streams for real"
        );

        tokio::time::timeout(PATIENCE, server)
            .await
            .expect("server finishes within PATIENCE")
            .expect("server task");
    }
}
