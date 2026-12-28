#![allow(
    clippy::cast_precision_loss,
    clippy::implicit_hasher,
    clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::must_use_candidate,
    clippy::needless_raw_string_hashes,
    clippy::struct_excessive_bools,
    clippy::too_many_lines
)]

mod activity;
mod app;
mod herdr;
mod markdown;
mod net;
mod rex;
mod syntax;
mod theme;
mod ui;

use std::io::Write as _;
use std::time::Duration;

use anyhow::Result;
use base64::Engine as _;
use crossterm::cursor::SetCursorStyle;
use crossterm::event::{
    DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture, Event,
    EventStream, KeyEventKind, MouseButton, MouseEventKind,
};
use futures::StreamExt as _;
use tokio::sync::mpsc;

use crate::app::{App, Command, Mode, NetEvent, Status};

const DEFAULT_URL: &str = "ws://127.0.0.1:8787";

const USAGE: &str = "\
usage: arc [--addr ws://host:port]

options:
  --addr <url>   daemon to connect to (default: ws://127.0.0.1:8787)
  -h, --help     print this message

keys:
  insert mode    enter sends; ctrl-j adds a newline; esc leaves
  normal mode    ctrl-n new session; ctrl-p sessions
                 / filters; enter opens the match
                 v/V selects; y yanks; :compact compacts
                 j/k scroll; ctrl-u/ctrl-d page; gg/G top/end
                 Tab or :model picks model and thinking; ? help
  running turn   type to steer; esc esc stops from insert mode
  attachments    :attach <path>; :attach clear
  any mode       ctrl-o toggles session details; pageup/pagedown scroll; ctrl-c quits";

#[tokio::main]
async fn main() -> Result<()> {
    let Some(url) = url_from_args()? else {
        println!("{USAGE}");
        return Ok(());
    };
    let terminal = ratatui::init();
    let _ = crossterm::execute!(std::io::stdout(), EnableBracketedPaste);
    let mut reporter = herdr::Reporter::from_env();
    let result = run(terminal, url, reporter.as_mut()).await;
    let _ = crossterm::execute!(
        std::io::stdout(),
        DisableMouseCapture,
        DisableBracketedPaste
    );
    ratatui::restore();
    let _ = crossterm::execute!(std::io::stdout(), SetCursorStyle::DefaultUserShape);
    if let Some(reporter) = reporter {
        reporter.shutdown().await;
    }
    result
}

fn url_from_args() -> Result<Option<String>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [] => Ok(Some(DEFAULT_URL.to_owned())),
        [flag] if flag == "-h" || flag == "--help" => Ok(None),
        [flag, url] if flag == "--addr" => Ok(Some(url.clone())),
        _ => anyhow::bail!("{USAGE}"),
    }
}

fn is_local(url: &str) -> bool {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let host = match rest.strip_prefix('[') {
        Some(bracketed) => bracketed.split(']').next().unwrap_or(""),
        None => rest.split(['/', ':']).next().unwrap_or(""),
    };
    matches!(host, "127.0.0.1" | "localhost" | "::1")
}

fn launch_dir(url: &str) -> Option<std::path::PathBuf> {
    if !is_local(url) {
        return None;
    }
    std::fs::canonicalize(std::env::current_dir().ok()?).ok()
}

async fn run(
    mut terminal: ratatui::DefaultTerminal,
    url: String,
    mut reporter: Option<&mut herdr::Reporter>,
) -> Result<()> {
    let mut app = App::new();
    app.set_launch_dir(launch_dir(&url));
    let mut rex = rex::Reporter::from_env();

    let (commands, command_rx) = mpsc::unbounded_channel();
    let (control_commands, control_command_rx) = mpsc::unbounded_channel();
    let (metadata_commands, metadata_command_rx) = mpsc::unbounded_channel();
    let (status_session, status_rx) = tokio::sync::watch::channel(None);
    let (event_tx, mut events) = mpsc::unbounded_channel();
    tokio::spawn(net::run(url.clone(), command_rx, event_tx.clone()));
    tokio::spawn(net::run_control(
        url.clone(),
        control_command_rx,
        event_tx.clone(),
    ));
    tokio::spawn(net::run_status(url.clone(), status_rx, event_tx.clone()));
    tokio::spawn(net::run_metadata(url, metadata_command_rx, event_tx));

    let _ = commands.send(Command::List);
    let _ = metadata_commands.send(());

    let mut keys = EventStream::new();
    let mut cursor = Mode::Insert;
    set_cursor_style(cursor);

    let mut clock = display_clock();
    let mut usage_clock = tokio::time::interval(Duration::from_secs(1));
    usage_clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut view = ui::View::default();
    let mut tick = false;

    while !app.quit {
        if let Some(rex) = &mut rex
            && (!tick || rex.waiting_for_disconnect())
        {
            rex.update(&app);
        }
        if let Some(reporter) = reporter.as_deref_mut() {
            let title = app
                .session_id
                .as_ref()
                .and_then(|id| app.sessions.iter().find(|s| s.id == *id))
                .map_or("", |s| s.title.as_str());
            reporter.update(app.status, title);
        }
        status_session.send_if_modified(|id| {
            if *id == app.session_id {
                return false;
            }
            id.clone_from(&app.session_id);
            true
        });
        terminal.draw(|frame| ui::draw(frame, &mut app, &mut view, tick))?;
        tick = false;
        let status_open = matches!(app.overlay, app::Overlay::SessionStatus);

        let command = tokio::select! {
            key = keys.next() => match key {
                Some(Ok(Event::Key(key))) if key.kind == KeyEventKind::Press => app.on_key(key),
                Some(Ok(Event::Paste(text))) => app.on_paste(&text),
                Some(Ok(Event::Mouse(mouse))) if app.mode == Mode::Visual => {
                    match mouse.kind {
                        MouseEventKind::Down(MouseButton::Left) if app.overlay == app::Overlay::None => {
                            if let Some(index) = view.group_at(mouse.column, mouse.row) {
                                app.toggle_group(index);
                            }
                        }
                        MouseEventKind::ScrollUp | MouseEventKind::ScrollDown => {
                            app.on_scroll(mouse.kind == MouseEventKind::ScrollUp, 3);
                        }
                        _ => continue,
                    }
                    None
                }
                Some(Ok(_)) => None,
                Some(Err(error)) => return Err(error.into()),
                None => break,
            },
            event = events.recv() => match event {
                Some(event) => {
                    if matches!(&event, NetEvent::End { .. } | NetEvent::Compacted { .. })
                        || matches!(&event, NetEvent::Turn { session_id, event: arc_core::client::TurnEvent::End { .. }, .. } if session_id == &app.session_id)
                        || matches!(&event, NetEvent::SessionAppended { session_id } if app.session_id.as_ref() == Some(session_id))
                    {
                        let _ = status_session.send(app.session_id.clone());
                    }
                    if needs_session_metadata(&app, &event) {
                        metadata_commands.send(()).expect("metadata task alive");
                    }
                    if matches!(&event, NetEvent::Reconnected) {
                        metadata_commands.send(()).expect("metadata task alive");
                        let _ = status_session.send(app.session_id.clone());
                    }
                    app.on_net(event)
                },
                None => anyhow::bail!("the connection task died"),
            },
            _ = clock.tick(), if view.animating() && app.overlay == app::Overlay::None => {
                tick = true;
                None
            },
            _ = usage_clock.tick(), if (status_open && app.status == Status::Streaming)
                || rex.as_ref().is_some_and(rex::Reporter::waiting_for_disconnect) => {
                tick = true;
                None
            },
        };

        if !status_open && matches!(app.overlay, app::Overlay::SessionStatus) {
            let _ = status_session.send(app.session_id.clone());
        }
        match command {
            Some(Command::Yank(text)) => yank(&text),
            Some(command @ (Command::CancelTurn { .. } | Command::SendLive { .. })) => {
                control_commands.send(command).expect("control task alive");
            }
            Some(command) => commands.send(command).expect("connection task alive"),
            None => {}
        }
        if app.mode != cursor {
            if app.mode == Mode::Visual {
                crossterm::execute!(std::io::stdout(), EnableMouseCapture)?;
            } else if cursor == Mode::Visual {
                crossterm::execute!(std::io::stdout(), DisableMouseCapture)?;
            }
            cursor = app.mode;
            set_cursor_style(cursor);
        }
    }
    Ok(())
}

fn display_clock() -> tokio::time::Interval {
    let mut clock = tokio::time::interval(Duration::from_millis(100));
    // Idle time must not become a backlog of redraws.
    clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    clock
}

fn needs_session_metadata(app: &App, event: &NetEvent) -> bool {
    if matches!(
        event,
        NetEvent::SessionAppended { .. } | NetEvent::Rewound(_)
    ) {
        return true;
    }
    let (NetEvent::Turn {
        event: arc_core::client::TurnEvent::Accepted { session_id },
        ..
    }
    | NetEvent::Accepted { session_id }
    | NetEvent::SessionCreated { session_id }) = event
    else {
        return false;
    };
    !app.sessions.iter().any(|session| session.id == *session_id)
}

// OSC 52 to the same stdout ratatui draws through, not a separate handle
fn yank(text: &str) {
    let encoded = base64::engine::general_purpose::STANDARD.encode(text);
    let mut out = std::io::stdout();
    let _ = crossterm::execute!(
        out,
        crossterm::style::Print(format!("\x1b]52;c;{encoded}\x07"))
    );
    let _ = out.flush();
}

fn set_cursor_style(mode: Mode) {
    let style = match mode {
        Mode::Insert | Mode::Cmd => SetCursorStyle::SteadyBar,
        Mode::Normal | Mode::Visual | Mode::Rewind => SetCursorStyle::SteadyBlock,
    };
    let mut out = std::io::stdout();
    let _ = crossterm::execute!(out, style);
    let _ = out.flush();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn display_clock_skips_idle_days_without_bursting() {
        use futures::FutureExt as _;

        let mut clock = display_clock();
        clock.tick().await;
        for idle in [
            Duration::from_secs(3 * 24 * 60 * 60),
            Duration::from_secs(60),
        ] {
            tokio::time::advance(idle).await;
            assert!(clock.tick().now_or_never().is_some());
            assert!(clock.tick().now_or_never().is_none());
            tokio::time::advance(Duration::from_millis(100)).await;
            assert!(clock.tick().now_or_never().is_some());
            assert!(clock.tick().now_or_never().is_none());
        }
    }

    #[test]
    fn session_identity_events_refresh_only_missing_recorded_metadata() {
        for event in [
            NetEvent::Accepted {
                session_id: "new".into(),
            },
            NetEvent::SessionCreated {
                session_id: "new".into(),
            },
        ] {
            let mut app = App::new();
            assert!(needs_session_metadata(&app, &event));
            app.on_net(event.clone());
            assert!(needs_session_metadata(&app, &event));
            app.on_net(NetEvent::Sessions(vec![arc_proto::v1::SessionInfo {
                id: "new".into(),
                provider: "recorded-provider".into(),
                model: "recorded-model".into(),
                ..Default::default()
            }]));
            assert!(!needs_session_metadata(&app, &event));
            assert_eq!(app.sessions[0].model, "recorded-model");
            app.sessions[0].model.clear();
            assert!(!needs_session_metadata(&app, &event));
        }
        assert!(!needs_session_metadata(
            &App::new(),
            &NetEvent::Delta("text".into())
        ));
    }

    #[test]
    fn a_remote_address_yields_no_launch_dir() {
        assert_eq!(launch_dir("ws://100.64.0.1:8787"), None);
    }
}
