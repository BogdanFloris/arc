use std::io::{self, Write};
use std::time::Duration;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use tokio::time::Instant;

use crate::app::{App, Status, TurnNotice};

const DISCONNECT_GRACE: Duration = Duration::from_secs(10);

pub struct Reporter<W: Write> {
    out: W,
    title: String,
    last: Option<(&'static str, String)>,
    disconnected: Option<Instant>,
}

impl Reporter<io::Stdout> {
    pub fn from_env() -> Option<Self> {
        (std::env::var("TERM_PROGRAM").as_deref() == Ok("rex")).then(|| Self::new(io::stdout()))
    }
}

impl<W: Write> Reporter<W> {
    fn new(out: W) -> Self {
        Self {
            out,
            title: String::new(),
            last: None,
            disconnected: None,
        }
    }

    pub fn waiting_for_disconnect(&self) -> bool {
        self.disconnected.is_some() && !matches!(self.last, Some(("error", _)))
    }

    pub fn update(&mut self, app: &App) {
        let session = app
            .session_id
            .as_ref()
            .and_then(|id| app.sessions.iter().find(|s| &s.id == id));
        let name = session.map_or("", |s| s.title.trim());
        let mut title = single_line(name, 192);
        if title.is_empty() {
            title = "arc".into();
        }
        let title_changed = self.title != title;
        if title_changed {
            let _ = write!(self.out, "\x1b]2;{title}\x1b\\");
            self.title = title;
        }
        let (state, msg) = if app.status == Status::Reconnecting {
            let since = self.disconnected.get_or_insert_with(Instant::now);
            if since.elapsed() < DISCONNECT_GRACE {
                if title_changed {
                    let _ = self.out.flush();
                }
                return;
            }
            ("error", "Disconnected from arcd")
        } else {
            self.disconnected = None;
            let remote = app
                .session_id
                .as_ref()
                .and_then(|id| app.session_status.get(id))
                .and_then(|s| s.turn_running);
            match &app.turn_notice {
                _ if app.status == Status::Streaming => ("working", self.title.as_str()),
                Some(TurnNotice::Done(text)) => ("done", text.as_str()),
                Some(TurnNotice::Error(text)) => ("error", text.as_str()),
                None if remote == Some(true) => ("working", self.title.as_str()),
                None => ("idle", ""),
            }
        };
        let msg = single_line(msg, 2048);
        if self
            .last
            .as_ref()
            .is_some_and(|(s, m)| *s == state && *m == msg)
        {
            if title_changed {
                let _ = self.out.flush();
            }
            return;
        }
        let _ = write!(self.out, "\x1b]7501;state={state}:app=arc");
        if !msg.is_empty() {
            let _ = write!(self.out, ":msg={}", STANDARD.encode(&msg));
        }
        let _ = self.out.write_all(b"\x1b\\");
        let _ = self.out.flush();
        self.last = Some((state, msg));
    }
}

impl<W: Write> Drop for Reporter<W> {
    fn drop(&mut self) {
        let _ = self
            .out
            .write_all(b"\x1b]7501;state=clear\x1b\\\x1b]2;\x1b\\");
        let _ = self.out.flush();
    }
}

fn single_line(text: &str, limit: usize) -> String {
    let mut line = String::new();
    for c in text.lines().next().unwrap_or_default().trim().chars() {
        if line.len() + c.len_utf8() > limit {
            break;
        }
        if !c.is_control() {
            line.push(c);
        }
    }
    line
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::NetEvent;
    use arc_proto::v1::{SessionInfo, SessionStatus};
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    fn accepted() -> NetEvent {
        NetEvent::Accepted {
            session_id: "s".into(),
        }
    }

    fn end(queued: bool, partial: bool) -> NetEvent {
        NetEvent::End {
            partial,
            queued,
            input_tokens: 0,
            output_tokens: 0,
            step_capped: false,
            grounding_json: String::new(),
        }
    }

    fn sessions(title: &str) -> NetEvent {
        NetEvent::Sessions(vec![SessionInfo {
            id: "s".into(),
            title: title.into(),
            ..Default::default()
        }])
    }

    #[test]
    fn reports_title_and_unseen_result_once_per_turn() {
        let mut app = App::new();
        let mut bytes = Vec::new();
        {
            let mut rex = Reporter::new(&mut bytes);
            rex.update(&app);
            app.on_net(sessions("Fix parser"));
            app.on_net(accepted());
            rex.update(&app);
            app.on_net(NetEvent::Delta("Fixed the parser.\nDetails".into()));
            app.on_net(accepted());
            app.on_net(end(true, false));
            rex.update(&app);
            app.on_net(end(false, false));
            rex.update(&app);
            app.on_net(sessions("Parser tests"));
            rex.update(&app);
            app.on_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
            rex.update(&app);
            app.on_net(accepted());
            rex.update(&app);
            app.on_net(NetEvent::Failed {
                code: "provider".into(),
                msg: "Request failed\nDetails".into(),
            });
            rex.update(&app);
            app.on_paste("next");
            rex.update(&app);
        }
        let output = String::from_utf8(bytes).unwrap();
        assert_eq!(
            output,
            concat!(
                "\x1b]2;arc\x1b\\\x1b]7501;state=idle:app=arc\x1b\\",
                "\x1b]2;Fix parser\x1b\\\x1b]7501;state=working:app=arc:msg=Rml4IHBhcnNlcg==\x1b\\",
                "\x1b]7501;state=done:app=arc:msg=Rml4ZWQgdGhlIHBhcnNlci4=\x1b\\",
                "\x1b]2;Parser tests\x1b\\\x1b]7501;state=idle:app=arc\x1b\\",
                "\x1b]7501;state=working:app=arc:msg=UGFyc2VyIHRlc3Rz\x1b\\",
                "\x1b]7501;state=error:app=arc:msg=UmVxdWVzdCBmYWlsZWQ=\x1b\\",
                "\x1b]7501;state=idle:app=arc\x1b\\\x1b]7501;state=clear\x1b\\\x1b]2;\x1b\\",
            )
        );
    }

    #[test]
    fn follows_the_selected_session_and_an_already_running_turn() {
        let mut app = App::new();
        app.session_id = Some("s".into());
        app.on_net(sessions("Parser"));
        let mut rex = Reporter::new(Vec::new());
        rex.update(&app);
        assert_eq!(rex.title, "Parser");
        app.on_net(NetEvent::SessionStatus(SessionStatus {
            session_id: "s".into(),
            turn_running: Some(true),
            ..Default::default()
        }));
        rex.update(&app);
        assert_eq!(rex.last, Some(("working", "Parser".into())));
        app.on_key(KeyEvent::new(KeyCode::Char('n'), KeyModifiers::CONTROL));
        rex.update(&app);
        assert_eq!(rex.title, "arc");
        assert_eq!(rex.last, Some(("idle", String::new())));
        assert!(!std::str::from_utf8(&rex.out).unwrap().contains("done"));
    }

    #[test]
    fn cancellation_and_history_do_not_report_done() {
        let mut app = App::new();
        let mut rex = Reporter::new(Vec::new());
        app.on_net(accepted());
        app.on_net(NetEvent::SessionStatus(SessionStatus {
            session_id: "s".into(),
            turn_running: Some(true),
            ..Default::default()
        }));
        rex.update(&app);
        app.on_net(NetEvent::Delta("unfinished".into()));
        app.on_net(end(false, true));
        rex.update(&app);
        app.on_net(NetEvent::History {
            session_id: "s".into(),
            entries: vec![],
        });
        rex.update(&app);
        assert_eq!(rex.last, Some(("idle", String::new())));
        assert!(!std::str::from_utf8(&rex.out).unwrap().contains("done"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_brief_disconnect_stays_quiet() {
        let mut app = App::new();
        let mut rex = Reporter::new(Vec::new());
        rex.update(&app);
        app.on_net(NetEvent::Disconnected {
            reason: "closed".into(),
        });
        rex.update(&app);
        assert!(rex.waiting_for_disconnect());
        tokio::time::advance(Duration::from_secs(9)).await;
        rex.update(&app);
        assert_eq!(rex.last, Some(("idle", String::new())));
        tokio::time::advance(Duration::from_secs(1)).await;
        rex.update(&app);
        assert!(!rex.waiting_for_disconnect());
        assert_eq!(rex.last, Some(("error", "Disconnected from arcd".into())));
        app.on_net(NetEvent::Reconnected);
        rex.update(&app);
        assert_eq!(rex.last, Some(("idle", String::new())));
    }

    #[test]
    fn limits_are_bytes_and_titles_cannot_emit_terminal_commands() {
        let mut app = App::new();
        app.on_net(accepted());
        app.on_net(sessions(&format!(
            "\x1b]2;\x07\u{9c}{}\nignored",
            "🦀".repeat(50)
        )));
        let mut rex = Reporter::new(Vec::new());
        rex.update(&app);
        assert_eq!(rex.title, format!("]2;{}", "🦀".repeat(47)));
        assert_eq!(single_line(&"日".repeat(700), 2048).len(), 2046);
    }
}
