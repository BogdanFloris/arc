use std::path::PathBuf;

use serde_json::json;
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _};
use tokio::net::UnixStream;
use tokio::sync::mpsc;

use crate::app::Status;

pub struct Reporter {
    tx: mpsc::Sender<(Status, String)>,
    task: tokio::task::JoinHandle<()>,
    last: Option<(Status, String)>,
}

impl Reporter {
    pub fn from_env() -> Option<Self> {
        let pane = std::env::var("HERDR_PANE_ID")
            .ok()
            .filter(|v| !v.is_empty())?;
        let path = socket_path(
            std::env::var("HERDR_SOCKET_PATH").ok(),
            std::env::var("HERDR_SESSION").ok(),
            std::env::var("XDG_CONFIG_HOME").ok(),
            std::env::var("HOME").ok(),
        )?;
        Some(Self::start(path, pane))
    }

    fn start(path: PathBuf, pane: String) -> Self {
        let (tx, rx) = mpsc::channel(16);
        Self {
            tx,
            task: tokio::spawn(pump(path, pane, rx)),
            last: None,
        }
    }

    pub fn update(&mut self, status: Status, title: &str) {
        if self
            .last
            .as_ref()
            .is_some_and(|(s, t)| *s == status && t == title)
        {
            return;
        }
        let next = (status, title.to_owned());
        if self.tx.try_send(next.clone()).is_ok() {
            self.last = Some(next);
        }
    }

    pub async fn shutdown(self) {
        drop(self.tx);
        let _ = tokio::time::timeout(std::time::Duration::from_millis(500), self.task).await;
    }
}

async fn pump(path: PathBuf, pane: String, mut rx: mpsc::Receiver<(Status, String)>) {
    let mut seq = unix_millis();
    let mut state = None;
    let mut title = String::new();
    while let Some((status, next)) = rx.recv().await {
        if state != Some(status) {
            // Herdr derives completion notifications from working -> idle.
            let wire = match status {
                Status::Streaming => "working",
                Status::Idle => "idle",
                Status::Reconnecting => "blocked",
            };
            report(
                &path,
                &pane,
                &mut seq,
                "pane.report_agent",
                json!({"state":wire}),
            )
            .await;
            state = Some(status);
        }
        if title != next {
            report(
                &path,
                &pane,
                &mut seq,
                "pane.report_metadata",
                metadata(&next),
            )
            .await;
            title = next;
        }
    }
    if !title.is_empty() {
        report(&path, &pane, &mut seq, "pane.report_metadata", metadata("")).await;
    }
    report(&path, &pane, &mut seq, "pane.release_agent", json!({})).await;
}

fn metadata(title: &str) -> serde_json::Value {
    json!({"title": (!title.is_empty()).then_some(title), "clear_title": title.is_empty()})
}

async fn report(
    path: &std::path::Path,
    pane: &str,
    seq: &mut u64,
    method: &str,
    mut params: serde_json::Value,
) {
    *seq += 1;
    params["pane_id"] = json!(pane);
    params["source"] = json!("custom:arc");
    params["agent"] = json!("arc");
    params["seq"] = json!(*seq);
    let line = json!({"id": format!("arc-{seq}"), "method": method, "params":params});
    request(path, &format!("{line}\n")).await;
}

fn unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(0))
}

fn socket_path(
    explicit: Option<String>,
    session: Option<String>,
    xdg_config: Option<String>,
    home: Option<String>,
) -> Option<PathBuf> {
    if let Some(path) = explicit.filter(|v| !v.is_empty()) {
        return Some(path.into());
    }
    let config = match xdg_config.filter(|v| !v.is_empty()) {
        Some(xdg) => PathBuf::from(xdg),
        None => PathBuf::from(home.filter(|v| !v.is_empty())?).join(".config"),
    }
    .join("herdr");
    Some(match session.filter(|v| !v.is_empty()) {
        Some(session) => config.join("sessions").join(session).join("herdr.sock"),
        None => config.join("herdr.sock"),
    })
}

async fn request(path: &std::path::Path, line: &str) {
    let mut stream = match UnixStream::connect(path).await {
        Ok(stream) => stream,
        Err(error) => {
            tracing::debug!(%error, "herdr socket connect failed");
            return;
        }
    };
    if stream.write_all(line.as_bytes()).await.is_err() {
        return;
    }
    let mut reply = String::new();
    let mut reader = tokio::io::BufReader::new(stream);
    let read = reader.read_line(&mut reply);
    if tokio::time::timeout(std::time::Duration::from_secs(1), read)
        .await
        .is_ok()
        && reply.contains("\"error\"")
    {
        tracing::debug!(%reply, "herdr rejected a report");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn pane_tracks_turns_and_is_released_on_exit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("herdr.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let mut reporter = Reporter::start(path, "w1:p2".into());
        reporter.update(Status::Idle, "");
        reporter.update(Status::Streaming, "Test");
        reporter.update(Status::Streaming, "Test");
        reporter.update(Status::Idle, "Test");
        let shutdown = tokio::spawn(reporter.shutdown());
        let mut previous = 0;
        for (method, key, value) in [
            ("pane.report_agent", "state", json!("idle")),
            ("pane.report_agent", "state", json!("working")),
            ("pane.report_metadata", "title", json!("Test")),
            ("pane.report_agent", "state", json!("idle")),
            ("pane.report_metadata", "clear_title", json!(true)),
            ("pane.release_agent", "agent", json!("arc")),
        ] {
            let (socket, _) =
                tokio::time::timeout(std::time::Duration::from_secs(2), listener.accept())
                    .await
                    .unwrap()
                    .unwrap();
            let mut reader = tokio::io::BufReader::new(socket);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let report: serde_json::Value = serde_json::from_str(&line).unwrap();
            assert_eq!(report["method"], method);
            let params = &report["params"];
            assert_eq!(params["agent"], "arc");
            assert_eq!(params["pane_id"], "w1:p2");
            assert_eq!(params["source"], "custom:arc");
            assert_eq!(params[key], value);
            let seq = params["seq"].as_u64().unwrap();
            assert!(seq > previous);
            previous = seq;
            reader.get_mut().write_all(b"{}\n").await.unwrap();
        }
        shutdown.await.unwrap();
    }

    #[test]
    fn the_socket_resolves_explicit_then_session_then_default() {
        let explicit = socket_path(
            Some("/run/h.sock".into()),
            None,
            None,
            Some("/home/b".into()),
        );
        assert_eq!(explicit, Some(PathBuf::from("/run/h.sock")));

        let session = socket_path(None, Some("work".into()), None, Some("/home/b".into()));
        assert_eq!(
            session,
            Some(PathBuf::from(
                "/home/b/.config/herdr/sessions/work/herdr.sock"
            ))
        );

        let default = socket_path(None, None, Some("/xdg".into()), Some("/home/b".into()));
        assert_eq!(default, Some(PathBuf::from("/xdg/herdr/herdr.sock")));

        assert_eq!(socket_path(None, None, None, None), None);
    }
}
