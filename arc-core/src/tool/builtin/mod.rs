pub mod cancel_job;
pub mod continue_job;
pub mod dispatch;
pub mod memory;
pub mod sessions;
pub mod web;

use std::sync::Arc;

use cancel_job::CancelJob;
use continue_job::ContinueJob;
use dispatch::Dispatch;
use memory::{MemoryRead, MemorySearch, MemorySupersede, MemoryWrite};
use sessions::{SessionRead, SessionsSearch};
use web::{WebFetch, WebSearch};

use crate::archive::Archive;
use crate::tool::Tool;

/// The builtin source: memory, the archive, the clock, dispatch,
pub fn tools(
    archive: Arc<Archive>,
    projects: Vec<(String, String)>,
    scratch: Option<String>,
) -> Vec<Box<dyn Tool>> {
    let mut namespaces = vec!["global".to_owned()];
    namespaces.extend(projects.iter().map(|(name, _)| name.clone()));
    vec![
        Box::new(CancelJob),
        Box::new(ContinueJob),
        Box::new(Dispatch::new(projects, scratch)),
        Box::new(MemoryRead::new(Arc::clone(&archive))),
        Box::new(MemorySearch::new(Arc::clone(&archive))),
        Box::new(MemorySupersede::new(
            Arc::clone(&archive),
            namespaces.clone(),
        )),
        Box::new(MemoryWrite::new(Arc::clone(&archive), namespaces)),
        Box::new(SessionRead::new(Arc::clone(&archive))),
        Box::new(SessionsSearch::new(archive)),
        Box::new(WebFetch),
        Box::new(WebSearch),
    ]
}

#[cfg(test)]
mod tests {
    use crate::testkit::archive_at;
    use crate::tool::ToolSource;
    use tempfile::TempDir;

    #[test]
    fn the_builtin_source_contains_memory_archive_and_web_tools() {
        let dir = TempDir::new().expect("temp dir");
        let tools = super::tools(
            archive_at(&dir),
            vec![("arc".to_owned(), String::new())],
            None,
        );

        let names: Vec<String> = tools.iter().map(|tool| tool.definition().name).collect();
        assert_eq!(
            names,
            [
                "cancel_job",
                "continue_job",
                "dispatch",
                "memory_read",
                "memory_search",
                "memory_supersede",
                "memory_write",
                "session_read",
                "sessions_search",
                "web_fetch",
                "web_search",
            ]
        );
        let sources: Vec<ToolSource> = tools.iter().map(|tool| tool.source()).collect();
        assert_eq!(&sources[..3], [ToolSource::Jobs; 3]);
        assert!(
            sources[3..9]
                .iter()
                .all(|source| *source == ToolSource::Builtin)
        );
        assert_eq!(&sources[9..], [ToolSource::SharedWeb; 2]);
    }
}
