use std::path::Path;

use tracing::warn;

pub(super) fn directory_context(root: &Path, system: Option<&str>) -> String {
    let mut parts = Vec::new();
    if let Some(prompt) = system {
        parts.push(prompt.trim_end().to_owned());
    }
    parts.push(format!("Working directory: {}", root.display()));
    match std::fs::read_to_string(root.join("AGENTS.md")) {
        Ok(agents) if !agents.trim().is_empty() => parts.push(agents),
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => warn!(root = %root.display(), %error, "could not read AGENTS.md"),
    }
    parts.join("\n\n")
}

#[cfg(test)]
mod tests {
    use super::directory_context;

    #[test]
    fn the_directory_and_agents_file_add_context_without_a_project_preamble() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("AGENTS.md"), "Use jj.\n").unwrap();
        let prompt = directory_context(dir.path(), Some("You are ARC."));
        assert!(prompt.starts_with("You are ARC.\n\nWorking directory: "));
        assert!(prompt.trim_end().ends_with("\n\nUse jj."));
        assert!(!prompt.contains("Project:"));
    }
}
