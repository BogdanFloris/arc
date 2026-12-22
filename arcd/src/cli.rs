use std::ffi::OsString;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    Run,
    Rebuild,
    Login,
    Models,
    Help,
}

pub const USAGE: &str = "\
usage: arcd [run]        start the daemon
       arcd models       check Codex model discovery
       arcd rebuild      compare the index with a fresh replay (read-only)
       arcd login codex  sign in with a device code, then restart arcd";

pub fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Command, String> {
    let mut args = args.into_iter();
    let Some(arg) = args.next() else {
        return Ok(Command::Run);
    };
    let command = match arg.to_str() {
        Some("-h" | "--help") => return Ok(Command::Help),
        Some("run") => Command::Run,
        Some("models") => Command::Models,
        Some("rebuild") => Command::Rebuild,
        Some("login") => {
            if args.next().as_deref() != Some(std::ffi::OsStr::new("codex")) {
                return Err("expected: arcd login codex".to_owned());
            }
            Command::Login
        }
        _ => {
            return Err(format!(
                "unknown command or option: {}",
                arg.to_string_lossy()
            ));
        }
    };
    match args.next() {
        None => Ok(command),
        Some(arg) if arg == "--help" || arg == "-h" => Ok(Command::Help),
        Some(arg) => Err(format!("unexpected argument: {}", arg.to_string_lossy())),
    }
}
