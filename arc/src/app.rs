mod words;

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::time::Instant;

use arc_core::client::TurnEvent;
use arc_proto::v1::{
    HistoryEntry, HistoryMessage, ImageAttachment, ModelChoice, Role, SessionInfo, SessionRole,
    Source, ToolOutcome, history_entry,
};
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use crate::activity::Live;

pub const PAGE: usize = 10;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Rewind {
        session_id: String,
        message_seq: u64,
    },
    List,
    History {
        session_id: String,
    },
    Send {
        session_id: Option<String>,
        content: String,
        attachments: Vec<ImageAttachment>,
    },
    SendLive {
        session_id: String,
        content: String,
        attachments: Vec<ImageAttachment>,
    },
    ListModels(Option<String>),
    CancelTurn {
        session_id: String,
    },
    SetModel {
        session_id: String,
        choice: String,
        thinking: String,
    },
    CreateSession {
        role: SessionRole,
        choice: String,
        working_directory: String,
        thinking: String,
    },
    CompactSession {
        session_id: String,
        instructions: String,
    },
    Yank(String),
}

#[derive(Debug, Clone, PartialEq)]
pub enum NetEvent {
    Rewound(arc_proto::v1::SessionRewound),
    Turn {
        session_id: Option<String>,
        acknowledged: bool,
        event: TurnEvent,
    },
    SessionStatus(arc_proto::v1::SessionStatus),
    ModelSet(arc_proto::v1::SessionStatus),
    StatusUnavailable(String),
    Sessions(Vec<SessionInfo>),
    History {
        session_id: String,
        entries: Vec<HistoryEntry>,
    },
    Accepted {
        session_id: String,
    },
    AttachmentsAccepted(Vec<ImageAttachment>),
    Delta(String),
    Reasoning(String),
    ToolStarted {
        call_id: String,
        name: String,
        arguments_json: String,
    },
    ToolEnded {
        call_id: String,
        outcome: i32,
        content: String,
    },
    End {
        partial: bool,
        input_tokens: u32,
        output_tokens: u32,
        step_capped: bool,
        grounding_json: String,
        queued: bool,
    },
    Failed {
        code: String,
        msg: String,
    },
    RequestFailed {
        code: String,
        msg: String,
    },
    Disconnected {
        reason: String,
    },
    Reconnected,
    /// A send no acknowledgement settled; its text returns.
    SendUnconfirmed {
        session_id: Option<String>,
        content: String,
        attachments: Vec<ImageAttachment>,
        code: String,
        msg: String,
    },
    ModelItems(Vec<ModelChoice>),
    SessionAppended {
        session_id: String,
    },
    SessionCreated {
        session_id: String,
    },
    Compacted {
        session_id: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Picker {
    pub selected: usize,
    pub filtering: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Models {
    pub items: Vec<ModelChoice>,
    pub selected: usize,
    pub loaded: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Search {
    pub query: String,
    pub matches: Vec<usize>,
    pub current: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Block {
    You(String),
    System(String),
    Arc {
        text: String,
        partial: bool,
    },
    Fault {
        code: String,
        msg: String,
    },
    Note(String),
    Thought {
        text: String,
        seconds: u64,
        done: bool,
        open: bool,
    },
    Tool {
        call_id: String,
        name: String,
        args: String,
        outcome: Option<&'static str>,
        content: String,
        open: bool,
    },
    StepCapped,
    Sources(Vec<(String, String)>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Idle,
    Streaming,
    Reconnecting,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Normal,
    Insert,
    Cmd,
    Visual,
    Rewind,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Overlay {
    #[default]
    None,
    Help {
        scroll: usize,
    },
    Picker(Picker),
    Models(Models),
    SessionStatus,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    pub block: Block,
    user_seq: Option<u64>,
}

impl From<Block> for Entry {
    fn from(block: Block) -> Self {
        Self {
            block,
            user_seq: None,
        }
    }
}

struct SuspendedTurn {
    activity: Option<Live>,
    transcript: Vec<Entry>,
    live_streams: u32,
    pending_sends: u32,
    thinking_since: Option<Instant>,
    turn_started: Option<Instant>,
    /// Where this turn's blocks begin; a steer adds inside it.
    turn_start: Option<usize>,
    streamed_chars: usize,
    events: Vec<NetEvent>,
}

pub enum TurnNotice {
    Done(String),
    Error(String),
}

pub struct App {
    pub turn_notice: Option<TurnNotice>,
    pub activity: Option<Live>,
    pub transcript: Vec<Entry>,
    pub show_details: bool,
    session_details: HashMap<String, bool>,
    pub input: String,
    pub cursor: usize,
    pub mode: Mode,
    pub cmd: String,
    pub pending: String,
    pub session_id: Option<String>,
    pub sessions: Vec<SessionInfo>,
    pub session_status: HashMap<String, arc_proto::v1::SessionStatus>,
    pub overlay: Overlay,
    pub viewport_anchor: Option<(usize, isize)>,
    pub restore_anchor: bool,
    pub details_held_focus: Option<usize>,
    pub visible_blocks: Vec<usize>,
    pub search: Option<Search>,
    pub searching: bool,
    pub status: Status,
    pub last_error: Option<String>,
    pub yank_note: Option<String>,
    /// Turns this client is inside; `Status::Streaming` iff above zero.
    live_streams: u32,
    suspended_turns: HashMap<String, SuspendedTurn>,
    /// A message typed while streaming but before the session id is known
    /// (the first message of a brand-new session): sent as `Send` once an
    /// `Accepted` names the session, the way `pending_first` already works.
    pending_live: Option<(String, Vec<ImageAttachment>)>,
    pending_attachments: Vec<ImageAttachment>,
    sending_attachments: VecDeque<Vec<ImageAttachment>>,
    thinking_since: Option<Instant>,
    turn_started: Option<Instant>,
    /// Transcript index of the first accepted stream of this turn.
    turn_start: Option<usize>,
    streamed_chars: usize,
    pub scroll_back: usize,
    pub quit: bool,
    refetch_in_flight: bool,
    /// A reconnect landed mid-turn; reconcile once the stream ends.
    resync_pending: bool,
    /// The stream socket dropped; the rebuild reports the cut.
    interrupted: bool,
    pending_sends: u32,
    connected: bool,
    preserve_scroll: bool,
    previous_session: Option<String>,
    picker_filter_stash: Option<String>,
    search_stash: Option<String>,
    visual_anchor: usize,
    pub visual_point: bool,
    pending_rewind: bool,
    visual_boundary: usize,
    pending_first: Option<(String, Vec<ImageAttachment>)>,
    pending_model: bool,
    launch_dir: Option<PathBuf>,
}

impl App {
    #[cfg(test)]
    pub fn block_contents(&self) -> Vec<Block> {
        self.transcript
            .iter()
            .map(|entry| entry.block.clone())
            .collect()
    }

    #[cfg(test)]
    pub fn set_blocks(&mut self, blocks: Vec<Block>) {
        self.transcript = blocks.into_iter().map(Entry::from).collect();
    }

    pub fn picker(&self) -> Option<&Picker> {
        match &self.overlay {
            Overlay::Picker(value) => Some(value),
            _ => None,
        }
    }
    pub fn picker_mut(&mut self) -> Option<&mut Picker> {
        match &mut self.overlay {
            Overlay::Picker(value) => Some(value),
            _ => None,
        }
    }
    pub fn models_mut(&mut self) -> Option<&mut Models> {
        match &mut self.overlay {
            Overlay::Models(value) => Some(value),
            _ => None,
        }
    }

    pub fn pending_attachments(&self) -> &[ImageAttachment] {
        &self.pending_attachments
    }
    pub fn new() -> Self {
        Self {
            turn_notice: None,
            activity: None,
            transcript: Vec::new(),
            show_details: false,
            session_details: HashMap::new(),
            input: String::new(),
            cursor: 0,
            mode: Mode::Insert,
            cmd: String::new(),
            pending: String::new(),
            session_id: None,
            sessions: Vec::new(),
            session_status: HashMap::new(),
            overlay: Overlay::None,
            viewport_anchor: None,
            restore_anchor: false,
            details_held_focus: None,
            visible_blocks: Vec::new(),
            search: None,
            searching: false,
            status: Status::Idle,
            last_error: None,
            yank_note: None,
            live_streams: 0,
            suspended_turns: HashMap::new(),
            pending_live: None,
            pending_attachments: Vec::new(),
            sending_attachments: VecDeque::new(),
            thinking_since: None,
            turn_started: None,
            turn_start: None,
            streamed_chars: 0,
            scroll_back: 0,
            quit: false,
            refetch_in_flight: false,
            resync_pending: false,
            interrupted: false,
            pending_sends: 0,
            connected: true,
            preserve_scroll: false,
            previous_session: None,
            picker_filter_stash: None,
            search_stash: None,
            visual_anchor: 0,
            visual_point: false,
            pending_rewind: false,
            visual_boundary: 0,
            pending_first: None,
            pending_model: false,
            launch_dir: None,
        }
    }

    pub fn set_launch_dir(&mut self, dir: Option<PathBuf>) {
        self.launch_dir = dir;
    }

    pub fn launch_folder(&self) -> Option<&str> {
        if self.session_id.is_some() {
            return None;
        }
        let dir = self.launch_dir.as_deref()?;
        if std::env::var_os("HOME").as_deref() == Some(dir.as_os_str()) {
            return Some("~");
        }
        dir.file_name().unwrap_or(dir.as_os_str()).to_str()
    }

    pub(super) fn push_block(&mut self, mut block: Block) {
        if foldable(&block) {
            let open = self
                .transcript
                .last()
                .and_then(|entry| entry.block.details());
            if open.is_none() && self.status == Status::Streaming {
                self.activity = Some(Live::new(self.transcript.len()));
            }
            set_details(&mut block, open.unwrap_or(self.show_details));
        } else {
            self.settle_activity();
        }
        self.transcript.push(block.into());
    }

    fn settle_activity(&mut self) {
        self.activity = None;
        self.finalize_thinking();
    }

    /// A fault during a streaming reply goes above it.
    fn push_fault(&mut self, fault: Block) {
        if self.status == Status::Streaming
            && let Block::Fault { code, msg } = &fault
        {
            self.turn_notice = match code.as_str() {
                "cancelled" | "canceled" => None,
                _ => Some(TurnNotice::Error(
                    msg.lines()
                        .next()
                        .unwrap_or(code)
                        .chars()
                        .take(2048)
                        .collect(),
                )),
            };
        }
        let streaming_reply = self.live_streams > 0
            && matches!(
                self.transcript.last().map(|entry| &entry.block),
                Some(Block::Arc { .. })
            );
        if streaming_reply {
            let at = self.transcript.len() - 1;
            self.transcript.insert(at, fault.into());
        } else {
            self.push_block(fault);
        }
    }

    fn pop_block(&mut self) -> Option<Block> {
        self.transcript.pop().map(|entry| entry.block)
    }

    // grounding arrives after the text; rewrite every reply block
    fn cite_last_reply(&mut self, grounding_json: &str) -> Vec<(String, String)> {
        let sources = grounding_sources(grounding_json);
        let Some(turn) = self.turn_start else {
            return sources;
        };
        let combined = self.transcript[turn..]
            .iter()
            .filter_map(|entry| match &entry.block {
                Block::Arc { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect::<String>();
        if combined.is_empty() {
            return sources;
        }
        let citations = citation_markers(&combined, grounding_json, &sources);
        let mut base = 0;
        for entry in &mut self.transcript[turn..] {
            let Block::Arc { text, .. } = &mut entry.block else {
                continue;
            };
            let rewritten = crate::markdown::cite_from(text, &citations, base);
            base += text.len();
            *text = rewritten;
        }
        sources
    }

    pub fn on_scroll(&mut self, up: bool, lines: usize) {
        let move_row = |selected: &mut usize, len: usize| {
            *selected = if up {
                selected.saturating_sub(1)
            } else {
                (*selected + 1).min(len.saturating_sub(1))
            };
        };
        match &mut self.overlay {
            Overlay::Help { scroll } => {
                *scroll = if up {
                    scroll.saturating_sub(lines)
                } else {
                    scroll.saturating_add(lines)
                };
            }
            Overlay::Models(models) => move_row(&mut models.selected, models.items.len()),
            Overlay::SessionStatus => {}
            Overlay::Picker(_) => self.move_picker_selection(up),
            Overlay::None => {
                self.details_held_focus = self.visual_boundary().or_else(|| self.search_block());
                self.scroll_back = if up {
                    self.scroll_back.saturating_add(lines)
                } else {
                    self.scroll_back.saturating_sub(lines)
                };
            }
        }
    }

    pub fn on_key(&mut self, key: KeyEvent) -> Option<Command> {
        self.turn_notice = None;
        if self.pending_rewind {
            if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
                self.quit = true;
            }
            return None;
        }
        self.details_held_focus = None;
        self.yank_note = None;
        match key.code {
            KeyCode::PageUp if self.picker().is_some() => {
                self.page_picker_selection(true);
                return None;
            }
            KeyCode::PageDown if self.picker().is_some() => {
                self.page_picker_selection(false);
                return None;
            }
            KeyCode::PageUp => {
                self.on_scroll(true, PAGE);
                return None;
            }
            KeyCode::PageDown => {
                self.on_scroll(false, PAGE);
                return None;
            }
            _ => {}
        }
        if key.modifiers.contains(KeyModifiers::CONTROL) {
            return self.on_control(key.code);
        }
        if self.overlay != Overlay::None && !self.picker().is_some_and(|picker| picker.filtering) {
            match key.code {
                KeyCode::Esc | KeyCode::Char('q') => {
                    self.overlay = Overlay::None;
                    return None;
                }
                KeyCode::Up | KeyCode::Char('k') => {
                    self.on_scroll(true, 1);
                    return None;
                }
                KeyCode::Down | KeyCode::Char('j') => {
                    self.on_scroll(false, 1);
                    return None;
                }
                _ => {}
            }
        }
        if let Overlay::Help { scroll } = &mut self.overlay {
            match key.code {
                KeyCode::Char('g') | KeyCode::Home => *scroll = 0,
                KeyCode::Char('G') | KeyCode::End => *scroll = usize::MAX,
                _ => {}
            }
            return None;
        }
        match self.overlay {
            Overlay::Models(_) => return self.on_models_key(key.code),
            Overlay::Picker(_) => return self.on_picker_key(key.code),
            Overlay::SessionStatus => return None,
            Overlay::None | Overlay::Help { .. } => {}
        }
        if self.searching {
            return self.on_search_key(key.code);
        }
        match self.mode {
            Mode::Insert => self.on_insert(key.code),
            Mode::Normal => self.on_normal(key.code),
            Mode::Cmd => self.on_cmd(key.code),
            Mode::Visual | Mode::Rewind => self.on_visual(key.code),
        }
    }

    pub fn on_paste(&mut self, text: &str) -> Option<Command> {
        self.turn_notice = None;
        self.yank_note = None;
        self.pending.clear();
        let text = text.replace("\r\n", "\n").replace('\r', "\n");
        if self.overlay != Overlay::None {
            return None;
        }
        let first_line = || text.lines().next().unwrap_or_default().to_owned();
        match self.mode {
            Mode::Cmd => self.cmd.push_str(&first_line()),
            _ if self.searching => self.insert_text(&first_line()),
            Mode::Insert | Mode::Normal => self.insert_text(&text),
            Mode::Visual | Mode::Rewind => {}
        }
        None
    }

    fn insert_text(&mut self, text: &str) {
        self.input.insert_str(self.cursor, text);
        self.cursor += text.len();
    }

    fn on_control(&mut self, code: KeyCode) -> Option<Command> {
        self.pending.clear();
        if self.overlay != Overlay::None
            && !matches!(code, KeyCode::Char('c' | 'u' | 'd'))
            && !(self.picker().is_some() && matches!(code, KeyCode::Char('n' | 'p')))
        {
            return None;
        }
        match code {
            KeyCode::Char('c') => self.quit = true,
            _ if self.mode == Mode::Rewind => return None,
            KeyCode::Char('u') if self.picker().is_some() => self.page_picker_selection(true),
            KeyCode::Char('d') if self.picker().is_some() => self.page_picker_selection(false),
            KeyCode::Char('u') => self.on_scroll(true, PAGE),
            KeyCode::Char('d') => self.on_scroll(false, PAGE),
            KeyCode::Char('o') => self.toggle_open_blocks(),
            KeyCode::Char('t') if self.status != Status::Streaming => {
                return self.back_session();
            }
            KeyCode::Char('n') if self.searching => self.search_live_step(true),
            KeyCode::Char('p') if self.searching => self.search_live_step(false),
            KeyCode::Char('n') if self.picker().is_some() => self.move_picker_selection(false),
            KeyCode::Char('p') if self.picker().is_some() => self.move_picker_selection(true),
            KeyCode::Char('p') => return self.open_picker(),
            KeyCode::Char('n') if self.status != Status::Streaming => {
                return self.start_session(None);
            }
            KeyCode::Char('j') if self.mode == Mode::Insert && self.picker().is_none() => {
                self.insert_newline();
            }
            _ => {}
        }
        None
    }

    fn insert_newline(&mut self) {
        self.input.insert(self.cursor, '\n');
        self.cursor += '\n'.len_utf8();
    }

    fn on_insert(&mut self, code: KeyCode) -> Option<Command> {
        match code {
            KeyCode::Tab => return self.open_models(),
            KeyCode::Esc => {
                self.mode = Mode::Normal;
                self.line_left();
            }
            KeyCode::Enter => return self.submit(),
            KeyCode::Up | KeyCode::Down => self.adjacent_line(code),
            _ => self.edit_input(code),
        }
        None
    }

    fn edit_input(&mut self, code: KeyCode) {
        match code {
            KeyCode::Char(c) => {
                self.input.insert(self.cursor, c);
                self.cursor += c.len_utf8();
            }
            KeyCode::Backspace => {
                if let Some((at, c)) = self.char_before_cursor() {
                    self.input.remove(at);
                    self.cursor -= c.len_utf8();
                }
            }
            KeyCode::Delete => {
                if self.cursor < self.input.len() {
                    self.input.remove(self.cursor);
                }
            }
            KeyCode::Left => self.cursor_left(),
            KeyCode::Right => self.cursor_right(self.input.len()),
            KeyCode::Home => self.cursor = self.line_start(),
            KeyCode::End => self.cursor = self.line_end(),
            _ => {}
        }
    }

    fn on_normal(&mut self, code: KeyCode) -> Option<Command> {
        self.clamp_normal();
        if !self.pending.is_empty() {
            if let KeyCode::Char(c) = code {
                self.pending.push(c);
                let change = self.pending.starts_with('c');
                match self.pending.as_str() {
                    "gg" => self.scroll_back = usize::MAX / 2,
                    "dd" => self.delete_line(),
                    "cc" => self.change_line(),
                    "di" | "ci" | "da" | "ca" => return None,
                    "d$" | "c$" => self.edit_range(self.cursor..self.line_end(), change),
                    "d0" | "c0" => self.edit_range(self.line_start()..self.cursor, change),
                    "dw" | "dW" if self.input[self.cursor..].starts_with('\n') => {
                        self.delete_line();
                    }
                    _ => {
                        if let Some(range) =
                            words::edit_range(&self.input, self.cursor, &self.pending)
                        {
                            self.edit_range(range, change);
                        }
                    }
                }
            }
            self.pending.clear();
            return None;
        }
        match code {
            KeyCode::Tab => return self.open_models(),
            KeyCode::Esc if self.status == Status::Streaming => return self.cancel_turn(),
            KeyCode::Esc if self.search.is_some() => self.search = None,
            KeyCode::Enter => return self.submit(),
            KeyCode::Char('i') => self.mode = Mode::Insert,
            KeyCode::Char('I') => {
                self.cursor = self.first_nonblank();
                self.mode = Mode::Insert;
            }
            KeyCode::Char('a') => {
                self.cursor_right(self.line_end());
                self.mode = Mode::Insert;
            }
            KeyCode::Char('A') => {
                self.cursor = self.line_end();
                self.mode = Mode::Insert;
            }
            KeyCode::Char('o') => self.open_line(false),
            KeyCode::Char('O') => self.open_line(true),
            KeyCode::Up | KeyCode::Down => self.adjacent_line(code),
            KeyCode::Char('h') | KeyCode::Left => self.line_left(),
            KeyCode::Char('l') | KeyCode::Right => {
                self.cursor_right(self.line_end());
                self.clamp_normal();
            }
            KeyCode::Char('0') | KeyCode::Home => self.cursor = self.line_start(),
            KeyCode::Char('^') => {
                self.cursor = self.first_nonblank();
                self.clamp_normal();
            }
            KeyCode::Char('$') | KeyCode::End => {
                self.cursor = self.line_end();
                self.clamp_normal();
            }
            KeyCode::Char(motion @ ('w' | 'W' | 'b' | 'B' | 'e' | 'E')) => {
                self.cursor = words::motion(&self.input, self.cursor, motion);
                self.clamp_normal();
            }
            KeyCode::Char('x') if self.cursor < self.line_end() => {
                self.input.remove(self.cursor);
                self.clamp_normal();
            }
            KeyCode::Char('X') if self.cursor > self.line_start() => {
                self.cursor_left();
                self.input.remove(self.cursor);
            }
            KeyCode::Char('D') => self.edit_range(self.cursor..self.line_end(), false),
            KeyCode::Char('C') => self.edit_range(self.cursor..self.line_end(), true),
            KeyCode::Char('S') => self.change_line(),
            KeyCode::Char(c @ ('c' | 'd' | 'g')) => self.pending.push(c),
            KeyCode::Char('j') => self.scroll_back = self.scroll_back.saturating_sub(1),
            KeyCode::Char('k') => self.scroll_back = self.scroll_back.saturating_add(1),
            KeyCode::Char('G') => self.scroll_back = 0,
            KeyCode::Char('/') => self.start_search(),
            KeyCode::Char('n') => self.search_next(true),
            KeyCode::Char('N') => self.search_next(false),
            KeyCode::Char('s') => return self.open_picker(),
            KeyCode::Char('?') => self.overlay = Overlay::Help { scroll: 0 },
            KeyCode::Char('U') => self.overlay = Overlay::SessionStatus,
            KeyCode::Char('y') if self.status != Status::Streaming => {
                return self.yank_last_reply();
            }
            KeyCode::Char('V') => self.enter_visual(false),
            KeyCode::Char('v') => self.enter_visual(true),
            KeyCode::Char('R') => return self.enter_rewind(),
            KeyCode::Char('Y') if self.status != Status::Streaming => return self.yank_all(),
            KeyCode::Char(':') => {
                self.cmd.clear();
                self.mode = Mode::Cmd;
            }
            _ => {}
        }
        None
    }

    fn yank_last_reply(&mut self) -> Option<Command> {
        let reply = self
            .transcript
            .iter()
            .rev()
            .find_map(|entry| match &entry.block {
                Block::Arc { text, .. } => Some(text.clone()),
                _ => None,
            });
        if let Some(text) = reply {
            self.yank_note = Some("yanked".to_owned());
            Some(Command::Yank(text))
        } else {
            self.yank_note = Some("nothing to yank".to_owned());
            None
        }
    }

    fn enter_rewind(&mut self) -> Option<Command> {
        if self.status != Status::Idle || self.pending_model || self.refetch_in_flight {
            self.yank_note = Some("Wait for the conversation to be idle".into());
            return None;
        }
        if !self.input.is_empty() || !self.pending_attachments.is_empty() {
            self.yank_note = Some("Clear the draft before rewinding".into());
            return None;
        }
        let Some(at) = self
            .transcript
            .iter()
            .rposition(|e| matches!(e.block, Block::You(_)))
        else {
            self.yank_note = Some("No message to rewind".into());
            return None;
        };
        let session_id = self.session_id.clone()?;
        self.search = None;
        self.mode = Mode::Rewind;
        self.visual_point = true;
        self.visual_boundary = at;
        self.follow_point();
        // Locally echoed prompts have no durable sequence until history arrives.
        if self.transcript[at].user_seq.is_none() {
            self.refetch_in_flight = true;
            return Some(Command::History { session_id });
        }
        None
    }

    fn enter_visual(&mut self, point: bool) {
        let Some(last) = self.transcript.len().checked_sub(1) else {
            return;
        };
        self.pending.clear();
        let mut visible = self
            .visible_blocks
            .iter()
            .copied()
            .filter(|&i| i <= last && self.is_visual_stop(i));
        let at = self.search_block().or_else(|| {
            if self.scroll_back > 0 {
                visible.next()
            } else {
                visible.next_back()
            }
        });
        self.search = None;
        let at = self.group_start(at.unwrap_or(last));
        self.visual_anchor = at;
        self.visual_boundary = at;
        self.details_held_focus = Some(at);
        self.visual_point = point;
        self.mode = Mode::Visual;
    }

    fn follow_point(&mut self) {
        if self.visual_point {
            self.visual_anchor = self.visual_boundary;
        }
    }

    fn group_start(&self, mut at: usize) -> usize {
        while at > 0
            && foldable(&self.transcript[at].block)
            && foldable(&self.transcript[at - 1].block)
        {
            at -= 1;
        }
        at
    }

    fn is_visual_stop(&self, i: usize) -> bool {
        let block = &self.transcript[i].block;
        if self.mode == Mode::Rewind {
            return self.transcript[i].user_seq.is_some();
        }
        matches!(block, Block::You(_) | Block::Arc { .. } | Block::System(_))
            || (foldable(block) && (i == 0 || !foldable(&self.transcript[i - 1].block)))
    }

    fn step_visual(&mut self, up: bool) {
        let found = if up {
            (0..self.visual_boundary)
                .rev()
                .find(|&i| self.is_visual_stop(i))
        } else {
            (self.visual_boundary + 1..self.transcript.len()).find(|&i| self.is_visual_stop(i))
        };
        if let Some(at) = found {
            self.visual_boundary = at;
            self.follow_point();
        }
    }

    fn jump_visual(&mut self, to_end: bool) {
        let mut stops = (0..self.transcript.len()).filter(|&i| self.is_visual_stop(i));
        if let Some(at) = if to_end {
            stops.next_back()
        } else {
            stops.next()
        } {
            self.visual_boundary = at;
            self.follow_point();
        }
    }

    pub fn toggle_group(&mut self, at: usize) {
        let Some(open) = self
            .transcript
            .get(at)
            .and_then(|entry| entry.block.details())
        else {
            return;
        };
        let first = self.group_start(at);
        for entry in self.transcript[first..]
            .iter_mut()
            .take_while(|e| foldable(&e.block))
        {
            set_details(&mut entry.block, !open);
        }
        self.restore_anchor = self.scroll_back > 0;
        if self.mode == Mode::Visual && self.visual_point {
            self.visual_boundary = first;
            self.follow_point();
        }
        self.details_held_focus = None;
    }

    fn on_visual(&mut self, code: KeyCode) -> Option<Command> {
        if self.mode == Mode::Rewind {
            match code {
                KeyCode::Esc => {
                    self.mode = Mode::Normal;
                    self.pending.clear();
                    return None;
                }
                _ if self.refetch_in_flight => return None,
                KeyCode::Enter => {
                    let session_id = self.session_id.clone()?;
                    let message_seq = self.transcript.get(self.visual_boundary)?.user_seq?;
                    self.pending_rewind = true;
                    self.pending.clear();
                    return Some(Command::Rewind {
                        session_id,
                        message_seq,
                    });
                }
                KeyCode::Char('j' | 'k' | 'g' | 'G') => {}
                _ => return None,
            }
        }
        if !self.pending.is_empty() {
            self.pending.clear();
            if code == KeyCode::Char('g') {
                self.jump_visual(false);
                return None;
            }
        }
        match code {
            KeyCode::Tab => return self.open_models(),
            KeyCode::Esc => self.mode = Mode::Normal,
            KeyCode::Char('j') | KeyCode::Down => self.step_visual(false),
            KeyCode::Char('k') | KeyCode::Up => self.step_visual(true),
            KeyCode::Char('G') => self.jump_visual(true),
            KeyCode::Char('v' | 'V') => {
                let point = code == KeyCode::Char('v');
                if self.visual_point == point {
                    self.mode = Mode::Normal;
                } else {
                    self.visual_point = point;
                    self.follow_point();
                }
            }
            KeyCode::Char('g') => self.pending.push('g'),
            KeyCode::Char('o') => {
                let mut at = self.visual_boundary()?;
                // From a reply, `vo` opens the visible steps immediately before it.
                while self.visual_point
                    && at > 0
                    && matches!(self.transcript[at].block, Block::Arc { .. })
                {
                    at -= 1;
                }
                if at == self.visual_boundary || self.visible_blocks.contains(&at) {
                    self.toggle_group(at);
                }
            }
            KeyCode::Char('y') => return self.yank_visual(),
            _ => {}
        }
        None
    }

    pub fn visual_range(&self) -> Option<(usize, usize)> {
        if !matches!(self.mode, Mode::Visual | Mode::Rewind) {
            return None;
        }
        let last = self.transcript.len().checked_sub(1)?;
        let anchor = self.visual_anchor.min(last);
        let boundary = self.visual_boundary.min(last);
        Some((anchor.min(boundary), anchor.max(boundary)))
    }

    pub fn visual_boundary(&self) -> Option<usize> {
        if !matches!(self.mode, Mode::Visual | Mode::Rewind) || self.transcript.is_empty() {
            return None;
        }
        Some(self.visual_boundary.min(self.transcript.len() - 1))
    }

    fn yank_visual(&mut self) -> Option<Command> {
        let range = self.visual_range();
        self.mode = Mode::Normal;
        let (lo, hi) = range?;
        let text = format_yank(&self.transcript[lo..=hi]);
        self.finish_yank(text)
    }

    fn yank_all(&mut self) -> Option<Command> {
        let text = format_yank(&self.transcript);
        self.finish_yank(text)
    }

    fn finish_yank(&mut self, text: Option<String>) -> Option<Command> {
        if let Some(text) = text {
            self.yank_note = Some("yanked".to_owned());
            Some(Command::Yank(text))
        } else {
            self.yank_note = Some("nothing to yank".to_owned());
            None
        }
    }

    fn start_search(&mut self) {
        self.search_stash = Some(std::mem::take(&mut self.input));
        self.cursor = 0;
        self.searching = true;
    }

    fn on_search_key(&mut self, code: KeyCode) -> Option<Command> {
        match code {
            KeyCode::Esc => self.cancel_search(),
            KeyCode::Enter => return self.confirm_search(),
            _ => self.edit_input(code),
        }
        None
    }

    fn cancel_search(&mut self) {
        self.searching = false;
        self.input = self.search_stash.take().unwrap_or_default();
        self.cursor = self.input.len();
    }

    fn confirm_search(&mut self) -> Option<Command> {
        self.searching = false;
        let query = std::mem::take(&mut self.input);
        self.input = self.search_stash.take().unwrap_or_default();
        self.cursor = self.input.len();
        if let Some(search) = &self.search {
            if search.query == query {
                self.yank_note = Some(format!(
                    "match {}/{}",
                    search.current + 1,
                    search.matches.len()
                ));
                return None;
            }
        }
        let matches = self.search_matches(&query);
        if matches.is_empty() {
            self.search = None;
            self.yank_note = Some("no match".to_owned());
            return None;
        }
        self.yank_note = Some(format!("match 1/{}", matches.len()));
        self.search = Some(Search {
            query,
            matches,
            current: 0,
        });
        None
    }

    // the yank text is the searchable surface: chrome never matches
    fn search_live_step(&mut self, older: bool) {
        let query = self.input.clone();
        if query.is_empty() {
            return;
        }
        let stale = self.search.as_ref().is_none_or(|s| s.query != query);
        if stale {
            let matches = self.search_matches(&query);
            if matches.is_empty() {
                self.search = None;
                self.yank_note = Some("no match".to_owned());
                return;
            }
            self.yank_note = Some(format!("match 1/{}", matches.len()));
            self.search = Some(Search {
                query,
                matches,
                current: 0,
            });
            return;
        }
        self.search_next(older);
    }

    fn search_matches(&self, query: &str) -> Vec<usize> {
        let needle = query.to_lowercase();
        self.transcript
            .iter()
            .map(|entry| &entry.block)
            .enumerate()
            .rev()
            .filter(|(_, block)| {
                block_yank_text(block).is_some_and(|text| text.to_lowercase().contains(&needle))
            })
            .map(|(index, _)| index)
            .collect()
    }

    fn search_next(&mut self, older: bool) {
        let Some(search) = self.search.as_mut() else {
            return;
        };
        search.current = if older {
            (search.current + 1).min(search.matches.len() - 1)
        } else {
            search.current.saturating_sub(1)
        };
        self.yank_note = Some(format!(
            "match {}/{}",
            search.current + 1,
            search.matches.len()
        ));
    }

    pub fn search_block(&self) -> Option<usize> {
        let search = self.search.as_ref()?;
        let block = *search.matches.get(search.current)?;
        (block < self.transcript.len()).then_some(block)
    }

    fn on_cmd(&mut self, code: KeyCode) -> Option<Command> {
        match code {
            KeyCode::Esc => self.mode = Mode::Normal,
            KeyCode::Char(c) => self.cmd.push(c),
            KeyCode::Backspace => {
                if self.cmd.pop().is_none() {
                    self.mode = Mode::Normal;
                }
            }
            KeyCode::Enter => {
                self.mode = Mode::Normal;
                let cmd = std::mem::take(&mut self.cmd);
                match cmd.as_str() {
                    "q" | "q!" | "qa" | "quit" => self.quit = true,
                    "model" => return self.open_models(),
                    "help" => self.overlay = Overlay::Help { scroll: 0 },
                    "status" => self.overlay = Overlay::SessionStatus,
                    "compact" => return self.compact_session(""),
                    cmd if cmd.starts_with("compact ") => {
                        return self.compact_session(cmd[8..].trim());
                    }
                    "attach clear" => self.clear_attachments(),
                    cmd => match cmd.strip_prefix("attach ") {
                        Some(path) => self.attach(path.trim()),
                        None => {
                            self.last_error = Some(format!("Unknown command :{cmd}; use :help"));
                        }
                    },
                }
            }
            _ => {}
        }
        None
    }

    fn compact_session(&mut self, instructions: &str) -> Option<Command> {
        let Some(session_id) = self.session_id.clone() else {
            self.last_error = Some("compact: no open session".to_owned());
            return None;
        };
        Some(Command::CompactSession {
            session_id,
            instructions: instructions.into(),
        })
    }

    fn attach(&mut self, path: &str) {
        if path.is_empty() {
            self.last_error = Some("attach: provide an image path".to_owned());
            return;
        }
        match arc_core::attachment::load(Path::new(path)) {
            Ok(attachment) => {
                self.pending_attachments.push(attachment);
                if let Err(error) = arc_core::attachment::validate(&mut self.pending_attachments) {
                    self.pending_attachments.pop();
                    self.last_error = Some(format!("attach: {error}"));
                    return;
                }
                self.last_error = None;
                self.yank_note = self
                    .pending_attachments
                    .last()
                    .map(|attachment| format!("attached {}", attachment.name));
            }
            Err(error) => self.last_error = Some(format!("attach: {error}")),
        }
    }

    fn clear_attachments(&mut self) {
        let count = self.pending_attachments.len();
        self.pending_attachments.clear();
        self.yank_note = Some(if count == 0 {
            "no pending images".to_owned()
        } else {
            format!("cleared {count} image attachment(s)")
        });
    }

    fn can_switch_session(&mut self) -> bool {
        if self.pending_model {
            self.last_error = Some("Wait for the model switch to finish".to_owned());
            return false;
        }
        if self.status == Status::Streaming {
            self.last_error = Some("Finish or stop the turn before switching sessions".to_owned());
            self.yank_note = self.last_error.clone();
            return false;
        }
        true
    }

    fn open_models(&mut self) -> Option<Command> {
        if !self.can_switch_session() {
            return None;
        }
        self.overlay = Overlay::Models(Models {
            items: Vec::new(),
            selected: 0,
            loaded: false,
        });
        Some(Command::ListModels(self.session_id.clone()))
    }

    fn on_models_key(&mut self, code: KeyCode) -> Option<Command> {
        let models = self.models_mut()?;
        let choice = models.items.get_mut(models.selected)?;
        match code {
            KeyCode::Left | KeyCode::Right | KeyCode::Char('h' | 'l') => {
                let levels = &choice.supported_thinking;
                if levels.is_empty() {
                    return None;
                }
                let right = matches!(code, KeyCode::Right | KeyCode::Char('l'));
                let next = match levels.iter().position(|v| v == &choice.thinking) {
                    Some(i) if right => (i + 1).min(levels.len() - 1),
                    Some(i) => i.saturating_sub(1),
                    None if right => 0,
                    None => levels.len() - 1,
                };
                choice.thinking.clone_from(&levels[next]);
                return None;
            }
            KeyCode::Enter => {}
            _ => return None,
        }
        let choice = choice.clone();
        self.overlay = Overlay::None;
        self.pending_model = true;
        Some(if let Some(session_id) = self.session_id.clone() {
            Command::SetModel {
                session_id,
                choice: choice.name,
                thinking: choice.thinking,
            }
        } else {
            Command::CreateSession {
                role: SessionRole::Chat,
                choice: choice.name,
                thinking: choice.thinking,
                working_directory: self
                    .launch_dir
                    .as_ref()
                    .map_or_else(String::new, |dir| dir.to_string_lossy().into_owned()),
            }
        })
    }

    fn on_picker_key(&mut self, code: KeyCode) -> Option<Command> {
        if self.picker().expect("picker is open").filtering {
            return self.on_picker_filter_key(code);
        }
        let selected = self.picker().expect("picker is open").selected;
        match code {
            KeyCode::Char('/') => self.start_picker_filter(),
            KeyCode::Enter => {
                let chosen = self.picker_session(selected).map(|s| s.id.clone());
                self.overlay = Overlay::None;
                return self.start_session(chosen);
            }
            _ => {}
        }
        None
    }

    fn on_picker_filter_key(&mut self, code: KeyCode) -> Option<Command> {
        match code {
            KeyCode::Esc => self.cancel_picker_filter(),
            KeyCode::Enter => return self.open_filtered_session(),
            KeyCode::Up => self.move_picker_selection(true),
            KeyCode::Down => self.move_picker_selection(false),
            _ => {
                self.edit_input(code);
                let selected =
                    usize::from(!self.input.is_empty() && !self.picker_rows().is_empty());
                self.picker_mut().expect("picker").selected = selected;
                self.clamp_picker_selection();
            }
        }
        None
    }

    fn start_picker_filter(&mut self) {
        self.picker_filter_stash = Some(std::mem::take(&mut self.input));
        self.cursor = 0;
        self.picker_mut().expect("picker is open").filtering = true;
    }

    fn cancel_picker_filter(&mut self) {
        self.picker_mut().expect("picker is open").filtering = false;
        self.input = self.picker_filter_stash.take().unwrap_or_default();
        self.cursor = self.input.len();
        self.clamp_picker_selection();
    }

    fn open_filtered_session(&mut self) -> Option<Command> {
        let selected = self.picker().expect("picker is open").selected;
        let chosen = self.picker_session(selected).map(|s| s.id.clone());
        self.overlay = Overlay::None;
        self.input = self.picker_filter_stash.take().unwrap_or_default();
        self.cursor = self.input.len();
        self.start_session(chosen)
    }

    fn move_picker_selection(&mut self, up: bool) {
        let selected = self.picker().expect("picker is open").selected;
        let last = self.picker_rows().len();
        self.picker_mut().expect("picker is open").selected = if up {
            selected.saturating_sub(1)
        } else {
            (selected + 1).min(last)
        };
    }

    fn page_picker_selection(&mut self, up: bool) {
        let selected = self.picker().expect("picker is open").selected;
        let last = self.picker_rows().len();
        let step = PAGE.min(last.max(1));
        self.picker_mut().expect("picker is open").selected = if up {
            selected.saturating_sub(step)
        } else {
            (selected + step).min(last)
        };
    }

    fn clamp_picker_selection(&mut self) {
        let last = self.picker_rows().len();
        let picker = self.picker_mut().expect("picker is open");
        picker.selected = picker.selected.min(last);
    }

    // refreshes on every open: a session created seconds ago must be listed
    fn open_picker(&mut self) -> Option<Command> {
        if self.status != Status::Streaming {
            self.overlay = Overlay::Picker(Picker {
                selected: 0,
                filtering: false,
            });
            return Some(Command::List);
        }
        None
    }

    pub fn picker_session(&self, row: usize) -> Option<&SessionInfo> {
        row.checked_sub(1)
            .and_then(|i| self.picker_rows().get(i).copied())
    }

    pub fn picker_rows(&self) -> Vec<&SessionInfo> {
        self.picker_candidates()
    }

    fn picker_candidates(&self) -> Vec<&SessionInfo> {
        let order: Vec<&SessionInfo> = self
            .by_recency()
            .into_iter()
            .filter(|session| {
                !session.title.is_empty()
                    || !session.preview.is_empty()
                    || session.last_at.is_some()
            })
            .filter(|session| !is_job_session(session))
            .collect();
        let filtering = self.picker().is_some_and(|picker| picker.filtering);
        if !filtering || self.input.is_empty() {
            return order;
        }
        let needle = self.input.to_lowercase();
        order
            .into_iter()
            .filter(|session| {
                session.title.to_lowercase().contains(&needle)
                    || session.preview.to_lowercase().contains(&needle)
            })
            .collect()
    }

    pub fn turn_elapsed_seconds(&self) -> Option<u64> {
        self.turn_started.map(|since| since.elapsed().as_secs())
    }

    pub fn streamed_tokens_estimate(&self) -> u64 {
        (self.streamed_chars / 4) as u64
    }

    pub fn by_recency(&self) -> Vec<&SessionInfo> {
        let mut order: Vec<&SessionInfo> = self.sessions.iter().collect();
        order.sort_by(|a, b| activity(b).cmp(&activity(a)).then_with(|| a.id.cmp(&b.id)));
        order
    }

    fn back_session(&mut self) -> Option<Command> {
        let previous = self.previous_session.take()?;
        self.start_session(Some(previous))
    }

    fn start_session(&mut self, session_id: Option<String>) -> Option<Command> {
        if self.pending_model {
            self.last_error = Some("Wait for the model switch to finish".to_owned());
            return None;
        }
        if session_id.as_deref().is_some_and(|id| {
            self.sessions.iter().any(|session| {
                session.id == id && session.role == arc_core::provider::LEGACY_DIRECT_ROLE
            })
        }) {
            self.start_session(None);
            self.last_error = Some("historical_session".to_owned());
            self.push_block(Block::Fault {
                code: "historical_session".to_owned(),
                msg: "This session used the retired code role. Start a new assistant session."
                    .to_owned(),
            });
            return None;
        }
        self.pending_first = None;
        self.pending_attachments.clear();
        if self.session_id != session_id {
            self.previous_session = self.session_id.clone();
        }
        if let Some(current) = &self.session_id {
            self.session_details
                .insert(current.clone(), self.show_details);
            if self.status == Status::Streaming {
                self.suspended_turns.insert(
                    current.clone(),
                    SuspendedTurn {
                        activity: self.activity.take(),
                        transcript: std::mem::take(&mut self.transcript),
                        live_streams: self.live_streams,
                        pending_sends: self.pending_sends,
                        thinking_since: self.thinking_since.take(),
                        turn_started: self.turn_started.take(),
                        turn_start: self.turn_start.take(),
                        streamed_chars: self.streamed_chars,
                        events: Vec::new(),
                    },
                );
            }
        }
        self.show_details = session_id
            .as_ref()
            .and_then(|id| self.session_details.get(id))
            .copied()
            .unwrap_or(false);
        self.session_id.clone_from(&session_id);
        self.turn_notice = None;
        self.live_streams = 0;
        self.pending_sends = 0;
        self.thinking_since = None;
        self.turn_started = None;
        self.turn_start = None;
        self.streamed_chars = 0;
        self.status = self.idle_status();
        self.transcript.clear();
        self.activity = None;
        self.viewport_anchor = None;
        self.restore_anchor = false;
        self.details_held_focus = None;
        self.visible_blocks.clear();
        self.overlay = Overlay::None;
        self.scroll_back = 0;
        self.search = None;
        self.last_error = None;
        self.refetch_in_flight = false;
        self.resync_pending = false;
        self.interrupted = false;
        self.preserve_scroll = false;
        let session_id = session_id?;
        if let Some(turn) = self.suspended_turns.remove(&session_id) {
            self.activity = turn.activity;
            self.transcript = turn.transcript;
            self.live_streams = turn.live_streams;
            self.pending_sends = turn.pending_sends;
            self.thinking_since = turn.thinking_since;
            self.turn_started = turn.turn_started;
            self.turn_start = turn.turn_start;
            self.streamed_chars = turn.streamed_chars;
            self.status = Status::Streaming;
            for event in turn.events {
                self.on_net(event);
            }
            if self.status == Status::Streaming {
                return None;
            }
        } else {
            self.push_block(Block::Note("loading".to_owned()));
        }
        self.refetch_in_flight = true;
        Some(Command::History { session_id })
    }

    fn submit(&mut self) -> Option<Command> {
        if self.refetch_in_flight {
            self.yank_note = Some("Wait for history to load".to_owned());
            return None;
        }
        if self.pending_model {
            self.last_error = Some("Wait for the model switch to finish".to_owned());
            return None;
        }
        if self.session_id.is_none() && self.pending_live.is_some() {
            self.yank_note = Some("Wait for the session to open".to_owned());
            return None;
        }
        let content = self.input.trim().to_owned();
        if content.is_empty() && self.pending_attachments.is_empty() {
            return None;
        }
        let attachments = std::mem::take(&mut self.pending_attachments);
        let shown = arc_core::attachment::display_text(&content, &attachments);
        self.input.clear();
        self.cursor = 0;
        self.scroll_back = 0;
        self.push_block(Block::You(shown));
        if self.status == Status::Streaming {
            if let Some(session_id) = self.session_id.clone() {
                if !attachments.is_empty() {
                    self.sending_attachments.push_back(attachments.clone());
                }
                self.pending_sends += 1;
                return Some(Command::SendLive {
                    session_id,
                    content,
                    attachments,
                });
            }
            // the first message of a brand-new session: no session id to
            // steer into yet, so hold it for the accept that names one
            self.pending_live = Some((content, attachments));
            return None;
        }
        if self.session_id.is_none() && self.launch_dir.is_some() {
            self.status = Status::Streaming;
            self.pending_first = Some((content, attachments));
            return Some(Command::CreateSession {
                role: SessionRole::Chat,
                choice: String::new(),
                thinking: String::new(),
                working_directory: self
                    .launch_dir
                    .as_ref()
                    .map_or_else(String::new, |dir| dir.to_string_lossy().into_owned()),
            });
        }
        Some(self.send_with_attachments(content, attachments))
    }

    pub fn stop_escape_count(&self) -> Option<u8> {
        if self.status != Status::Streaming
            || self.session_id.is_none()
            || self.overlay != Overlay::None
            || self.searching
        {
            return None;
        }
        let count = match self.mode {
            Mode::Insert => 2,
            Mode::Normal => 1,
            Mode::Cmd | Mode::Visual | Mode::Rewind => return None,
        };
        Some(count + u8::from(!self.pending.is_empty()))
    }

    fn cancel_turn(&mut self) -> Option<Command> {
        let session_id = self.session_id.clone()?;
        Some(Command::CancelTurn { session_id })
    }

    fn send_with_attachments(
        &mut self,
        content: String,
        attachments: Vec<ImageAttachment>,
    ) -> Command {
        self.status = Status::Streaming;
        self.turn_notice = None;
        self.last_error = None;
        self.interrupted = false;
        self.pending_sends += 1;
        self.turn_started = Some(Instant::now());
        self.streamed_chars = 0;
        if !attachments.is_empty() {
            self.sending_attachments.push_back(attachments.clone());
        }
        Command::Send {
            session_id: self.session_id.clone(),
            content,
            attachments,
        }
    }

    pub fn on_net(&mut self, event: NetEvent) -> Option<Command> {
        let event = if let NetEvent::Turn {
            session_id,
            acknowledged,
            event,
        } = event
        {
            let event = match event {
                TurnEvent::Failed { code, msg } if !acknowledged => {
                    NetEvent::RequestFailed { code, msg }
                }
                event => crate::net::map_turn_event(event),
            };
            if let Some(turn) = session_id
                .as_ref()
                .and_then(|id| self.suspended_turns.get_mut(id))
            {
                turn.events.push(event);
                return None;
            }
            if session_id != self.session_id && self.session_id.is_some() {
                return None;
            }
            event
        } else {
            event
        };
        let suspended_report = match &event {
            NetEvent::SendUnconfirmed {
                session_id: Some(id),
                ..
            } if self.session_id.as_deref() != Some(id.as_str()) => Some(id.clone()),
            _ => None,
        };
        if let Some(id) = suspended_report {
            if let Some(turn) = self.suspended_turns.get_mut(&id) {
                turn.events.push(event);
                return None;
            }
        }
        match event {
            NetEvent::Turn { .. } => unreachable!(),
            NetEvent::ModelSet(status) => {
                self.pending_model = false;
                self.yank_note = Some(format!("{} · {}", status.model, status.effective_thinking));
                if let Some(info) = self
                    .sessions
                    .iter_mut()
                    .find(|info| info.id == status.session_id)
                {
                    info.model.clone_from(&status.model);
                }
                self.session_status
                    .insert(status.session_id.clone(), status);
                None
            }
            NetEvent::SessionStatus(status) => {
                self.session_status
                    .insert(status.session_id.clone(), status);
                None
            }
            NetEvent::StatusUnavailable(id) => {
                if let Some(status) = self.session_status.get_mut(&id) {
                    status.allowance_stale = true;
                }
                None
            }
            NetEvent::Sessions(sessions) => {
                self.sessions = sessions;
                if self.picker().is_some() {
                    self.clamp_picker_selection();
                }
                None
            }
            NetEvent::History {
                session_id,
                entries,
            } => {
                if self.session_id.as_deref() != Some(session_id.as_str()) {
                    return None;
                }
                // an unapplied reply must not leave the composer waiting
                self.refetch_in_flight = false;
                if self.status == Status::Streaming {
                    // the live stream owns the transcript; reconcile at its end
                    self.resync_pending = true;
                    return None;
                }
                let mut rebuilt = history_blocks(entries);
                let overrides: HashMap<_, _> = self
                    .transcript
                    .iter()
                    .filter_map(|e| match &e.block {
                        Block::Tool { call_id, open, .. }
                            if !call_id.is_empty() && *open != self.show_details =>
                        {
                            Some((call_id, *open))
                        }
                        _ => None,
                    })
                    .collect();
                for group in rebuilt.chunk_by_mut(same_group) {
                    let show = group
                        .iter()
                        .find_map(|e| match &e.block {
                            Block::Tool { call_id, .. } => overrides.get(call_id).copied(),
                            _ => None,
                        })
                        .unwrap_or(self.show_details);
                    for entry in group {
                        set_details(&mut entry.block, show);
                    }
                }
                self.activity = None;
                // append-only rebuilds keep the selection valid
                let appended_only = rebuilt.len() >= self.transcript.len()
                    && rebuilt
                        .iter()
                        .zip(&self.transcript)
                        .all(|(a, b)| a.block == b.block);
                let kept_search =
                    appended_only
                        .then_some(self.search.as_ref())
                        .flatten()
                        .map(|search| {
                            (
                                search.query.clone(),
                                search.matches.get(search.current).copied(),
                            )
                        });
                self.transcript = rebuilt;
                if std::mem::take(&mut self.preserve_scroll) {
                    self.restore_anchor = self.scroll_back > 0;
                }
                self.scroll_back = 0;
                self.search = kept_search.and_then(|(query, selected_block)| {
                    let matches = self.search_matches(&query);
                    if matches.is_empty() {
                        return None;
                    }
                    let current = selected_block
                        .and_then(|block| matches.iter().position(|&m| m == block))
                        .unwrap_or(0);
                    Some(Search {
                        query,
                        matches,
                        current,
                    })
                });
                if self.mode == Mode::Rewind && !self.pending_rewind && !appended_only {
                    if self.transcript.iter().any(|e| e.user_seq.is_some()) {
                        self.jump_visual(true);
                    } else {
                        self.mode = Mode::Normal;
                        self.yank_note = Some("No saved message to rewind".into());
                    }
                }
                if self.mode == Mode::Visual && !appended_only {
                    self.mode = Mode::Normal;
                }
                if std::mem::take(&mut self.interrupted) {
                    self.push_block(Block::Fault {
                        code: "interrupted".to_owned(),
                        msg: "the connection dropped mid-turn; this is what the daemon recorded"
                            .to_owned(),
                    });
                }
                None
            }
            NetEvent::Accepted { session_id } => {
                // the first live stream gets a fresh reply block; a second
                // one accepted into an already-streaming session is just a
                // queuing handshake, its answer is the first stream's
                let first_stream = self.live_streams == 0;
                self.live_streams += 1;
                self.pending_sends = self.pending_sends.saturating_sub(1);
                self.status = Status::Streaming;
                self.session_id = Some(session_id);
                if first_stream {
                    self.turn_start = Some(self.transcript.len());
                    self.push_block(Block::Arc {
                        text: String::new(),
                        partial: false,
                    });
                }
                if let Some((content, attachments)) = self.pending_live.take() {
                    return Some(self.send_with_attachments(content, attachments));
                }
                None
            }
            NetEvent::AttachmentsAccepted(attachments) => {
                self.remove_sending_attachments(&attachments);
                None
            }
            NetEvent::Delta(text) => {
                self.finalize_thinking();
                self.streamed_chars += text.chars().count();
                if let Some(Block::Arc { text: reply, .. }) =
                    self.transcript.last_mut().map(|entry| &mut entry.block)
                {
                    reply.push_str(&text);
                } else {
                    self.push_block(Block::Arc {
                        text,
                        partial: false,
                    });
                }
                None
            }
            NetEvent::Reasoning(text) => {
                self.streamed_chars += text.chars().count();
                self.stream_thought(text);
                None
            }
            NetEvent::ToolStarted {
                call_id,
                name,
                arguments_json,
            } => {
                self.finalize_thinking();
                self.pop_empty_reply();
                self.push_block(Block::Tool {
                    call_id,
                    name,
                    args: arguments_json,
                    outcome: None,
                    content: String::new(),
                    open: false,
                });
                None
            }
            NetEvent::ToolEnded {
                call_id,
                outcome,
                content,
            } => {
                complete_tool(&mut self.transcript, &call_id, outcome, content);
                None
            }
            NetEvent::End {
                partial,
                step_capped,
                grounding_json,
                queued,
                ..
            } => {
                self.live_streams = self.live_streams.saturating_sub(1);
                if queued {
                    // a queuing handshake, not a finished turn: the real
                    // reply is still streaming on whichever request holds it
                    self.turn_over();
                    return None;
                }
                self.settle_activity();
                if let Some(Block::Arc { partial: p, .. }) =
                    self.transcript.last_mut().map(|entry| &mut entry.block)
                {
                    *p = partial;
                }
                let sources = self.cite_last_reply(&grounding_json);
                self.turn_notice = if partial {
                    None
                } else if step_capped {
                    Some(TurnNotice::Error("Turn stopped at the step limit".into()))
                } else {
                    Some(TurnNotice::Done(self.reply_preview()))
                };
                self.turn_started = None;
                if step_capped {
                    self.push_block(Block::StepCapped);
                }
                if !sources.is_empty() {
                    self.push_block(Block::Sources(sources));
                }
                self.turn_over();
                if self.resync_pending {
                    return self.resync();
                }
                None
            }
            NetEvent::Failed { code, msg } => {
                self.pending_model = false;
                self.live_streams = self.live_streams.saturating_sub(1);
                self.restore_unsent_create();
                self.finalize_thinking();
                self.pop_empty_reply();
                self.turn_started = None;
                self.last_error = Some(code.clone());
                if code == "disconnected" {
                    self.interrupted = true;
                }
                self.push_fault(Block::Fault { code, msg });
                self.turn_over();
                if self.resync_pending {
                    return self.resync();
                }
                None
            }
            NetEvent::RequestFailed { code, msg } => {
                self.pending_model = false;
                self.pending_rewind = false;
                if self.mode == Mode::Rewind {
                    self.mode = Mode::Normal;
                }
                self.refetch_in_flight = false;
                let unsent = self.restore_unsent_create();
                self.last_error = Some(code.clone());
                if unsent {
                    self.push_fault(Block::Fault {
                        code,
                        msg: format!(
                            "{msg}. This message was never sent; it is back in the composer."
                        ),
                    });
                } else {
                    self.push_fault(Block::Fault { code, msg });
                }
                self.turn_over();
                if self.resync_pending {
                    return self.resync();
                }
                None
            }
            NetEvent::ModelItems(items) => {
                if let Some(models) = self.models_mut() {
                    models.items = items
                        .into_iter()
                        .filter(|item| item.role == SessionRole::Chat as i32)
                        .collect();
                    models.selected = models
                        .items
                        .iter()
                        .position(|item| item.selected)
                        .unwrap_or(0);
                    models.loaded = true;
                }
                None
            }
            NetEvent::SessionAppended { session_id } => {
                let open = self.session_id.as_deref() == Some(session_id.as_str());
                if open && self.status != Status::Streaming && !self.refetch_in_flight {
                    self.refetch_in_flight = true;
                    return Some(Command::History { session_id });
                }
                None
            }
            NetEvent::Rewound(reply) => {
                if !std::mem::take(&mut self.pending_rewind) {
                    return None;
                }
                let command = self.start_session(Some(reply.session_id));
                self.input = reply.content;
                self.cursor = self.input.len();
                self.pending_attachments = reply.attachments;
                self.mode = Mode::Insert;
                command
            }
            NetEvent::SessionCreated { session_id } => {
                if std::mem::take(&mut self.pending_model) {
                    self.session_id = Some(session_id);
                    return None;
                }
                self.session_id = Some(session_id);
                let Some((content, attachments)) = self.pending_first.take() else {
                    // the text already came back to the composer
                    self.turn_over();
                    self.yank_note = Some("session created; message not sent".to_owned());
                    return None;
                };
                Some(self.send_with_attachments(content, attachments))
            }
            NetEvent::Compacted { session_id } => {
                self.yank_note = Some("compacted".to_owned());
                Some(Command::History { session_id })
            }
            NetEvent::Disconnected { .. } => {
                self.pending_model = false;
                self.pending_rewind = false;
                if self.mode == Mode::Rewind {
                    self.mode = Mode::Normal;
                }
                self.refetch_in_flight = false;
                // the create's reply never arrived, and its text was never sent
                if self.restore_unsent_create() {
                    self.last_error = Some("new session unconfirmed".to_owned());
                    self.push_block(Block::Fault {
                        code: "unconfirmed".to_owned(),
                        msg: "The new session may or may not exist, and this message was never \
                              sent. It is back in the composer; nothing was resent."
                            .to_owned(),
                    });
                }
                self.connected = false;
                // a live stream or an unacknowledged send keeps its own state
                if self.live_streams == 0 && self.pending_sends == 0 {
                    self.status = Status::Reconnecting;
                }
                None
            }
            NetEvent::Reconnected => {
                self.connected = true;
                if self.status == Status::Reconnecting {
                    self.status = Status::Idle;
                }
                self.resync()
            }
            NetEvent::SendUnconfirmed {
                session_id,
                content,
                attachments,
                code,
                msg,
            } => {
                if session_id.is_some() && session_id != self.session_id {
                    return None;
                }
                self.pending_sends = self.pending_sends.saturating_sub(1);
                self.remove_sending_attachments(&attachments);
                // a session that never opened still owes its held second message
                if session_id.is_none() {
                    if let Some((held, held_attachments)) = self.pending_live.take() {
                        self.restore_unsent(&held, held_attachments);
                    }
                }
                self.restore_unsent(&content, attachments);
                let lost = code == "disconnected";
                let notice = if lost {
                    format!(
                        "{msg}. The daemon may have recorded it; check history before sending \
                         again. Nothing was resent."
                    )
                } else {
                    format!("{msg}. It was not sent, and it is back in the composer.")
                };
                let fault = if lost {
                    "not confirmed".to_owned()
                } else {
                    code
                };
                self.last_error = Some(fault.clone());
                self.push_fault(Block::Fault {
                    code: fault,
                    msg: notice,
                });
                self.turn_over();
                if self.resync_pending {
                    return self.resync();
                }
                None
            }
        }
    }

    /// Unsent text goes above a newer draft; neither is lost.
    fn restore_unsent(&mut self, content: &str, attachments: Vec<ImageAttachment>) {
        if !content.is_empty() {
            if self.input.is_empty() {
                content.clone_into(&mut self.input);
            } else {
                self.input = format!("{content}\n\n{}", self.input);
            }
            self.cursor = self.input.len();
        }
        for attachment in attachments {
            if !self.pending_attachments.contains(&attachment) {
                self.pending_attachments.push(attachment);
            }
        }
    }

    fn restore_unsent_create(&mut self) -> bool {
        if let Some((held, held_attachments)) = self.pending_live.take() {
            self.restore_unsent(&held, held_attachments);
        }
        let Some((content, attachments)) = self.pending_first.take() else {
            return false;
        };
        self.restore_unsent(&content, attachments);
        true
    }

    fn remove_sending_attachments(
        &mut self,
        attachments: &[ImageAttachment],
    ) -> Option<Vec<ImageAttachment>> {
        let position = self
            .sending_attachments
            .iter()
            .position(|sending| sending == attachments)?;
        self.sending_attachments.remove(position)
    }

    fn idle_status(&self) -> Status {
        if self.connected {
            Status::Idle
        } else {
            Status::Reconnecting
        }
    }

    fn reply_preview(&self) -> String {
        self.turn_start
            .and_then(|i| self.transcript.get(i..))
            .and_then(|turn| {
                turn.iter().rev().find_map(|entry| match &entry.block {
                    Block::Arc { text, .. } => text.lines().find(|line| !line.trim().is_empty()),
                    _ => None,
                })
            })
            .unwrap_or_default()
            .chars()
            .take(2048)
            .collect()
    }

    fn turn_over(&mut self) {
        if self.live_streams > 0 || self.pending_sends > 0 {
            self.status = Status::Streaming;
            return;
        }
        // The last status sample can predate the end of this turn.
        if self.status == Status::Streaming
            && let Some(status) = self
                .session_id
                .as_ref()
                .and_then(|id| self.session_status.get_mut(id))
        {
            status.turn_running = None;
        }
        self.status = self.idle_status();
    }

    // a live stream keeps its transcript until it ends
    fn resync(&mut self) -> Option<Command> {
        if self.live_streams > 0 || self.pending_sends > 0 || self.status == Status::Streaming {
            self.resync_pending = true;
            return None;
        }
        self.resync_pending = false;
        let session_id = self.session_id.clone()?;
        self.preserve_scroll = true;
        self.refetch_in_flight = true;
        Some(Command::History { session_id })
    }

    fn stream_thought(&mut self, text: String) {
        if let Some(Block::Thought {
            text: thinking,
            seconds,
            done: false,
            ..
        }) = self.transcript.last_mut().map(|entry| &mut entry.block)
        {
            thinking.push_str(&text);
            *seconds = Self::thought_seconds(self.thinking_since);
        } else {
            self.pop_empty_reply();
            self.thinking_since = Some(Instant::now());
            self.push_block(Block::Thought {
                text,
                seconds: 1,
                done: false,
                open: false,
            });
        }
    }

    fn finalize_thinking(&mut self) {
        let since = self.thinking_since.take();
        if let Some(Block::Thought { seconds, done, .. }) =
            self.transcript.last_mut().map(|entry| &mut entry.block)
        {
            if !*done {
                *done = true;
                *seconds = Self::thought_seconds(since);
            }
        }
    }

    fn thought_seconds(since: Option<Instant>) -> u64 {
        since.map_or(0, |since| since.elapsed().as_secs()).max(1)
    }

    fn toggle_open_blocks(&mut self) {
        self.restore_anchor = self.scroll_back > 0;
        if self.show_details {
            if let Some((block, offset)) = &mut self.viewport_anchor {
                if self.transcript.get(*block).is_some_and(|entry| {
                    matches!(entry.block, Block::Tool { .. } | Block::Thought { .. })
                }) {
                    *offset = 0;
                }
            }
        }
        self.details_held_focus = self.visual_boundary().or_else(|| self.search_block());
        self.show_details = !self.show_details;
        for entry in &mut self.transcript {
            set_details(&mut entry.block, self.show_details);
        }
    }

    fn pop_empty_reply(&mut self) {
        if matches!(self.transcript.last().map(|entry| &entry.block), Some(Block::Arc { text, .. }) if text.is_empty())
        {
            self.pop_block();
            // a shrunk transcript can dangle a selection
            if self.mode == Mode::Visual {
                self.mode = Mode::Normal;
            }
        }
    }

    fn cursor_left(&mut self) {
        if let Some((at, _)) = self.char_before_cursor() {
            self.cursor = at;
        }
    }

    fn cursor_right(&mut self, limit: usize) {
        if let Some(c) = self.input[self.cursor..].chars().next() {
            self.cursor = (self.cursor + c.len_utf8()).min(limit);
        }
    }

    fn line_start(&self) -> usize {
        self.input[..self.cursor].rfind('\n').map_or(0, |i| i + 1)
    }

    fn line_end(&self) -> usize {
        self.input[self.cursor..]
            .find('\n')
            .map_or(self.input.len(), |i| self.cursor + i)
    }

    fn adjacent_line(&mut self, key: KeyCode) {
        let start = self.line_start();
        let column = self.input[start..self.cursor].chars().count();
        let target = match key {
            KeyCode::Up if start > 0 => self.input[..start - 1].rfind('\n').map_or(0, |i| i + 1),
            KeyCode::Down if self.line_end() < self.input.len() => self.line_end() + 1,
            _ => return,
        };
        self.cursor = target;
        let end = self.line_end();
        self.cursor = self.input[target..end]
            .char_indices()
            .nth(column)
            .map_or(end, |(i, _)| target + i);
        if self.mode == Mode::Normal {
            self.clamp_normal();
        }
    }

    fn first_nonblank(&self) -> usize {
        let start = self.line_start();
        let end = self.line_end();
        end - self.input[start..end].trim_start().len()
    }

    fn line_left(&mut self) {
        if !self.input[..self.cursor].ends_with('\n') {
            self.cursor_left();
        }
    }

    fn clamp_normal(&mut self) {
        if self.cursor == self.input.len() || self.input[self.cursor..].starts_with('\n') {
            self.line_left();
        }
    }

    fn edit_range(&mut self, range: std::ops::Range<usize>, change: bool) {
        self.cursor = range.start;
        self.input.replace_range(range, "");
        if change {
            self.mode = Mode::Insert;
        } else {
            self.clamp_normal();
        }
    }

    fn delete_line(&mut self) {
        let start = self.line_start();
        let end = self.line_end();
        if end < self.input.len() {
            self.input.replace_range(start..=end, "");
            self.cursor = start;
        } else {
            self.input.truncate(start.saturating_sub(1));
            self.cursor = self.input.len();
        }
        self.cursor = self.first_nonblank();
        self.clamp_normal();
    }

    fn change_line(&mut self) {
        self.edit_range(self.first_nonblank()..self.line_end(), true);
    }

    fn open_line(&mut self, above: bool) {
        let start = self.line_start();
        let indent = self.input[start..self.first_nonblank()].to_owned();
        self.cursor = if above { start } else { self.line_end() };
        self.input.insert(self.cursor, '\n');
        self.cursor += usize::from(!above);
        self.insert_text(&indent);
        self.mode = Mode::Insert;
    }

    fn char_before_cursor(&self) -> Option<(usize, char)> {
        self.input[..self.cursor].char_indices().next_back()
    }
}

pub fn is_job_session(session: &SessionInfo) -> bool {
    session.source != Source::User as i32
}

fn format_yank(blocks: &[Entry]) -> Option<String> {
    let parts: Vec<String> = blocks
        .iter()
        .filter_map(|entry| block_yank_text(&entry.block))
        .collect();
    (!parts.is_empty()).then(|| parts.join("\n\n"))
}

fn block_yank_text(block: &Block) -> Option<String> {
    match block {
        Block::You(text) => Some(format!("you: {text}")),
        Block::Arc { text, .. } => Some(format!("arc: {text}")),
        Block::System(text) => Some(format!("system: {text}")),
        Block::Thought { .. }
        | Block::Tool { .. }
        | Block::Note(_)
        | Block::StepCapped
        | Block::Sources(_)
        | Block::Fault { .. } => None,
    }
}

const SUMMARY_KEYS: &[&str] = &["command", "query", "url", "brief", "path", "id"];

// two provider shapes, verbatim: Gemini's groundingChunks[].web and the
// Responses API's url_citation annotations
fn grounding_sources(grounding_json: &str) -> Vec<(String, String)> {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(grounding_json) else {
        return Vec::new();
    };
    let titled = |source: &serde_json::Value, uri_key: &str| {
        let uri = source.get(uri_key)?.as_str()?.to_owned();
        if !is_web_url(&uri) {
            return None;
        }
        let title = source
            .get("title")
            .and_then(|t| t.as_str())
            .filter(|t| !t.trim().is_empty())
            .unwrap_or(&uri)
            .to_owned();
        Some((title, uri))
    };
    let mut found: Vec<(String, String)> = Vec::new();
    if let Some(chunks) = value.get("groundingChunks").and_then(|c| c.as_array()) {
        found.extend(
            chunks
                .iter()
                .filter_map(|chunk| titled(chunk.get("web")?, "uri")),
        );
    }
    if let Some(annotations) = value.get("annotations").and_then(|a| a.as_array()) {
        found.extend(
            annotations
                .iter()
                .filter(|a| a.get("type").and_then(|t| t.as_str()) == Some("url_citation"))
                .filter_map(|a| titled(a, "url")),
        );
    }
    dedupe_sources(found)
}

// only the schemes the web view allows
fn is_web_url(uri: &str) -> bool {
    uri.starts_with("http://") || uri.starts_with("https://")
}

// one number per url; repeated citations share it
fn dedupe_sources(sources: Vec<(String, String)>) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for (title, uri) in sources {
        if !out.iter().any(|(_, seen)| *seen == uri) {
            out.push((title, uri));
        }
    }
    out
}

fn set_details(block: &mut Block, details: bool) {
    match block {
        Block::Thought { open, .. } | Block::Tool { open, .. } => {
            *open = details;
        }
        _ => {}
    }
}

impl Block {
    pub fn details(&self) -> Option<bool> {
        match self {
            Self::Thought { open, .. } | Self::Tool { open, .. } => Some(*open),
            _ => None,
        }
    }
}

pub fn same_group(a: &Entry, b: &Entry) -> bool {
    foldable(&a.block) && foldable(&b.block)
}

pub fn foldable(block: &Block) -> bool {
    block.details().is_some()
}

pub fn tool_summary(arguments_json: &str) -> String {
    let Ok(serde_json::Value::Object(map)) = serde_json::from_str(arguments_json) else {
        return arguments_json.to_owned();
    };
    let string_of = |value: &serde_json::Value| match value {
        serde_json::Value::String(s) if !s.trim().is_empty() => Some(s.clone()),
        _ => None,
    };
    SUMMARY_KEYS
        .iter()
        .find_map(|key| map.get(*key).and_then(string_of))
        .or_else(|| map.values().find_map(string_of))
        .unwrap_or_default()
}

// a hosted search reports its work in `action`, late
pub fn tool_activity(arguments_json: &str, content: &str) -> String {
    if let Some(detail) = web_activity(arguments_json).or_else(|| web_action(content)) {
        return detail;
    }
    if pending_call(arguments_json) {
        return String::new();
    }
    tool_summary(arguments_json)
}

fn web_activity(json: &str) -> Option<String> {
    let value = serde_json::from_str::<serde_json::Value>(json).ok()?;
    web_action_of(&value).or_else(|| {
        let field = |key: &str| {
            value
                .get(key)
                .and_then(|v| v.as_str())
                .filter(|v| !v.trim().is_empty())
                .map(str::to_owned)
        };
        field("query").or_else(|| field("url")).or_else(|| {
            let queries = value.get("queries")?.as_array()?;
            let first = queries.first()?.as_str()?.to_owned();
            Some(if queries.len() > 1 {
                format!("{first} …")
            } else {
                first
            })
        })
    })
}

fn web_action(json: &str) -> Option<String> {
    let value = serde_json::from_str::<serde_json::Value>(json).ok()?;
    web_action_of(&value)
}

fn web_action_of(value: &serde_json::Value) -> Option<String> {
    let action = value.get("action")?;
    let text = |key: &str| {
        action
            .get(key)
            .and_then(|v| v.as_str())
            .filter(|v| !v.trim().is_empty())
            .map(str::to_owned)
    };
    let detail = match action.get("type").and_then(|t| t.as_str()) {
        Some("search") => text("query").or_else(|| {
            let queries = action.get("queries")?.as_array()?;
            let first = queries.first()?.as_str()?.to_owned();
            Some(if queries.len() > 1 {
                format!("{first} …")
            } else {
                first
            })
        }),
        Some("open_page") => text("url"),
        Some("find_in_page") => match (text("pattern"), text("url")) {
            (Some(pattern), Some(url)) => Some(format!("'{pattern}' in {url}")),
            (Some(pattern), None) => Some(format!("'{pattern}'")),
            (None, url) => url,
        },
        _ => None,
    };
    detail.filter(|detail| !detail.trim().is_empty())
}

fn pending_call(json: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(json)
        .ok()
        .and_then(|value| {
            value
                .get("type")
                .and_then(|t| t.as_str())
                .map(|t| t.ends_with("_call"))
        })
        .unwrap_or(false)
}

// markers resolve from recorded grounding, never by guess
fn cited(text: &str, grounding_json: &str) -> (String, Vec<(String, String)>) {
    let sources = grounding_sources(grounding_json);
    let citations = citation_markers(text, grounding_json, &sources);
    (crate::markdown::cite(text, &citations), sources)
}

fn citation_markers(
    text: &str,
    grounding_json: &str,
    sources: &[(String, String)],
) -> crate::markdown::Citations {
    let mut citations = crate::markdown::Citations::default();
    let Ok(value) = serde_json::from_str::<serde_json::Value>(grounding_json) else {
        return citations;
    };
    if let Some(annotations) = value.get("annotations").and_then(|a| a.as_array()) {
        for annotation in annotations
            .iter()
            .filter(|a| a.get("type").and_then(|t| t.as_str()) == Some("url_citation"))
        {
            let Some(uri) = annotation.get("url").and_then(|u| u.as_str()) else {
                continue;
            };
            let Some(number) = source_number(sources, uri) else {
                continue;
            };
            for key in ["citation_id", "ref_id", "ref", "source_id", "marker", "id"] {
                if let Some(id) = annotation
                    .get(key)
                    .and_then(|v| v.as_str())
                    .filter(|id| !id.is_empty())
                {
                    citations.refs.push((id.to_owned(), number));
                }
            }
            let span = |key: &str| annotation.get(key).and_then(serde_json::Value::as_u64);
            if let (Some(start), Some(end)) = (span("start_index"), span("end_index")) {
                if let (Some(start), Some(end)) = (offset(text, start), offset(text, end)) {
                    citations.spans.push((start, end, number));
                }
            }
        }
        return citations;
    }
    let Some(chunks) = value.get("groundingChunks").and_then(|c| c.as_array()) else {
        return citations;
    };
    let mut numbers = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        let uri = chunk
            .get("web")
            .and_then(|web| web.get("uri"))
            .and_then(|uri| uri.as_str());
        numbers.push(uri.and_then(|uri| source_number(sources, uri)));
    }
    let Some(supports) = value.get("groundingSupports").and_then(|s| s.as_array()) else {
        return citations;
    };
    for support in supports {
        let Some(segment) = support.get("segment") else {
            continue;
        };
        if segment
            .get("partIndex")
            .and_then(serde_json::Value::as_u64)
            .is_some_and(|index| index != 0)
        {
            continue;
        }
        let field = |key: &str| segment.get(key).and_then(serde_json::Value::as_u64);
        let (Some(start), Some(end)) = (field("startIndex"), field("endIndex")) else {
            continue;
        };
        let Some(quoted) = segment.get("text").and_then(|t| t.as_str()) else {
            continue;
        };
        // the quote proves the offsets' unit
        let Some((start, end)) = offset_span(text, quoted, start, end) else {
            continue;
        };
        for number in support
            .get("groundingChunkIndices")
            .and_then(|v| v.as_array())
            .into_iter()
            .flatten()
            .filter_map(|index| {
                let index = usize::try_from(index.as_u64()?).ok()?;
                numbers.get(index).copied().flatten()
            })
        {
            citations.spans.push((start, end, number));
        }
    }
    citations
}

fn source_number(sources: &[(String, String)], uri: &str) -> Option<usize> {
    sources
        .iter()
        .position(|(_, seen)| seen == uri)
        .map(|at| at + 1)
}

fn offset(text: &str, chars: u64) -> Option<usize> {
    let chars = usize::try_from(chars).ok()?;
    if chars == 0 {
        return Some(0);
    }
    text.char_indices()
        .nth(chars)
        .map(|(at, _)| at)
        .or_else(|| (chars == text.chars().count()).then_some(text.len()))
}

// Gemini offsets count UTF-8 bytes within each part.
fn offset_span(text: &str, quoted: &str, start: u64, end: u64) -> Option<(usize, usize)> {
    let (start, end) = (usize::try_from(start).ok()?, usize::try_from(end).ok()?);
    (text.get(start..end) == Some(quoted)).then_some((start, end))
}

pub fn format_tokens(n: u64) -> String {
    if n < 1000 {
        n.to_string()
    } else {
        format!("{:.1}k", n as f64 / 1000.0)
    }
}

fn outcome_label(outcome: i32) -> &'static str {
    match ToolOutcome::try_from(outcome) {
        Ok(ToolOutcome::Ok) => "ok",
        Ok(ToolOutcome::Error) => "error",
        _ => "unknown",
    }
}

fn complete_tool(entries: &mut [Entry], call_id: &str, outcome: i32, content: String) {
    let ended = entries
        .iter_mut()
        .rev()
        .map(|entry| &mut entry.block)
        .find(|block| matches!(block, Block::Tool { call_id: id, .. } if id == call_id));
    if let Some(Block::Tool {
        outcome: current,
        content: result,
        ..
    }) = ended
    {
        *current = Some(outcome_label(outcome));
        *result = content;
    }
}

fn activity(session: &SessionInfo) -> Option<(i64, i32)> {
    session
        .last_at
        .or(session.started_at)
        .map(|ts| (ts.seconds, ts.nanos))
}

fn prose_block(message: HistoryMessage) -> Option<Block> {
    if message.source == Source::System as i32 {
        return Some(Block::System(message.content));
    }
    match Role::try_from(message.role) {
        Ok(Role::User) => Some(Block::You(message.content)),
        Ok(Role::Assistant) if !message.content.is_empty() => Some(Block::Arc {
            text: message.content,
            partial: message.partial,
        }),
        _ => None,
    }
}

fn history_blocks(entries: Vec<HistoryEntry>) -> Vec<Entry> {
    let mut blocks = Vec::new();
    for entry in entries {
        match entry.entry {
            Some(history_entry::Entry::Message(message)) => {
                let (text, sources) = match Role::try_from(message.role) {
                    Ok(Role::Assistant) if !message.content.is_empty() => {
                        cited(&message.content, &message.grounding_json)
                    }
                    _ => (message.content.clone(), Vec::new()),
                };
                if let Some(mut block) = prose_block(message) {
                    if let Block::Arc { text: reply, .. } = &mut block {
                        *reply = text;
                    }
                    let is_arc = matches!(block, Block::Arc { .. });
                    let user_seq = matches!(block, Block::You(_)).then_some(entry.seq);
                    blocks.push(Entry { block, user_seq });
                    if is_arc && !sources.is_empty() {
                        blocks.push(Entry::from(Block::Sources(sources)));
                    }
                }
            }
            Some(history_entry::Entry::ToolCall(call)) => {
                blocks.push(Entry::from(Block::Tool {
                    call_id: call.call_id,
                    name: call.name,
                    args: call.arguments_json,
                    outcome: Some("unknown"),
                    content: String::new(),
                    open: false,
                }));
            }
            Some(history_entry::Entry::ToolResult(result)) => {
                complete_tool(&mut blocks, &result.call_id, result.outcome, result.content);
            }
            // provider-side, arrives resolved; styled like a finished tool line
            Some(history_entry::Entry::ServerCall(call)) => {
                blocks.push(Entry::from(Block::Tool {
                    call_id: String::new(),
                    name: call.name,
                    args: call.arguments_json,
                    outcome: Some("ok"),
                    content: call.response_json,
                    open: false,
                }));
            }
            None => {}
        }
    }
    blocks
}

#[cfg(test)]
mod tests {
    use crate::app::Overlay;
    use arc_proto::v1::{HistoryToolCall, HistoryToolResult};

    use super::*;

    fn key(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::NONE)
    }

    fn ctrl(c: char) -> KeyEvent {
        KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL)
    }

    fn typed(app: &mut App, text: &str) {
        for c in text.chars() {
            assert_eq!(app.on_key(key(KeyCode::Char(c))), None);
        }
    }

    fn normal(app: &mut App, keys: &str) {
        app.on_key(key(KeyCode::Esc));
        for c in keys.chars() {
            app.on_key(key(KeyCode::Char(c)));
        }
    }

    fn session(id: &str) -> SessionInfo {
        SessionInfo {
            provider: String::new(),
            model: String::new(),
            id: id.to_owned(),
            title: String::new(),
            started_at: None,
            preview: "hi".to_owned(),
            last_at: None,
            role: 0,
            project: String::new(),
            folder: String::new(),
            dispatched_by: String::new(),
            source: Source::User as i32,
            parent_session: String::new(),
            disposition: 0,
        }
    }

    fn session_with(id: &str, title: &str, preview: &str) -> SessionInfo {
        SessionInfo {
            provider: String::new(),
            model: String::new(),
            id: id.to_owned(),
            title: title.to_owned(),
            started_at: None,
            preview: preview.to_owned(),
            last_at: None,
            role: 0,
            project: String::new(),
            folder: String::new(),
            dispatched_by: String::new(),
            source: Source::User as i32,
            parent_session: String::new(),
            disposition: 0,
        }
    }

    fn job_session(id: &str, title: &str, role: SessionRole, project: &str) -> SessionInfo {
        SessionInfo {
            provider: String::new(),
            model: String::new(),
            role: role as i32,
            project: project.to_owned(),
            dispatched_by: "s-parent".to_owned(),
            source: Source::Model as i32,
            ..session_with(id, title, "hi")
        }
    }

    fn code_session(id: &str, title: &str, project: &str) -> SessionInfo {
        SessionInfo {
            provider: String::new(),
            model: String::new(),
            role: SessionRole::Executor as i32,
            project: project.to_owned(),
            dispatched_by: String::new(),
            source: Source::User as i32,
            ..session_with(id, title, "hi")
        }
    }

    fn picker_selected(app: &App) -> Option<usize> {
        app.picker().map(|picker| picker.selected)
    }

    fn end(partial: bool) -> NetEvent {
        NetEvent::End {
            partial,
            input_tokens: 0,
            output_tokens: 0,
            step_capped: false,
            grounding_json: String::new(),
            queued: false,
        }
    }

    fn queued_end() -> NetEvent {
        NetEvent::End {
            partial: false,
            input_tokens: 0,
            output_tokens: 0,
            step_capped: false,
            grounding_json: String::new(),
            queued: true,
        }
    }

    fn started(call_id: &str, name: &str) -> NetEvent {
        NetEvent::ToolStarted {
            call_id: call_id.to_owned(),
            name: name.to_owned(),
            arguments_json: String::new(),
        }
    }

    fn ended(call_id: &str, outcome: i32, content: &str) -> NetEvent {
        NetEvent::ToolEnded {
            call_id: call_id.to_owned(),
            outcome,
            content: content.to_owned(),
        }
    }

    #[test]
    fn enter_sends_and_shows_the_message() {
        let mut app = App::new();
        typed(&mut app, "hello");

        let command = app.on_key(key(KeyCode::Enter));

        assert_eq!(
            command,
            Some(Command::Send {
                session_id: None,
                content: "hello".to_owned(),
                attachments: Vec::new(),
            })
        );
        assert_eq!(app.block_contents(), [Block::You("hello".to_owned())]);
        assert_eq!(app.input, "");
        assert_eq!(app.status, Status::Streaming);
    }

    #[test]
    fn a_turn_streams_into_one_reply_block() {
        let mut app = App::new();
        typed(&mut app, "hi");
        app.on_key(key(KeyCode::Enter));

        let refresh = app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        app.on_net(NetEvent::Delta("hel".to_owned()));
        app.on_net(NetEvent::Delta("lo".to_owned()));
        let next = app.on_net(end(false));

        assert_eq!(refresh, None);
        assert_eq!(next, None);
        assert_eq!(app.session_id.as_deref(), Some("s-1"));
        assert_eq!(app.status, Status::Idle);
        assert_eq!(
            app.block_contents(),
            [
                Block::You("hi".to_owned()),
                Block::Arc {
                    text: "hello".to_owned(),
                    partial: false
                }
            ]
        );
    }

    #[test]
    fn a_cut_reply_is_marked_partial() {
        let mut app = App::new();
        typed(&mut app, "hi");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        app.on_net(NetEvent::Delta("half a th".to_owned()));
        app.on_net(end(true));

        assert!(matches!(
            app.transcript.last().map(|entry| &entry.block),
            Some(Block::Arc { partial: true, .. })
        ));
    }

    #[test]
    fn reasoning_streams_into_a_closed_live_thought() {
        let mut app = App::new();
        typed(&mut app, "hi");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });

        app.on_net(NetEvent::Reasoning("let me ".to_owned()));
        app.on_net(NetEvent::Reasoning("think".to_owned()));
        assert_eq!(
            app.block_contents(),
            [
                Block::You("hi".to_owned()),
                Block::Thought {
                    text: "let me think".to_owned(),
                    seconds: 1,
                    done: false,
                    open: false,
                },
            ],
            "the trace accumulates folded, where the reply will appear"
        );
    }

    #[test]
    fn a_turn_that_fails_mid_thought_keeps_the_trace_openable() {
        let mut app = App::new();
        typed(&mut app, "hi");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        app.on_net(NetEvent::Reasoning("hmm".to_owned()));
        app.on_net(NetEvent::Failed {
            code: "provider".to_owned(),
            msg: "upstream 500".to_owned(),
        });

        assert_eq!(
            app.block_contents(),
            [
                Block::You("hi".to_owned()),
                Block::Thought {
                    text: "hmm".to_owned(),
                    seconds: 1,
                    done: true,
                    open: false,
                },
                Block::Fault {
                    code: "provider".to_owned(),
                    msg: "upstream 500".to_owned()
                },
            ]
        );

        app.on_key(ctrl('o'));
        assert!(matches!(
            app.transcript[1].block,
            Block::Thought { open: true, .. }
        ));
    }

    #[test]
    fn details_follow_new_blocks_history_and_session_switches() {
        let mut app = App::new();
        app.on_key(ctrl('o'));
        app.on_net(NetEvent::Accepted {
            session_id: "s1".to_owned(),
        });
        for id in ["t1", "t2"] {
            app.on_net(NetEvent::Reasoning("checking".to_owned()));
            app.on_net(started(id, "bash"));
            app.on_net(ended(id, ToolOutcome::Ok as i32, "done"));
        }
        for entry in app.transcript.iter().filter(|entry| foldable(&entry.block)) {
            let mut expected = entry.block.clone();
            set_details(&mut expected, true);
            assert_eq!(entry.block, expected);
        }
        app.on_net(end(false));
        app.start_session(Some("s2".to_owned()));
        assert!(!app.show_details);
        app.start_session(Some("s1".to_owned()));
        assert!(app.show_details);
        app.on_net(NetEvent::History {
            session_id: "s1".to_owned(),
            entries: vec![call_entry("h1", "bash")],
        });
        assert!(matches!(
            app.transcript[0].block,
            Block::Tool { open: true, .. }
        ));
        app.mode = Mode::Visual;
        app.on_key(ctrl('o'));
        assert!(!app.show_details);
        assert!(matches!(
            app.transcript[0].block,
            Block::Tool { open: false, .. }
        ));
        app.on_net(NetEvent::Reasoning("next".to_owned()));
        assert!(matches!(
            app.transcript.last().unwrap().block,
            Block::Thought { open: false, .. }
        ));
        for mode in [Mode::Normal, Mode::Visual] {
            app.mode = mode;
            for c in ['o', 'O'] {
                app.on_key(key(KeyCode::Char(c)));
                assert!(!app.show_details);
                assert_eq!(app.overlay, Overlay::None);
            }
        }
        app.start_session(None);
        assert!(!app.show_details);
        assert!(!App::new().show_details);
    }

    #[test]
    fn tool_lines_resolve_by_call_id_with_two_in_flight() {
        let mut app = App::new();
        typed(&mut app, "hi");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        app.on_net(NetEvent::Reasoning("checking".to_owned()));
        app.on_net(started("a", "alpha"));
        app.on_net(started("b", "beta"));

        app.on_net(ended("b", ToolOutcome::Ok as i32, "found it"));
        assert_eq!(
            app.block_contents(),
            [
                Block::You("hi".to_owned()),
                Block::Thought {
                    text: "checking".to_owned(),
                    seconds: 1,
                    done: true,
                    open: false,
                },
                Block::Tool {
                    call_id: "a".to_owned(),
                    name: "alpha".to_owned(),
                    args: String::new(),
                    outcome: None,
                    content: String::new(),
                    open: false,
                },
                Block::Tool {
                    call_id: "b".to_owned(),
                    name: "beta".to_owned(),
                    args: String::new(),
                    outcome: Some("ok"),
                    content: "found it".to_owned(),
                    open: false,
                },
            ]
        );

        app.on_net(ended("a", ToolOutcome::Error as i32, "boom"));
        assert!(matches!(
            &app.transcript[2].block,
            Block::Tool {
                outcome: Some("error"),
                content,
                ..
            } if content == "boom"
        ));
    }

    const GROUNDING: &str = r#"{"webSearchQueries":["arc daemon"],"groundingChunks":[
        {"web":{"uri":"https://example.org/a","title":"Example A"}},
        {"web":{"uri":"https://example.org/b"}},
        {"retrieval":{"uri":"ignored"}}]}"#;

    #[test]
    fn grounding_sources_pull_titled_and_untitled_web_chunks_and_skip_the_rest() {
        assert_eq!(
            grounding_sources(GROUNDING),
            [
                ("Example A".to_owned(), "https://example.org/a".to_owned()),
                (
                    "https://example.org/b".to_owned(),
                    "https://example.org/b".to_owned()
                ),
            ],
            "a missing title falls back to the uri; non-web chunks are skipped"
        );
        assert_eq!(grounding_sources(""), Vec::<(String, String)>::new());
        assert_eq!(
            grounding_sources("not json"),
            Vec::<(String, String)>::new()
        );
    }

    const CODEX_CALL: &str = r#"{"type":"web_search_call","id":"ws_1","status":"in_progress"}"#;

    #[test]
    fn tool_activity_reports_what_the_hosted_search_did() {
        let done = r#"{"type":"web_search_call","id":"ws_1","status":"completed",
            "action":{"type":"search","query":"arc daemon"}}"#;
        assert_eq!(tool_activity(CODEX_CALL, done), "arc daemon");
        assert_eq!(tool_activity(CODEX_CALL, ""), "", "running shows no shape");
        assert_eq!(
            tool_activity(
                r#"{"action":{"type":"search","queries":["arc","daemon"]}}"#,
                ""
            ),
            "arc …"
        );
        assert_eq!(
            tool_activity(
                r#"{"action":{"type":"open_page","url":"https://example.org/x"}}"#,
                ""
            ),
            "https://example.org/x"
        );
        assert_eq!(
            tool_activity(
                r#"{"action":{"type":"find_in_page","url":"https://example.org/x","pattern":"install"}}"#,
                ""
            ),
            "'install' in https://example.org/x"
        );
        assert_eq!(
            tool_activity(r#"{"name":"google_search","query":"arc notes"}"#, ""),
            "arc notes"
        );
        assert_eq!(
            tool_activity(r#"{"query":"shared search"}"#, ""),
            "shared search"
        );
        assert_eq!(
            tool_activity(r#"{"url":"https://example.org/y"}"#, ""),
            "https://example.org/y"
        );
    }

    #[test]
    fn citation_spans_number_markers_and_never_invent_a_url() {
        let text =
            "one\u{e200}cite\u{e202}turn0search0\u{e201} two\u{e200}cite\u{e202}turn1news0\u{e201}";
        let chars = |at: usize| text[..at].chars().count();
        let first_close = text.find('\u{e201}').expect("first") + '\u{e201}'.len_utf8();
        let second_open = text.rfind('\u{e200}').expect("second");
        let grounding = serde_json::json!({
            "annotations": [
                {"type":"url_citation","url":"https://a.example/x","title":"A",
                 "start_index": 0, "end_index": chars(first_close)},
                {"type":"url_citation","url":"https://a.example/x","title": "A again",
                 "start_index": chars(second_open), "end_index": chars(text.len())},
                {"type":"url_citation","url":"https://b.example/y","title":"B",
                 "start_index": 0, "end_index": 0},
            ]
        })
        .to_string();

        let (numbered, sources) = cited(text, &grounding);
        assert_eq!(numbered, "one[1] two[1]", "one url, one number");
        assert_eq!(
            sources,
            [
                ("A".to_owned(), "https://a.example/x".to_owned()),
                ("B".to_owned(), "https://b.example/y".to_owned()),
            ]
        );

        let (unresolved, none) = cited(text, "");
        assert_eq!(
            unresolved, "one[source unavailable] two[source unavailable]",
            "no metadata is never a guess"
        );
        assert!(none.is_empty());
    }

    #[test]
    fn gemini_support_segments_bind_offsets_only_when_the_quoted_text_matches() {
        let quote = "water boils at \u{e200}cite\u{e202}turn0search0\u{e201}";
        let grounding = serde_json::json!({
            "groundingChunks": [{"web": {"uri": "https://example.org/w", "title": "Water"}}],
            "groundingSupports": [{
                "segment": {"startIndex": 0, "endIndex": quote.len(), "text": quote},
                "groundingChunkIndices": [0]
            }]
        })
        .to_string();
        assert_eq!(
            cited(quote, &grounding),
            (
                "water boils at [1]".to_owned(),
                vec![("Water".to_owned(), "https://example.org/w".to_owned())]
            )
        );

        let mismatched = serde_json::json!({
            "groundingChunks": [{"web": {"uri": "https://example.org/w"}}],
            "groundingSupports": [{
                "segment": {"startIndex": 0, "endIndex": quote.len(), "text": "different"},
                "groundingChunkIndices": [0]
            }]
        })
        .to_string();
        assert_eq!(
            cited(quote, &mismatched).0,
            "water boils at [source unavailable]",
            "offsets are not trusted without the quoted text"
        );
    }

    #[test]
    fn non_ascii_text_keeps_citation_offsets_in_characters() {
        let text = "héllo\u{e200}cite\u{e202}turn0search0\u{e201} fin";
        let open = text.find('\u{e200}').expect("marker");
        let close = text.find('\u{e201}').expect("marker") + '\u{e201}'.len_utf8();
        let chars = |at: usize| text[..at].chars().count();
        let grounding = serde_json::json!({
            "annotations": [{"type":"url_citation","url":"https://a.example/x","title":"A",
                "start_index": chars(open), "end_index": chars(close)}]
        })
        .to_string();
        assert_eq!(cited(text, &grounding).0, "héllo[1] fin");
    }

    #[test]
    fn gemini_uses_byte_offsets_and_rejects_unsupported_part_indices() {
        let text = "α🙂 report";
        let metadata = |end, part| {
            serde_json::json!({
                "groundingChunks": [
                    {"web": {"uri": "https://first.example/"}},
                    {"web": {"uri": "https://second.example/"}}
                ],
                "groundingSupports": [{
                    "segment": {"startIndex": 0, "endIndex": end, "text": text, "partIndex": part},
                    "groundingChunkIndices": [0, 1]
                }]
            })
            .to_string()
        };
        assert_eq!(cited(text, &metadata(text.len(), 0)).0, "α🙂 report[1,2]");
        assert_eq!(cited(text, &metadata(text.chars().count(), 0)).0, text);
        assert_eq!(cited(text, &metadata(text.len(), 1)).0, text);
    }

    #[test]
    fn a_grounded_end_normalizes_every_reply_block_of_the_turn() {
        let mut app = App::new();
        typed(&mut app, "search");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        app.on_net(NetEvent::Delta(
            "first\u{e200}cite\u{e202}turn0search0\u{e201}".to_owned(),
        ));
        app.on_net(started("t1", "web_search"));
        app.on_net(ended("t1", ToolOutcome::Ok as i32, "done"));
        app.on_net(NetEvent::Delta(
            "second\u{e200}cite\u{e202}turn1search0\u{e201}".to_owned(),
        ));
        let combined = "first\u{e200}cite\u{e202}turn0search0\u{e201}second\u{e200}cite\u{e202}turn1search0\u{e201}";
        let first = combined.find('\u{e200}').expect("first");
        let first_end = combined.find('\u{e201}').expect("first") + '\u{e201}'.len_utf8();
        let second = combined.rfind('\u{e200}').expect("second");
        let chars = |at: usize| combined[..at].chars().count();
        let grounding = serde_json::json!({
            "annotations": [
                {"type":"url_citation","url":"https://a.example/x","title":"A",
                 "start_index": chars(first), "end_index": chars(first_end)},
                {"type":"url_citation","url":"https://b.example/y","title":"B",
                 "start_index": chars(second), "end_index": chars(combined.len())},
            ]
        })
        .to_string();
        app.on_net(NetEvent::End {
            partial: false,
            input_tokens: 0,
            output_tokens: 0,
            step_capped: false,
            grounding_json: grounding,
            queued: false,
        });

        let replies: Vec<&str> = app
            .transcript
            .iter()
            .filter_map(|entry| match &entry.block {
                Block::Arc { text, .. } if !text.is_empty() => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(
            replies,
            ["first[1]", "second[2]"],
            "offsets are cumulative across reply blocks"
        );
        assert!(matches!(
            app.transcript.last().map(|entry| &entry.block),
            Some(Block::Sources(sources)) if sources.len() == 2
        ));
    }

    #[test]
    fn a_steer_does_not_move_the_turn_boundary() {
        let mut app = App::new();
        typed(&mut app, "start");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        app.on_net(NetEvent::Delta(
            "alpha\u{e200}cite\u{e202}turn0search0\u{e201}".to_owned(),
        ));
        typed(&mut app, "also this");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Delta(
            "beta\u{e200}cite\u{e202}turn1search0\u{e201}".to_owned(),
        ));
        let combined = "alpha\u{e200}cite\u{e202}turn0search0\u{e201}beta\u{e200}cite\u{e202}turn1search0\u{e201}";
        let chars = |at: usize| combined[..at].chars().count();
        let first = combined.find('\u{e200}').expect("first");
        let first_end = combined.find('\u{e201}').expect("first") + '\u{e201}'.len_utf8();
        let second = combined.rfind('\u{e200}').expect("second");
        let grounding = serde_json::json!({
            "annotations": [
                {"type":"url_citation","url":"https://a.example/x","title":"A",
                 "start_index": chars(first), "end_index": chars(first_end)},
                {"type":"url_citation","url":"https://b.example/y","title":"B",
                 "start_index": chars(second), "end_index": chars(combined.len())},
            ]
        })
        .to_string();
        app.on_net(NetEvent::End {
            partial: false,
            input_tokens: 0,
            output_tokens: 0,
            step_capped: false,
            grounding_json: grounding,
            queued: false,
        });

        let replies: Vec<&str> = app
            .transcript
            .iter()
            .filter_map(|entry| match &entry.block {
                Block::Arc { text, .. } if !text.is_empty() => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(
            replies,
            ["alpha[1]", "beta[2]"],
            "the boundary precedes the steer"
        );
    }

    #[test]
    fn a_support_with_several_chunk_indices_cites_all_of_them() {
        let quote = "both\u{e200}cite\u{e202}turn0search0\u{e201}";
        let grounding = serde_json::json!({
            "groundingChunks": [
                {"web": {"uri": "https://a.example/x", "title": "A"}},
                {"web": {"uri": "https://b.example/y", "title": "B"}},
            ],
            "groundingSupports": [{
                "segment": {"startIndex": 0, "endIndex": quote.len(), "text": quote},
                "groundingChunkIndices": [0, 1],
            }]
        })
        .to_string();
        let (text, sources) = cited(quote, &grounding);
        assert_eq!(text, "both[1,2]");
        assert_eq!(sources.len(), 2);
    }

    #[test]
    fn a_historical_server_call_reports_the_query_it_ran() {
        let completed = r#"{"type":"web_search_call","id":"ws_1","status":"completed",
            "action":{"type":"search","query":"arc daemon"}}"#;
        let blocks = history_blocks(vec![HistoryEntry {
            seq: 2,
            entry: Some(history_entry::Entry::ServerCall(
                arc_proto::v1::HistoryServerCall {
                    name: "web_search".to_owned(),
                    arguments_json: CODEX_CALL.to_owned(),
                    response_json: completed.to_owned(),
                },
            )),
        }]);
        let Block::Tool {
            name,
            args,
            outcome,
            content,
            ..
        } = &blocks[0].block
        else {
            panic!("a server call renders as a tool row: {:?}", blocks[0].block);
        };
        assert_eq!(name, "web_search");
        assert_eq!(outcome, &Some("ok"));
        assert_eq!(tool_activity(args, content), "arc daemon");
    }

    #[test]
    fn only_web_sources_become_links() {
        let grounding = serde_json::json!({
            "annotations": [
                {"type":"url_citation","url":"javascript:alert(1)","title":"bad"},
                {"type":"url_citation","url":"https://example.org/ok","title":"ok"},
                {"type":"url_citation","url":"file:///etc/passwd","title":"bad"},
            ]
        })
        .to_string();
        assert_eq!(
            grounding_sources(&grounding),
            [("ok".to_owned(), "https://example.org/ok".to_owned())]
        );
    }

    #[test]
    fn history_markers_without_metadata_say_the_source_is_unavailable() {
        let text = "claim\u{e200}cite\u{e202}turn0search0\u{e201}.";
        let blocks = history_blocks(vec![prose_entry_at(1, Role::Assistant as i32, text, false)]);
        assert_eq!(
            blocks[0].block,
            Block::Arc {
                text: "claim[source unavailable].".to_owned(),
                partial: false,
            }
        );
    }

    #[test]
    fn a_grounded_end_appends_a_sources_block_and_an_ungrounded_one_does_not() {
        let mut app = App::new();
        typed(&mut app, "what's new?");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        app.on_net(NetEvent::Delta("the answer".to_owned()));
        app.on_net(NetEvent::End {
            partial: false,
            input_tokens: 0,
            output_tokens: 0,
            step_capped: false,
            grounding_json: GROUNDING.to_owned(),
            queued: false,
        });
        assert!(
            matches!(
                app.transcript.last().map(|entry| &entry.block),
                Some(Block::Sources(sources)) if sources.len() == 2
            ),
            "citations sit under the answer, got {:?}",
            app.transcript.last().map(|entry| &entry.block)
        );

        typed(&mut app, "and plainly?");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Delta("no web involved".to_owned()));
        app.on_net(end(false));
        assert!(
            !matches!(
                app.transcript.last().map(|entry| &entry.block),
                Some(Block::Sources(_))
            ),
            "an ungrounded turn adds nothing"
        );
    }

    #[test]
    fn usage_never_adds_a_row_to_live_or_reopened_turns() {
        let mut app = App::new();
        typed(&mut app, "hi");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        app.on_net(NetEvent::Delta("hello".to_owned()));

        app.on_net(NetEvent::End {
            partial: false,
            input_tokens: 2345,
            output_tokens: 140,
            step_capped: false,
            grounding_json: String::new(),
            queued: false,
        });

        let expected = [
            Block::You("hi".into()),
            Block::Arc {
                text: "hello".into(),
                partial: false,
            },
        ];
        assert_eq!(app.block_contents(), expected);
        assert_eq!(app.turn_elapsed_seconds(), None);

        let message = HistoryMessage {
            input_tokens: 2345,
            output_tokens: 140,
            elapsed_ms: 2700,
            ..prose(Role::Assistant as i32, "hello", false)
        };
        app.on_net(NetEvent::History {
            session_id: "s-1".into(),
            entries: vec![
                prose_entry(Role::User as i32, "hi", false),
                HistoryEntry {
                    seq: 2,
                    entry: Some(history_entry::Entry::Message(message)),
                },
            ],
        });
        assert_eq!(app.block_contents(), expected);
    }

    #[test]
    fn a_step_capped_end_appends_a_dim_notice_after_the_reply() {
        let mut app = App::new();
        typed(&mut app, "hi");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        app.on_net(NetEvent::Delta("in progress".to_owned()));

        app.on_net(NetEvent::End {
            partial: false,
            input_tokens: 0,
            output_tokens: 0,
            step_capped: true,
            grounding_json: String::new(),
            queued: false,
        });

        assert_eq!(
            app.transcript.last().map(|entry| &entry.block),
            Some(&Block::StepCapped)
        );
    }

    #[test]
    fn a_failed_turn_replaces_the_empty_reply_with_a_fault() {
        let mut app = App::new();
        typed(&mut app, "hi");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        app.on_net(NetEvent::Failed {
            code: "provider".to_owned(),
            msg: "upstream 500".to_owned(),
        });

        assert_eq!(
            app.block_contents(),
            [
                Block::You("hi".to_owned()),
                Block::Fault {
                    code: "provider".to_owned(),
                    msg: "upstream 500".to_owned()
                }
            ]
        );
        assert_eq!(app.last_error.as_deref(), Some("provider"));
        assert_eq!(app.status, Status::Idle);
    }

    #[test]
    fn typing_while_streaming_sends_live_and_pushes_the_you_block() {
        let mut app = App::new();
        typed(&mut app, "one");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });

        typed(&mut app, "two");
        let command = app.on_key(key(KeyCode::Enter));

        assert_eq!(
            command,
            Some(Command::SendLive {
                session_id: "s-1".to_owned(),
                content: "two".to_owned(),
                attachments: Vec::new(),
            }),
            "a message typed mid-turn goes to the live turn, not a local queue"
        );
        assert_eq!(
            app.block_contents(),
            [
                Block::You("one".to_owned()),
                Block::Arc {
                    text: String::new(),
                    partial: false
                },
                Block::You("two".to_owned()),
            ],
            "the You block lands immediately, not after the turn ends"
        );
        assert_eq!(app.status, Status::Streaming);
    }

    #[test]
    fn a_message_typed_before_the_first_accept_sends_once_the_session_is_named() {
        let mut app = App::new();
        typed(&mut app, "one");
        app.on_key(key(KeyCode::Enter));

        // the first message is in flight; no session id exists yet to steer into
        typed(&mut app, "two");
        assert_eq!(
            app.on_key(key(KeyCode::Enter)),
            None,
            "held until a session id is known, like pending_first"
        );

        let flushed = app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });

        assert_eq!(
            flushed,
            Some(Command::Send {
                session_id: Some("s-1".to_owned()),
                content: "two".to_owned(),
                attachments: Vec::new(),
            }),
            "sent as soon as the accept names the session"
        );
        assert_eq!(app.status, Status::Streaming);
    }

    #[test]
    fn an_idle_disconnect_reconnects_quietly_and_keeps_the_draft() {
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());
        app.set_blocks(vec![Block::You("earlier".to_owned())]);
        typed(&mut app, "half a thought");

        assert_eq!(
            app.on_net(NetEvent::Disconnected {
                reason: "the daemon closed the connection".to_owned(),
            }),
            None,
            "recovery is the connection task's job; nothing is queued here"
        );
        assert_eq!(app.status, Status::Reconnecting);
        assert_eq!(
            app.block_contents(),
            [Block::You("earlier".to_owned())],
            "an idle drop adds no fault to the transcript"
        );
        assert_eq!(app.input, "half a thought", "the draft survives");

        assert_eq!(
            app.on_net(NetEvent::Reconnected),
            Some(Command::History {
                session_id: "s-1".to_owned()
            }),
            "recovery reloads durable history, and sends nothing"
        );
        assert_eq!(app.status, Status::Idle);
        assert!(app.refetch_in_flight);
    }

    #[test]
    fn a_reconnect_during_an_unaccepted_send_waits_for_that_send() {
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());
        typed(&mut app, "hello");
        assert!(matches!(
            app.on_key(key(KeyCode::Enter)),
            Some(Command::Send { .. })
        ));
        assert_eq!(app.status, Status::Streaming);
        assert_eq!(app.live_streams, 0, "not accepted yet");

        app.on_net(NetEvent::Disconnected {
            reason: "the daemon closed the connection".to_owned(),
        });
        assert_eq!(
            app.status,
            Status::Streaming,
            "a send in flight is not shown as an idle reconnect"
        );
        assert_eq!(
            app.on_net(NetEvent::Reconnected),
            None,
            "history would land before the accept and erase the sent text"
        );
        assert!(app.resync_pending);

        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        assert_eq!(
            app.on_net(NetEvent::End {
                partial: false,
                input_tokens: 0,
                output_tokens: 0,
                step_capped: false,
                grounding_json: String::new(),
                queued: false,
            }),
            Some(Command::History {
                session_id: "s-1".to_owned()
            }),
            "the deferred reload runs once the turn is over"
        );
        assert_eq!(app.status, Status::Idle);
        app.on_net(NetEvent::History {
            session_id: "s-1".to_owned(),
            entries: vec![
                prose_entry(arc_proto::v1::Role::User as i32, "hello", false),
                prose_entry(arc_proto::v1::Role::Assistant as i32, "hi there", false),
            ],
        });

        typed(&mut app, "next");
        assert!(
            matches!(
                app.on_key(key(KeyCode::Enter)),
                Some(Command::Send { content, .. }) if content == "next"
            ),
            "a normal send follows recovery"
        );
    }

    #[test]
    fn a_history_reply_before_acceptance_keeps_the_optimistic_message() {
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());
        typed(&mut app, "hello");
        app.on_key(key(KeyCode::Enter));
        app.refetch_in_flight = true;

        assert_eq!(
            app.on_net(NetEvent::History {
                session_id: "s-1".to_owned(),
                entries: vec![prose_entry(
                    arc_proto::v1::Role::Assistant as i32,
                    "an older reply",
                    false
                )],
            }),
            None
        );
        assert_eq!(
            app.block_contents(),
            [Block::You("hello".to_owned())],
            "the message in flight stays visible"
        );
        assert!(
            !app.refetch_in_flight,
            "the composer is not left waiting on an answer it cannot apply"
        );
        assert!(app.resync_pending, "the reload is retried after the turn");

        typed(&mut app, "and one more");
        assert!(
            matches!(
                app.on_key(key(KeyCode::Enter)),
                Some(Command::SendLive { content, .. }) if content == "and one more"
            ),
            "typing is not blocked by the dropped reply"
        );
    }

    #[test]
    fn a_history_reply_while_streaming_defers_the_reconcile() {
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        app.on_net(NetEvent::Delta("half an ans".to_owned()));
        app.refetch_in_flight = true;

        app.on_net(NetEvent::History {
            session_id: "s-1".to_owned(),
            entries: vec![prose_entry(
                arc_proto::v1::Role::Assistant as i32,
                "the whole answer",
                false,
            )],
        });
        assert_eq!(
            app.block_contents().last(),
            Some(&Block::Arc {
                text: "half an ans".to_owned(),
                partial: false
            }),
            "the live stream keeps its own transcript"
        );
        assert!(!app.refetch_in_flight);
        assert!(app.resync_pending);

        assert_eq!(
            app.on_net(NetEvent::End {
                partial: false,
                input_tokens: 0,
                output_tokens: 0,
                step_capped: false,
                grounding_json: String::new(),
                queued: false,
            }),
            Some(Command::History {
                session_id: "s-1".to_owned()
            })
        );
        app.on_net(NetEvent::History {
            session_id: "s-1".to_owned(),
            entries: vec![prose_entry(
                arc_proto::v1::Role::Assistant as i32,
                "the whole answer",
                false,
            )],
        });
        assert_eq!(
            app.block_contents().last(),
            Some(&Block::Arc {
                text: "the whole answer".to_owned(),
                partial: false
            }),
            "the durable transcript replaces the live one once it ends"
        );
        typed(&mut app, "next");
        assert!(matches!(
            app.on_key(key(KeyCode::Enter)),
            Some(Command::Send { content, .. }) if content == "next"
        ));
    }

    #[test]
    fn a_subscription_loss_leaves_an_unacknowledged_picture_with_its_send() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("screen.png");
        std::fs::write(&path, b"\x89PNG\r\n\x1a\nbody").unwrap();
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());
        normal(&mut app, &format!(":attach {}", path.display()));
        app.on_key(key(KeyCode::Enter));
        app.mode = Mode::Insert;
        typed(&mut app, "what is this?");
        let Some(Command::Send { attachments, .. }) = app.on_key(key(KeyCode::Enter)) else {
            panic!("the message carries the picture");
        };
        assert_eq!(app.sending_attachments.len(), 1);

        app.on_net(NetEvent::Disconnected {
            reason: "the subscription socket closed".to_owned(),
        });
        assert!(
            app.pending_attachments().is_empty(),
            "losing notifications says nothing about the turn socket"
        );
        assert_eq!(app.sending_attachments.len(), 1);

        app.on_net(NetEvent::SendUnconfirmed {
            session_id: Some("s-1".to_owned()),
            content: "what is this?".to_owned(),
            attachments,
            code: "disconnected".to_owned(),
            msg: "the daemon closed the connection".to_owned(),
        });
        assert_eq!(
            app.pending_attachments().len(),
            1,
            "the picture comes back with its own send, exactly once"
        );
        assert!(app.sending_attachments.is_empty());
    }

    #[test]
    fn a_subscription_loss_leaves_a_live_turn_streaming() {
        let mut app = App::new();
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        app.on_net(NetEvent::Delta("half an ans".to_owned()));

        assert_eq!(
            app.on_net(NetEvent::Disconnected {
                reason: "the subscription socket closed".to_owned(),
            }),
            None
        );
        assert_eq!(
            app.status,
            Status::Streaming,
            "the turn streams on its own socket; only notifications stopped"
        );
        assert_eq!(app.live_streams, 1);
        assert!(
            !app.block_contents()
                .iter()
                .any(|block| matches!(block, Block::Fault { .. })),
            "a lost subscription is not a turn failure"
        );

        assert_eq!(
            app.on_net(NetEvent::Reconnected),
            None,
            "the live stream keeps the transcript until it ends"
        );
        assert!(app.resync_pending);
        app.on_net(NetEvent::Delta("wer".to_owned()));
        assert_eq!(
            app.block_contents().last(),
            Some(&Block::Arc {
                text: "half an answer".to_owned(),
                partial: false
            })
        );

        assert_eq!(
            app.on_net(NetEvent::End {
                partial: false,
                input_tokens: 0,
                output_tokens: 0,
                step_capped: false,
                grounding_json: String::new(),
                queued: false,
            }),
            Some(Command::History {
                session_id: "s-1".to_owned()
            }),
            "the transcript is reconciled once the stream ends"
        );
        assert_eq!(app.status, Status::Idle);
    }

    #[test]
    fn a_lost_stream_is_reconciled_from_history_not_continued() {
        let mut app = App::new();
        app.set_blocks(vec![Block::You("hello".to_owned())]);
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        app.on_net(NetEvent::Delta("half an ans".to_owned()));
        assert_eq!(app.status, Status::Streaming);

        assert_eq!(
            app.on_net(NetEvent::Failed {
                code: "disconnected".to_owned(),
                msg: "the daemon closed the connection".to_owned(),
            }),
            None
        );
        assert_eq!(app.live_streams, 0, "the cut stream is over");
        assert_eq!(app.status, Status::Idle);

        app.on_net(NetEvent::Disconnected {
            reason: "the subscription socket closed".to_owned(),
        });
        assert_eq!(app.status, Status::Reconnecting);
        assert_eq!(
            app.on_net(NetEvent::Reconnected),
            Some(Command::History {
                session_id: "s-1".to_owned()
            })
        );
        app.on_net(NetEvent::History {
            session_id: "s-1".to_owned(),
            entries: vec![
                prose_entry(arc_proto::v1::Role::User as i32, "hello", false),
                prose_entry(
                    arc_proto::v1::Role::Assistant as i32,
                    "the whole answer",
                    false,
                ),
            ],
        });

        assert_eq!(
            app.block_contents(),
            [
                Block::You("hello".to_owned()),
                Block::Arc {
                    text: "the whole answer".to_owned(),
                    partial: false
                },
                Block::Fault {
                    code: "interrupted".to_owned(),
                    msg: "the connection dropped mid-turn; this is what the daemon recorded"
                        .to_owned()
                },
            ],
            "the cut stream is gone, the durable reply stands, and the cut is named"
        );
        assert_eq!(app.status, Status::Idle);
    }

    #[test]
    fn an_unconfirmed_new_session_returns_its_text_without_replaying_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut app = App::new();
        app.set_launch_dir(Some(dir.path().to_path_buf()));
        typed(&mut app, "the first message");
        assert!(matches!(
            app.on_key(key(KeyCode::Enter)),
            Some(Command::CreateSession { .. })
        ));
        assert!(app.pending_first.is_some());
        assert_eq!(app.input, "");

        app.on_net(NetEvent::Disconnected {
            reason: "the daemon closed the connection".to_owned(),
        });
        assert!(
            app.pending_first.is_none(),
            "the create's reply will never arrive"
        );
        assert_eq!(
            app.input, "the first message",
            "the text the daemon never received is back where it was typed"
        );
        assert!(
            app.block_contents().iter().any(|block| matches!(
                block,
                Block::Fault { code, msg }
                    if code == "unconfirmed" && msg.contains("may or may not exist")
            )),
            "the transcript says the session is uncertain"
        );
        assert_eq!(app.status, Status::Reconnecting);

        assert_eq!(
            app.on_net(NetEvent::Reconnected),
            None,
            "no session id is known, so nothing is reloaded"
        );
        assert_eq!(app.status, Status::Idle);
        assert_eq!(app.input, "the first message");
        assert_eq!(
            app.block_contents()
                .iter()
                .filter(|block| matches!(block, Block::You(_)))
                .count(),
            1,
            "the optimistic line stays single: nothing is resent unasked"
        );
    }

    #[test]
    fn a_send_the_daemon_never_accepted_returns_to_the_composer() {
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());
        typed(&mut app, "the message");
        assert!(matches!(
            app.on_key(key(KeyCode::Enter)),
            Some(Command::Send { .. })
        ));
        assert_eq!(app.status, Status::Streaming);

        assert_eq!(
            app.on_net(NetEvent::SendUnconfirmed {
                session_id: Some("s-1".to_owned()),
                content: "the message".to_owned(),
                attachments: Vec::new(),
                code: "disconnected".to_owned(),
                msg: "the daemon closed the connection".to_owned(),
            }),
            None,
            "an unconfirmed send is never replayed"
        );
        assert_eq!(app.status, Status::Idle);
        assert_eq!(
            app.input, "the message",
            "the text returns instead of being lost with the optimistic block"
        );
        assert_eq!(app.last_error.as_deref(), Some("not confirmed"));
        assert!(
            app.block_contents().iter().any(|block| matches!(
                block,
                Block::Fault { code, msg }
                    if code == "not confirmed"
                        && msg.contains("may have recorded it")
                        && msg.contains("Nothing was resent.")
            )),
            "the outcome is named in the transcript without claiming it did not land"
        );

        typed(&mut app, " again");
        assert!(
            matches!(
                app.on_key(key(KeyCode::Enter)),
                Some(Command::Send { content, .. }) if content == "the message again"
            ),
            "a normal send follows once the text is back"
        );
    }

    #[test]
    fn a_steer_whose_outcome_is_unknown_returns_its_own_text() {
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        typed(&mut app, "no, use GPIO 4");
        assert!(matches!(
            app.on_key(key(KeyCode::Enter)),
            Some(Command::SendLive { .. })
        ));
        assert_eq!(app.input, "");

        app.on_net(NetEvent::SendUnconfirmed {
            session_id: Some("s-1".to_owned()),
            content: "no, use GPIO 4".to_owned(),
            attachments: Vec::new(),
            code: "disconnected".to_owned(),
            msg: "the daemon closed the connection".to_owned(),
        });
        assert_eq!(
            app.input, "no, use GPIO 4",
            "the steer's own text returns, not some earlier send's"
        );
        assert_eq!(
            app.status,
            Status::Streaming,
            "the first turn is still streaming"
        );
    }

    #[test]
    fn unsent_text_lands_above_a_newer_draft() {
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());
        typed(&mut app, "the first message");
        app.on_key(key(KeyCode::Enter));
        typed(&mut app, "a newer thought");
        app.on_net(NetEvent::SendUnconfirmed {
            session_id: Some("s-1".to_owned()),
            content: "the first message".to_owned(),
            attachments: Vec::new(),
            code: "disconnected".to_owned(),
            msg: "the daemon closed the connection".to_owned(),
        });
        assert_eq!(
            app.input, "the first message\n\na newer thought",
            "neither the unsent text nor the newer draft is lost"
        );
    }

    #[test]
    fn a_failed_steer_never_clears_a_send_still_awaiting_its_answer() {
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());
        typed(&mut app, "the first message");
        assert!(matches!(
            app.on_key(key(KeyCode::Enter)),
            Some(Command::Send { .. })
        ));
        typed(&mut app, "a steer");
        assert!(matches!(
            app.on_key(key(KeyCode::Enter)),
            Some(Command::SendLive { .. })
        ));
        assert_eq!(app.pending_sends, 2);

        app.on_net(NetEvent::SendUnconfirmed {
            session_id: Some("s-1".to_owned()),
            content: "a steer".to_owned(),
            attachments: Vec::new(),
            code: "disconnected".to_owned(),
            msg: "the daemon closed the connection".to_owned(),
        });
        app.on_net(NetEvent::Disconnected {
            reason: "the daemon restarted".to_owned(),
        });

        assert_eq!(app.pending_sends, 1, "the first send is still unanswered");
        assert_eq!(
            app.status,
            Status::Streaming,
            "its answer may still come on its own socket"
        );
        assert_eq!(
            app.on_net(NetEvent::Reconnected),
            None,
            "history waits for the send that is still open"
        );
        assert!(app.resync_pending);
        assert_eq!(app.input, "a steer", "only the steer's own text came back");

        assert_eq!(
            app.on_net(NetEvent::SendUnconfirmed {
                session_id: Some("s-1".to_owned()),
                content: "the first message".to_owned(),
                attachments: Vec::new(),
                code: "disconnected".to_owned(),
                msg: "the daemon closed the connection".to_owned(),
            }),
            Some(Command::History {
                session_id: "s-1".to_owned()
            }),
            "the deferred reload runs once the last send settles"
        );
        assert_eq!(app.pending_sends, 0);
        assert_eq!(
            app.input, "the first message\n\na steer",
            "neither text is clobbered"
        );
    }

    #[test]
    fn a_failure_under_a_streaming_reply_leaves_the_reply_one_block() {
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());
        typed(&mut app, "the first message");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        app.on_net(NetEvent::Delta("half an ans".to_owned()));

        app.on_net(NetEvent::RequestFailed {
            code: "internal".to_owned(),
            msg: "a memory request failed".to_owned(),
        });
        app.on_net(NetEvent::Delta("wer".to_owned()));

        assert_eq!(
            app.block_contents(),
            [
                Block::You("the first message".to_owned()),
                Block::Fault {
                    code: "internal".to_owned(),
                    msg: "a memory request failed".to_owned()
                },
                Block::Arc {
                    text: "half an answer".to_owned(),
                    partial: false
                },
            ],
            "the reply stays one block, and the failure is named above it"
        );
    }

    #[test]
    fn a_send_lost_with_the_socket_stays_visible_as_reconnecting() {
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());
        typed(&mut app, "the message");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Disconnected {
            reason: "the daemon restarted".to_owned(),
        });
        assert_eq!(
            app.status,
            Status::Streaming,
            "the send's outcome is still open"
        );

        app.on_net(NetEvent::SendUnconfirmed {
            session_id: Some("s-1".to_owned()),
            content: "the message".to_owned(),
            attachments: Vec::new(),
            code: "disconnected".to_owned(),
            msg: "the daemon closed the connection".to_owned(),
        });
        assert_eq!(
            app.status,
            Status::Reconnecting,
            "the subscription is down, so the view says so"
        );

        app.on_net(NetEvent::AttachmentsAccepted(Vec::new()));
        assert_eq!(
            app.status,
            Status::Reconnecting,
            "another socket's event does not claim the subscription is back"
        );

        assert!(matches!(
            app.on_net(NetEvent::Reconnected),
            Some(Command::History { .. })
        ));
        assert_eq!(app.status, Status::Idle);
    }

    #[test]
    fn a_suspended_session_keeps_its_pending_send_and_gets_its_text_back() {
        let mut app = App::new();
        app.on_net(NetEvent::Sessions(vec![session("s-1"), session("s-2")]));
        assert!(matches!(
            app.start_session(Some("s-1".to_owned())),
            Some(Command::History { .. })
        ));
        app.refetch_in_flight = false;
        typed(&mut app, "the first message");
        assert!(matches!(
            app.on_key(key(KeyCode::Enter)),
            Some(Command::Send { .. })
        ));
        assert_eq!(app.pending_sends, 1);

        app.start_session(Some("s-2".to_owned()));
        assert_eq!(app.pending_sends, 0, "each view owns its own count");
        assert_eq!(app.status, Status::Idle);

        app.on_net(NetEvent::SendUnconfirmed {
            session_id: Some("s-1".to_owned()),
            content: "the first message".to_owned(),
            attachments: Vec::new(),
            code: "disconnected".to_owned(),
            msg: "the daemon closed the connection".to_owned(),
        });
        assert_eq!(
            app.input, "",
            "a send made elsewhere reports where it was written"
        );
        assert!(
            !app.block_contents()
                .iter()
                .any(|block| matches!(block, Block::Fault { .. })),
            "the open session says nothing about another session's send"
        );

        app.start_session(Some("s-1".to_owned()));
        assert_eq!(app.pending_sends, 0);
        assert_eq!(
            app.input, "the first message",
            "the text is back in the session that wrote it"
        );
    }

    #[test]
    fn a_second_message_without_a_session_waits_and_comes_back_above_the_draft() {
        let mut app = App::new();
        typed(&mut app, "the first message");
        assert!(matches!(
            app.on_key(key(KeyCode::Enter)),
            Some(Command::Send {
                session_id: None,
                ..
            })
        ));
        typed(&mut app, "the second message");
        assert_eq!(
            app.on_key(key(KeyCode::Enter)),
            None,
            "there is no session to steer into yet"
        );
        assert_eq!(
            app.pending_live.as_ref().map(|(text, _)| text.as_str()),
            Some("the second message")
        );

        typed(&mut app, "a newer thought");
        assert_eq!(app.on_key(key(KeyCode::Enter)), None);
        assert_eq!(
            app.input, "a newer thought",
            "a third message never overwrites the held one"
        );

        app.on_net(NetEvent::Failed {
            code: "internal".to_owned(),
            msg: "the send was refused".to_owned(),
        });
        assert_eq!(
            app.input, "the second message\n\na newer thought",
            "the held message comes back above the draft"
        );
        assert!(app.pending_live.is_none());
    }

    #[test]
    fn a_refused_create_returns_both_held_messages_in_order() {
        let mut app = App::new();
        app.set_launch_dir(Some("/tmp".into()));
        typed(&mut app, "the first message");
        assert!(matches!(
            app.on_key(key(KeyCode::Enter)),
            Some(Command::CreateSession { .. })
        ));
        typed(&mut app, "the second message");
        app.on_key(key(KeyCode::Enter));
        typed(&mut app, "a newer thought");
        app.on_key(key(KeyCode::Enter));
        assert_eq!(app.input, "a newer thought");

        app.on_net(NetEvent::RequestFailed {
            code: "internal".to_owned(),
            msg: "the daemon refused the create".to_owned(),
        });

        assert_eq!(
            app.input, "the first message\n\nthe second message\n\na newer thought",
            "both held messages come back where the reader left them"
        );
        assert!(app.pending_first.is_none());
        assert!(app.pending_live.is_none());
    }

    #[test]
    fn an_unsent_picture_comes_back_without_a_blank_paragraph() {
        let picture = ImageAttachment {
            name: "sketch.png".to_owned(),
            media_type: "image/png".to_owned(),
            data: vec![1, 2, 3],
        };
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());
        app.pending_attachments.push(picture.clone());
        assert!(matches!(
            app.on_key(key(KeyCode::Enter)),
            Some(Command::Send { attachments, .. }) if attachments == [picture.clone()]
        ));
        typed(&mut app, "a newer thought");

        app.on_net(NetEvent::SendUnconfirmed {
            session_id: Some("s-1".to_owned()),
            content: String::new(),
            attachments: vec![picture],
            code: "disconnected".to_owned(),
            msg: "the daemon closed the connection".to_owned(),
        });

        assert_eq!(
            app.input, "a newer thought",
            "a picture with no text adds no blank paragraph"
        );
        assert_eq!(app.pending_attachments().len(), 1);
    }

    #[test]
    fn an_unconfirmed_create_keeps_an_attachment_exactly_once() {
        let mut app = App::new();
        app.set_launch_dir(Some("/tmp".into()));
        app.pending_attachments.push(ImageAttachment {
            name: "sketch.png".to_owned(),
            media_type: "image/png".to_owned(),
            data: vec![1, 2, 3],
        });
        typed(&mut app, "the first message");
        app.on_key(key(KeyCode::Enter));
        assert!(
            app.pending_attachments().is_empty(),
            "the create carries it"
        );
        typed(&mut app, "a newer thought");

        app.on_net(NetEvent::RequestFailed {
            code: "internal".to_owned(),
            msg: "the daemon refused the create".to_owned(),
        });
        assert_eq!(
            app.input, "the first message\n\na newer thought",
            "both drafts survive a refused create"
        );
        assert_eq!(app.pending_attachments().len(), 1);
        assert_eq!(app.pending_attachments()[0].name, "sketch.png");
        assert_eq!(app.status, Status::Idle);
    }

    #[test]
    fn a_send_for_another_session_never_lands_in_the_open_composer() {
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());
        typed(&mut app, "the message");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        app.on_net(NetEvent::End {
            partial: false,
            input_tokens: 0,
            output_tokens: 0,
            step_capped: false,
            grounding_json: String::new(),
            queued: false,
        });
        app.on_net(NetEvent::SendUnconfirmed {
            session_id: Some("s-2".to_owned()),
            content: "another session's text".to_owned(),
            attachments: Vec::new(),
            code: "disconnected".to_owned(),
            msg: "the daemon closed the connection".to_owned(),
        });
        assert_eq!(
            app.input, "",
            "another session's text stays out of this one"
        );
    }

    #[test]
    fn attach_queues_image_bytes_for_the_next_message_and_clear_discards_them() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("screen.png");
        std::fs::write(&path, b"\x89PNG\r\n\x1a\nbody").unwrap();
        let mut app = App::new();

        normal(&mut app, &format!(":attach {}", path.display()));
        app.on_key(key(KeyCode::Enter));
        assert_eq!(app.pending_attachments.len(), 1);
        assert_eq!(app.pending_attachments[0].name, "screen.png");

        app.mode = Mode::Insert;
        typed(&mut app, "what is this?");
        let command = app.on_key(key(KeyCode::Enter));
        let Some(Command::Send {
            content,
            attachments,
            ..
        }) = command
        else {
            panic!("the next message carries the picture");
        };
        assert_eq!(content, "what is this?");
        assert_eq!(attachments[0].data, b"\x89PNG\r\n\x1a\nbody");
        assert_eq!(
            app.block_contents(),
            [Block::You("[image: screen.png]\nwhat is this?".to_owned())]
        );
        assert!(app.pending_attachments.is_empty());

        app.on_net(NetEvent::SendUnconfirmed {
            session_id: None,
            content: "what is this?".to_owned(),
            attachments,
            code: "unsupported_attachment".to_owned(),
            msg: "not supported".to_owned(),
        });
        assert_eq!(app.pending_attachments.len(), 1);
        normal(&mut app, ":attach clear");
        app.on_key(key(KeyCode::Enter));
        assert!(app.pending_attachments.is_empty());
    }

    #[test]
    fn each_send_restores_only_its_own_attachments_on_failure() {
        let dir = tempfile::tempdir().unwrap();
        let first = dir.path().join("first.png");
        let second = dir.path().join("second.png");
        std::fs::write(&first, b"\x89PNG\r\n\x1a\nfirst").unwrap();
        std::fs::write(&second, b"\x89PNG\r\n\x1a\nsecond").unwrap();
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());

        normal(&mut app, &format!(":attach {}", first.display()));
        app.on_key(key(KeyCode::Enter));
        app.mode = Mode::Insert;
        typed(&mut app, "first");
        assert!(matches!(
            app.on_key(key(KeyCode::Enter)),
            Some(Command::Send { attachments, .. }) if !attachments.is_empty()
        ));

        normal(&mut app, &format!(":attach {}", second.display()));
        app.on_key(key(KeyCode::Enter));
        app.mode = Mode::Insert;
        typed(&mut app, "second");
        assert!(matches!(
            app.on_key(key(KeyCode::Enter)),
            Some(Command::SendLive { attachments, .. }) if !attachments.is_empty()
        ));
        let first_sent = app.sending_attachments[0].clone();
        let second_sent = app.sending_attachments[1].clone();

        app.on_net(NetEvent::SendUnconfirmed {
            session_id: Some("s-1".to_owned()),
            content: "second".to_owned(),
            attachments: second_sent,
            code: "bad_attachment".to_owned(),
            msg: "rejected".to_owned(),
        });
        app.on_net(NetEvent::AttachmentsAccepted(first_sent));
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });

        assert_eq!(
            app.pending_attachments
                .iter()
                .map(|attachment| attachment.name.as_str())
                .collect::<Vec<_>>(),
            ["second.png"]
        );
    }

    #[test]
    fn the_picker_lists_newest_first_and_switches_sessions() {
        let mut app = App::new();
        app.on_net(NetEvent::Sessions(vec![session("old"), session("new")]));

        normal(&mut app, "s");
        assert_eq!(picker_selected(&app), Some(0));
        assert_eq!(app.picker_session(1).map(|s| s.id.as_str()), Some("new"));
        assert_eq!(app.picker_session(2).map(|s| s.id.as_str()), Some("old"));

        app.on_key(key(KeyCode::Char('j')));
        let fetch = app.on_key(key(KeyCode::Enter));

        assert_eq!(app.picker(), None);
        assert_eq!(app.session_id.as_deref(), Some("new"));
        assert_eq!(
            fetch,
            Some(Command::History {
                session_id: "new".to_owned()
            }),
            "opening a session asks for its transcript"
        );
        assert_eq!(
            app.block_contents(),
            [Block::Note("loading".to_owned())],
            "until the answer lands, the wait is visible"
        );
    }

    fn prose(role: i32, content: &str, partial: bool) -> HistoryMessage {
        HistoryMessage {
            role,
            content: content.to_owned(),
            partial,
            source: 0,
            ..Default::default()
        }
    }

    fn prose_entry(role: i32, content: &str, partial: bool) -> HistoryEntry {
        HistoryEntry {
            entry: Some(history_entry::Entry::Message(prose(role, content, partial))),
            seq: 0,
        }
    }

    fn prose_entry_at(seq: u64, role: i32, content: &str, partial: bool) -> HistoryEntry {
        HistoryEntry {
            seq,
            ..prose_entry(role, content, partial)
        }
    }

    fn call_entry(call_id: &str, name: &str) -> HistoryEntry {
        HistoryEntry {
            entry: Some(history_entry::Entry::ToolCall(HistoryToolCall {
                call_id: call_id.to_owned(),
                name: name.to_owned(),
                arguments_json: String::new(),
            })),
            seq: 0,
        }
    }

    #[test]
    fn a_reopened_tool_turn_matches_the_blocks_a_live_one_leaves() {
        let mut live = App::new();
        typed(&mut live, "hi");
        live.on_key(key(KeyCode::Enter));
        live.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        live.on_net(started("t1", "lookup"));
        live.on_net(ended("t1", ToolOutcome::Ok as i32, "found it"));
        live.on_net(NetEvent::Delta("answer".to_owned()));
        live.on_net(end(false));

        let mut reopened = App::new();
        reopened.session_id = Some("s-1".to_owned());
        reopened.on_net(NetEvent::History {
            session_id: "s-1".to_owned(),
            entries: vec![
                prose_entry(Role::User as i32, "hi", false),
                call_entry("t1", "lookup"),
                HistoryEntry {
                    entry: Some(history_entry::Entry::ToolResult(HistoryToolResult {
                        call_id: "t1".to_owned(),
                        outcome: ToolOutcome::Ok as i32,
                        truncated: false,
                        content: "found it".to_owned(),
                    })),
                    seq: 0,
                },
                prose_entry(Role::Assistant as i32, "answer", false),
            ],
        });

        assert_eq!(reopened.block_contents(), live.block_contents());
        assert!(
            matches!(
                &live.transcript[1].block,
                Block::Tool { content, .. } if content == "found it"
            ),
            "the live path filled the tool result's content"
        );
    }

    #[test]
    fn history_for_a_session_already_left_is_dropped() {
        let mut app = App::new();
        app.session_id = Some("second".to_owned());
        app.set_blocks(vec![Block::Note("loading".to_owned())]);

        app.on_net(NetEvent::History {
            session_id: "first".to_owned(),
            entries: vec![prose_entry(Role::User as i32, "stale", false)],
        });

        assert_eq!(
            app.block_contents(),
            [Block::Note("loading".to_owned())],
            "the transcript we are actually waiting on is untouched"
        );
    }

    #[test]
    fn filter_narrows_the_picker_and_enter_opens_the_narrowed_selection() {
        let mut app = App::new();
        app.on_net(NetEvent::Sessions(vec![
            session_with("keep-a", "alpha topic", ""),
            session_with("skip", "beta topic", ""),
            session_with("keep-b", "", "another alpha mention"),
        ]));
        normal(&mut app, "s");
        assert_eq!(app.on_key(key(KeyCode::Char('/'))), None);
        typed(&mut app, "alpha");

        assert_eq!(
            app.picker_rows()
                .iter()
                .map(|s| s.id.as_str())
                .collect::<Vec<_>>(),
            ["keep-a", "keep-b"],
            "only sessions matching the query remain"
        );

        app.on_key(key(KeyCode::Down));
        app.on_key(key(KeyCode::Down));
        let command = app.on_key(key(KeyCode::Enter));

        assert_eq!(app.picker(), None);
        assert_eq!(app.session_id.as_deref(), Some("keep-b"));
        assert_eq!(
            command,
            Some(Command::History {
                session_id: "keep-b".to_owned()
            }),
            "enter opens the row as numbered in the narrowed list"
        );
    }

    #[test]
    fn filter_esc_restores_the_full_list_and_the_draft() {
        let mut app = App::new();
        app.on_net(NetEvent::Sessions(vec![
            session_with("keep-a", "alpha topic", ""),
            session_with("skip", "beta topic", ""),
        ]));
        app.input = "draft reply".to_owned();
        app.cursor = app.input.len();

        app.on_key(ctrl('p'));
        app.on_key(key(KeyCode::Char('/')));
        typed(&mut app, "alpha");
        assert_eq!(app.picker_rows().len(), 1);

        assert_eq!(app.on_key(key(KeyCode::Esc)), None);

        assert!(
            !app.picker().expect("picker still open").filtering,
            "esc exits filtering, not the picker"
        );
        assert_eq!(app.picker_rows().len(), 2, "the full list is back");
        assert_eq!(app.input, "draft reply", "the stashed draft comes back");
        assert_eq!(app.cursor, app.input.len());
    }

    #[test]
    fn a_model_sourced_session_with_no_dispatched_by_still_hides_as_a_job() {
        // pre-6.34: dispatched_by was never recorded, but source always was
        let mut pre_634_job = job_session("job", "", SessionRole::Executor, "arc");
        pre_634_job.dispatched_by = String::new();
        let mut app = App::new();
        app.on_net(NetEvent::Sessions(vec![session("conv"), pre_634_job]));
        normal(&mut app, "s");

        assert_eq!(
            app.picker_rows()
                .iter()
                .map(|s| s.id.as_str())
                .collect::<Vec<_>>(),
            ["conv"],
            "the recorded source hides it even with no dispatched_by"
        );
    }

    #[test]
    fn ctrl_j_inserts_a_newline_in_insert_mode_and_submit_carries_it() {
        let mut app = App::new();
        typed(&mut app, "line one");
        assert_eq!(app.on_key(ctrl('j')), None);
        typed(&mut app, "line two");

        let command = app.on_key(key(KeyCode::Enter));

        assert_eq!(
            command,
            Some(Command::Send {
                session_id: None,
                content: "line one\nline two".to_owned(),
                attachments: Vec::new(),
            })
        );
    }

    #[test]
    fn opening_a_historical_code_session_shows_a_chat_error() {
        let mut app = normal_app();
        let mut old = code_session("legacy", "ongoing", "arc");
        old.role = arc_core::provider::LEGACY_DIRECT_ROLE;
        app.on_net(NetEvent::Sessions(vec![old]));
        normal(&mut app, "s");
        let row = app
            .picker_rows()
            .iter()
            .position(|s| s.id == "legacy")
            .unwrap()
            + 1;
        app.picker_mut().unwrap().selected = row;
        assert_eq!(app.on_key(key(KeyCode::Enter)), None);
        assert_eq!(app.session_id, None);
        assert!(matches!(
            app.transcript.last().map(|entry| &entry.block),
            Some(Block::Fault { code, msg })
                if code == "historical_session" && msg.contains("Start a new assistant session")
        ));
    }

    #[test]
    fn a_queued_stream_end_decrements_without_touching_the_reply() {
        let mut app = App::new();
        typed(&mut app, "one");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        app.on_net(NetEvent::Delta("still going".to_owned()));

        typed(&mut app, "two");
        let command = app.on_key(key(KeyCode::Enter));
        assert_eq!(
            command,
            Some(Command::SendLive {
                session_id: "s-1".to_owned(),
                content: "two".to_owned(),
                attachments: Vec::new(),
            })
        );

        // the control channel's own accept-then-queued-end handshake for "two"
        app.on_net(NetEvent::Accepted {
            session_id: "s-1".to_owned(),
        });
        let next = app.on_net(queued_end());

        assert_eq!(next, None);
        assert_eq!(
            app.status,
            Status::Streaming,
            "the main turn for \"one\" is still live"
        );
        assert_eq!(
            app.block_contents(),
            [
                Block::You("one".to_owned()),
                Block::Arc {
                    text: "still going".to_owned(),
                    partial: false
                },
                Block::You("two".to_owned()),
            ],
            "the reply-in-progress is untouched"
        );
    }

    #[test]
    fn session_appended_for_the_open_session_refetches_once_per_burst() {
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());

        let first = app.on_net(NetEvent::SessionAppended {
            session_id: "s-1".to_owned(),
        });
        assert_eq!(
            first,
            Some(Command::History {
                session_id: "s-1".to_owned()
            })
        );

        let second = app.on_net(NetEvent::SessionAppended {
            session_id: "s-1".to_owned(),
        });
        assert_eq!(second, None, "a refetch is already in flight");

        let landed = app.on_net(NetEvent::History {
            session_id: "s-1".to_owned(),
            entries: vec![],
        });
        assert_eq!(landed, None);

        let third = app.on_net(NetEvent::SessionAppended {
            session_id: "s-1".to_owned(),
        });
        assert_eq!(
            third,
            Some(Command::History {
                session_id: "s-1".to_owned()
            }),
            "the history landed, so the next push refetches again"
        );
    }

    #[test]
    fn session_appended_for_the_open_session_is_ignored_while_our_turn_streams() {
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());
        app.status = Status::Streaming;

        let command = app.on_net(NetEvent::SessionAppended {
            session_id: "s-1".to_owned(),
        });
        assert_eq!(
            command, None,
            "a push for our own in-flight turn is redundant"
        );
    }

    #[test]
    fn editing_moves_by_chars_not_bytes() {
        let mut app = App::new();
        typed(&mut app, "héllo");
        for _ in 0..3 {
            app.on_key(key(KeyCode::Left));
        }
        app.on_key(key(KeyCode::Backspace));
        assert_eq!(app.input, "hllo", "backspace removed the two-byte é");
    }

    #[test]
    fn draft_word_edits_keep_the_next_word_and_the_next_line() {
        for (draft, keys, expected, cursor) in [
            ("one   two", "cwX", "X   two", 1),
            ("one   two", "dw", "two", 0),
            ("  one", "cwX", "Xone", 1),
            ("  one", "dw", "one", 0),
            ("part_name::new", "cwX", "X::new", 1),
            ("part_name::new", "wdw", "part_namenew", 9),
            ("one two", "lcwX", "oX two", 2),
            ("one two", "ldw", "otwo", 1),
            ("one two\n  three", "wdw", "one \n  three", 3),
            ("one two\n  three", "wcwX", "one X\n  three", 5),
            ("one\n  two", "dw", "\n  two", 0),
            ("café\u{2003}last", "wbdw", "last", 0),
            ("e\u{301}té est", "dw", "est", 0),
            ("one two", "lciwX", "X two", 1),
            ("one two", "wldaw", "one", 2),
            ("one two", "wdb", "two", 0),
            ("one.two three", "dW", "three", 0),
            ("one.two three", "cWX", "X three", 1),
            ("one two", "de", " two", 0),
            ("one two", "edw", "ontwo", 2),
            ("alpha::beta", "wdiw", "alphabeta", 5),
            ("word", "gw", "word", 0),
            ("café au", "dw", "au", 0),
            ("one", "dw", "", 0),
            ("", "cwX", "X", 1),
        ] {
            let mut app = App::new();
            app.on_paste(draft);
            app.on_key(key(KeyCode::Esc));
            app.cursor = 0;
            typed(&mut app, keys);
            assert_eq!(app.input, expected, "{draft:?} + {keys}");
            assert_eq!(app.cursor, cursor, "{draft:?} + {keys}");
            assert_eq!(app.mode == Mode::Insert, keys.ends_with('X'));
            assert!(app.pending.is_empty());
        }
    }

    #[test]
    fn draft_line_edits_preserve_neighboring_lines() {
        for (keys, expected) in [
            ("dd", "first\nlast"),
            ("ccZ", "first\n  Z\nlast"),
            ("SZ", "first\n  Z\nlast"),
            ("D", "first\n  a\nlast"),
            ("d$", "first\n  a\nlast"),
            ("CZ", "first\n  aZ\nlast"),
            ("c0Z", "first\nZéz\nlast"),
            ("X", "first\n  éz\nlast"),
            ("0hx", "first\n aéz\nlast"),
            ("$lx", "first\n  aé\nlast"),
            ("^x", "first\n  éz\nlast"),
            ("IZ", "first\n  Zaéz\nlast"),
            ("AZ", "first\n  aézZ\nlast"),
            ("oZ", "first\n  aéz\n  Z\nlast"),
            ("OZ", "first\n  Z\n  aéz\nlast"),
        ] {
            let mut app = normal_app();
            app.input = "first\n  aéz\nlast".to_owned();
            app.cursor = app.input.find('é').unwrap();
            typed(&mut app, keys);
            assert_eq!(app.input, expected, "{keys}");
            assert!(app.input.is_char_boundary(app.cursor));
        }
    }

    #[test]
    fn arrows_move_between_draft_lines_while_j_and_k_scroll_the_transcript() {
        let mut app = App::new();
        app.on_paste("first\nécho\nend");
        app.on_key(key(KeyCode::Up));
        assert_eq!(&app.input[app.cursor..], "o\nend");
        app.on_key(key(KeyCode::Esc));
        typed(&mut app, "k");
        assert_eq!(app.scroll_back, 1);
        typed(&mut app, "j");
        assert_eq!(app.scroll_back, 0);
        assert_eq!(&app.input[app.cursor..], "ho\nend");
        typed(&mut app, "dd");
        assert_eq!(app.input, "first\nend");
        app.on_key(key(KeyCode::Up));
        assert_eq!(app.cursor, 0);
        app.on_key(key(KeyCode::Down));
        assert_eq!(app.cursor, "first\n".len());
    }

    #[test]
    fn draft_edits_on_empty_and_last_lines_do_not_join_them_by_accident() {
        let mut app = App::new();
        app.on_paste("one\n\ntwo");
        normal(&mut app, "dd");
        assert_eq!(app.input, "one\n");
        typed(&mut app, "hlxX");
        assert_eq!(app.input, "one\n");
        typed(&mut app, "i");
        app.on_key(key(KeyCode::Esc));
        assert_eq!(app.cursor, 4);
        typed(&mut app, "dd");
        assert_eq!(app.input, "one");
        typed(&mut app, "dd");
        assert_eq!(app.input, "");
        assert_eq!(app.cursor, 0);
    }

    fn conversation() -> App {
        let mut app = App::new();
        app.push_block(Block::You("first question".to_owned()));
        app.push_block(Block::Arc {
            text: "first answer".to_owned(),
            partial: false,
        });
        app.push_block(Block::Tool {
            call_id: "t1".to_owned(),
            name: "bash".to_owned(),
            args: "ls".to_owned(),
            outcome: Some("ok"),
            content: "total 0".to_owned(),
            open: false,
        });
        app.push_block(Block::You("second question".to_owned()));
        app.push_block(Block::Arc {
            text: "second answer".to_owned(),
            partial: false,
        });
        app.on_key(key(KeyCode::Esc));
        app
    }

    #[test]
    fn visual_starts_in_the_viewport_and_extends_in_both_directions() {
        let mut app = conversation();
        app.visible_blocks = vec![1, 2];
        app.scroll_back = 5;
        app.on_key(key(KeyCode::Char('V')));
        assert_eq!(app.visual_range(), Some((1, 1)));
        typed(&mut app, "jj");
        assert_eq!(app.visual_range(), Some((1, 3)));
        typed(&mut app, "kkk");
        assert_eq!(app.visual_range(), Some((0, 1)));
        typed(&mut app, "G");
        assert_eq!(app.visual_range(), Some((1, 4)));
        typed(&mut app, "gg");
        assert_eq!(app.visual_range(), Some((0, 1)));
        assert_eq!(
            app.on_key(key(KeyCode::Char('y'))),
            Some(Command::Yank(
                "you: first question\n\narc: first answer".into()
            ))
        );
    }

    #[test]
    fn visual_switches_between_a_single_message_and_a_range() {
        let mut app = conversation();
        app.visible_blocks = vec![3, 4];
        typed(&mut app, "v");
        assert_eq!(
            app.visual_range(),
            Some((4, 4)),
            "do not jump to an offscreen tool"
        );
        typed(&mut app, "kVj");
        assert_eq!(app.visual_range(), Some((3, 4)));
        typed(&mut app, "v");
        assert_eq!(app.visual_range(), Some((4, 4)));
        typed(&mut app, "v");
        assert_eq!(app.mode, Mode::Normal);
    }

    #[test]
    fn visual_starts_on_the_reply_but_o_still_opens_its_steps() {
        let mut app = conversation();
        app.transcript.remove(3);
        app.visible_blocks = vec![0, 1, 2, 3];
        typed(&mut app, "v");
        assert_eq!(
            app.on_key(key(KeyCode::Char('y'))),
            Some(Command::Yank("arc: second answer".into()))
        );
        typed(&mut app, "vo");
        assert_eq!(app.visual_range(), Some((2, 2)));
        assert_eq!(app.transcript[2].block.details(), Some(true));
    }

    #[test]
    fn visual_can_select_during_a_turn_without_cancelling_it() {
        let mut app = conversation();
        app.status = Status::Streaming;
        typed(&mut app, "Vk");
        assert_eq!(app.visual_range(), Some((3, 4)));
        assert_eq!(app.on_key(key(KeyCode::Esc)), None);
        assert_eq!(app.mode, Mode::Normal);
        assert_eq!(app.status, Status::Streaming);
    }

    #[test]
    fn visual_can_start_from_a_search_match() {
        let mut app = conversation();
        search(&mut app, "first answer");
        typed(&mut app, "Vj");
        assert_eq!(app.visual_range(), Some((1, 2)));
        assert_eq!(app.search_block(), None);
    }

    #[test]
    fn v_k_y_yanks_the_last_two_blocks() {
        let mut app = conversation();

        app.on_key(key(KeyCode::Char('V')));
        app.on_key(key(KeyCode::Char('k')));
        let command = app.on_key(key(KeyCode::Char('y')));

        assert_eq!(
            command,
            Some(Command::Yank(
                "you: second question\n\narc: second answer".to_owned()
            ))
        );
    }

    #[test]
    fn shift_y_yanks_the_whole_conversation_skipping_tools() {
        let mut app = conversation();

        let command = app.on_key(key(KeyCode::Char('Y')));

        assert_eq!(
            command,
            Some(Command::Yank(
                "you: first question\n\narc: first answer\n\nyou: second question\n\narc: second answer"
                    .to_owned()
            ))
        );
        assert_eq!(app.mode, Mode::Normal, "Y never enters visual mode");
    }

    #[test]
    fn a_history_rebuild_while_in_visual_exits_it() {
        let mut app = conversation();
        app.session_id = Some("s-1".to_owned());
        app.on_key(key(KeyCode::Char('V')));
        assert_eq!(app.mode, Mode::Visual);

        app.on_net(NetEvent::History {
            session_id: "s-1".to_owned(),
            entries: vec![prose_entry(Role::User as i32, "fresh", false)],
        });

        assert_eq!(app.mode, Mode::Normal);
    }

    #[test]
    fn an_append_only_rebuild_keeps_visual_mode() {
        let mut app = conversation();
        app.session_id = Some("s-1".to_owned());
        let base = vec![
            prose_entry(Role::User as i32, "hi", false),
            prose_entry(Role::Assistant as i32, "hello", false),
        ];
        app.on_net(NetEvent::History {
            session_id: "s-1".to_owned(),
            entries: base.clone(),
        });
        app.on_key(key(KeyCode::Char('V')));
        assert_eq!(app.mode, Mode::Visual);

        let mut grown = base;
        grown.push(prose_entry(Role::User as i32, "one more", false));
        app.on_net(NetEvent::History {
            session_id: "s-1".to_owned(),
            entries: grown,
        });

        assert_eq!(
            app.mode,
            Mode::Visual,
            "an append-only rebuild keeps the selection"
        );
    }

    fn search(app: &mut App, query: &str) {
        app.on_key(key(KeyCode::Esc));
        assert_eq!(app.on_key(key(KeyCode::Char('/'))), None);
        typed(app, query);
        assert_eq!(app.on_key(key(KeyCode::Enter)), None);
    }

    fn normal_app() -> App {
        let mut app = App::new();
        app.on_key(key(KeyCode::Esc));
        app
    }

    #[test]
    fn slash_opens_the_search_prompt_and_esc_restores_the_draft() {
        let mut app = conversation();
        normal(&mut app, "i");
        typed(&mut app, "a draft");
        app.on_key(key(KeyCode::Esc));

        app.on_key(key(KeyCode::Char('/')));
        assert!(app.searching, "the prompt owns the input line");
        assert_eq!(app.input, "", "the draft is stashed");
        assert_eq!(app.cursor, 0, "the query starts empty");
        assert!(app.search.is_none(), "only a confirm starts a search");

        typed(&mut app, "needle");
        assert_eq!(app.input, "needle", "typing edits the query");

        app.on_key(key(KeyCode::Esc));
        assert!(!app.searching);
        assert_eq!(app.input, "a draft", "the draft is restored");
        assert_eq!(app.cursor, "a draft".len());
        assert!(app.search.is_none());
    }

    #[test]
    fn n_and_n_walk_older_and_newer_and_stop_at_the_ends() {
        let mut app = normal_app();
        for i in 0..3 {
            app.push_block(Block::You(format!("needle {i}")));
        }
        search(&mut app, "needle");
        assert_eq!(app.search_block(), Some(2), "1 is the newest");

        app.on_key(key(KeyCode::Char('n')));
        assert_eq!(app.search_block(), Some(1));
        assert_eq!(app.yank_note.as_deref(), Some("match 2/3"));
        app.on_key(key(KeyCode::Char('n')));
        assert_eq!(app.search_block(), Some(0), "the oldest block");
        assert_eq!(app.yank_note.as_deref(), Some("match 3/3"));
        app.on_key(key(KeyCode::Char('n')));
        assert_eq!(app.search_block(), Some(0), "the oldest stops the walk");

        app.on_key(key(KeyCode::Char('N')));
        assert_eq!(app.search_block(), Some(1));
        assert_eq!(app.yank_note.as_deref(), Some("match 2/3"));
        app.on_key(key(KeyCode::Char('N')));
        assert_eq!(app.search_block(), Some(2));
        assert_eq!(app.yank_note.as_deref(), Some("match 1/3"));
        app.on_key(key(KeyCode::Char('N')));
        assert_eq!(app.search_block(), Some(2), "the newest stops the walk");
    }

    #[test]
    fn ctrl_n_steps_matches_live_while_the_prompt_is_open() {
        let mut app = conversation();
        normal(&mut app, "/");
        typed(&mut app, "question");

        app.on_key(ctrl('n'));
        assert!(app.searching, "the prompt stays open");
        assert_eq!(
            app.transcript[app.search_block().unwrap()].block,
            Block::You("second question".into()),
            "first press lands on the newest match"
        );
        assert_eq!(app.yank_note.as_deref(), Some("match 1/2"));

        app.on_key(ctrl('n'));
        assert_eq!(app.search_block(), Some(0));
        assert_eq!(app.yank_note.as_deref(), Some("match 2/2"));
        app.on_key(ctrl('p'));
        assert_eq!(app.yank_note.as_deref(), Some("match 1/2"));

        let command = app.on_key(key(KeyCode::Enter));
        assert_eq!(command, None);
        assert!(!app.searching);
        assert_eq!(
            app.yank_note.as_deref(),
            Some("match 1/2"),
            "enter keeps the stepped position"
        );
    }

    #[test]
    fn esc_while_streaming_emits_cancel_turn_for_the_open_session() {
        let mut app = App::new();
        app.mode = Mode::Normal;
        app.session_id = Some("s-live".to_owned());
        app.status = Status::Streaming;

        let command = app.on_key(key(KeyCode::Esc));

        assert_eq!(
            command,
            Some(Command::CancelTurn {
                session_id: "s-live".to_owned()
            })
        );
    }

    #[test]
    fn colon_compact_emits_compact_session_for_the_open_session() {
        let mut app = App::new();
        app.session_id = Some("s-open".to_owned());
        normal(&mut app, ":compact focus");
        let command = app.on_key(key(KeyCode::Enter));

        assert_eq!(
            command,
            Some(Command::CompactSession {
                instructions: "focus".into(),
                session_id: "s-open".to_owned()
            })
        );
        assert_eq!(app.last_error, None, ":compact is a command, not E492");
    }

    #[test]
    fn a_compacted_ack_notes_it_and_refetches_history() {
        let mut app = App::new();
        app.session_id = Some("s-open".to_owned());

        let command = app.on_net(NetEvent::Compacted {
            session_id: "s-open".to_owned(),
        });

        assert_eq!(app.yank_note.as_deref(), Some("compacted"));
        assert_eq!(
            command,
            Some(Command::History {
                session_id: "s-open".to_owned()
            })
        );
    }

    #[test]
    fn an_append_only_history_rebuild_keeps_the_search() {
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());
        let entries = vec![prose_entry(Role::User as i32, "find the needle", false)];
        app.on_net(NetEvent::History {
            session_id: "s-1".to_owned(),
            entries: entries.clone(),
        });
        search(&mut app, "needle");
        assert!(app.search.is_some());
        let block = app.search_block();

        let mut appended = entries;
        appended.push(prose_entry(
            Role::Assistant as i32,
            "no needle in here",
            false,
        ));
        app.on_net(NetEvent::History {
            session_id: "s-1".to_owned(),
            entries: appended,
        });
        assert!(
            app.search.is_some(),
            "the old transcript is a prefix of the new one"
        );
        assert_eq!(app.search_block(), block, "the same block stays selected");
    }

    #[test]
    fn a_changed_prefix_history_rebuild_drops_the_search() {
        let mut app = App::new();
        app.session_id = Some("s-1".to_owned());
        let entries = vec![prose_entry(Role::User as i32, "find the needle", false)];
        app.on_net(NetEvent::History {
            session_id: "s-1".to_owned(),
            entries,
        });
        search(&mut app, "needle");
        assert!(app.search.is_some());

        let rewritten = vec![prose_entry(
            Role::User as i32,
            "edited: find the needle",
            false,
        )];
        app.on_net(NetEvent::History {
            session_id: "s-1".to_owned(),
            entries: rewritten,
        });
        assert!(app.search.is_none(), "a changed prefix drops it");
    }
}
