mod mouse;

use std::ops::Range;
use std::time::Instant;

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::symbols::border;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block as Panel, Borders, Clear, Paragraph};

use crate::app::{App, Block, Command, Entry, Mode, Overlay, Status, foldable, format_tokens};
use crate::{activity, markdown, theme};

const MARGIN: u16 = 2;

const GUTTER: usize = 4;
const INLINE_WIDTH: usize = 56 - 2 * MARGIN as usize;

const GAP: u16 = 1;

const WORDMARK: [&str; 4] = [
    r"  __ _ _ __ ___ ",
    r" / _` | '__/ __|",
    r"| (_| | | | (__ ",
    r" \__,_|_|  \___|",
];

const TAGLINE: &str = "autonomous robotic core";

const MASTHEAD_FLOOR: u16 = 12;

#[derive(Default)]
pub struct View {
    drag: Option<mouse::Drag>,
    area: Rect,
    rows: Vec<Line<'static>>,
    total: usize,
    groups: Vec<(u16, usize)>,
    copies: Vec<(u16, String)>,
    live_row: Option<usize>,
}

impl View {
    pub fn animating(&self) -> bool {
        self.live_row.is_some()
    }

    pub fn click(&self, app: &mut App, x: u16, y: u16) -> Option<Command> {
        if !matches!(app.mode, Mode::Insert | Mode::Normal | Mode::Visual)
            || app.overlay != Overlay::None
        {
            return None;
        }
        let edge = self.area.right();
        if (edge.saturating_sub(4)..edge).contains(&x)
            && let Some((_, text)) = self.copies.iter().find(|(row, _)| *row == y)
        {
            app.yank_note = Some("copied code".into());
            return Some(Command::Yank(text.clone()));
        }
        if let Some(index) = self.group_at(x, y) {
            app.toggle_group(index);
            app.restore_anchor = true;
        }
        None
    }

    fn group_at(&self, x: u16, y: u16) -> Option<usize> {
        if x < self.area.x || x >= self.area.right() {
            return None;
        }
        self.groups
            .iter()
            .find_map(|&(row, index)| (row == y).then_some(index))
    }
}

pub fn draw(frame: &mut Frame, app: &mut App, view: &mut View, tick: bool) {
    let input_height = input_height(app, frame.area());
    let [transcript, gap, rule, input] = Layout::vertical([
        Constraint::Fill(1),
        Constraint::Length(GAP),
        Constraint::Length(1),
        Constraint::Length(input_height),
    ])
    .areas(frame.area());

    let welcome = inset(transcript.union(gap));
    if app.session_id.is_none()
        && app.transcript.is_empty()
        && welcome.height >= MASTHEAD_FLOOR
        && usize::from(welcome.width) >= TAGLINE.len()
    {
        *view = View::default();
        if app.overlay == Overlay::None {
            draw_masthead(frame, welcome, app);
        }
    } else {
        let [heading, body] =
            Layout::vertical([Constraint::Length(3), Constraint::Fill(1)]).areas(transcript);
        draw_session_heading(frame, inset(heading), app);
        let area = inset(body);
        // Clock ticks and mouse drags can reuse the last layout.
        if !tick || view.area != area {
            layout_viewport(view, area, app);
        }
        if let (Some(row), Some(live)) = (view.live_row, &mut app.activity) {
            let style = view.rows[row].style;
            view.rows[row] = live_line(
                live,
                &app.transcript,
                usize::from(area.width),
                Instant::now(),
            )
            .style(style);
            if !live.running() {
                view.live_row = None;
            }
        }
        frame.render_widget(Paragraph::new(view.rows.clone()), area);
        draw_scrollbar(
            frame,
            area,
            view.total,
            usize::from(area.height),
            app.scroll_back,
        );
    }
    draw_rule(frame, inset(rule), app);
    draw_input(frame, inset(input), app);
    match &app.overlay {
        Overlay::Picker(picker) => draw_picker(frame, frame.area(), app, picker),
        Overlay::Models(models) => draw_models(frame, frame.area(), models),
        Overlay::Help { .. } => draw_help(frame, app, frame.area()),
        Overlay::SessionStatus => draw_status(frame, frame.area(), app),
        Overlay::None => {}
    }
    view.draw_drag(frame, app);
}

fn inset(area: Rect) -> Rect {
    Rect {
        x: area.x + MARGIN,
        width: area.width.saturating_sub(2 * MARGIN),
        ..area
    }
}

fn layout_viewport(view: &mut View, area: Rect, app: &mut App) {
    let height = area.height as usize;
    let mut copies = Vec::new();
    let (lines, bounds) = transcript_layout(app, area.width as usize, &mut copies);
    let max_back = lines.len().saturating_sub(height);
    app.scroll_back = app.scroll_back.min(max_back);
    if std::mem::take(&mut app.restore_anchor) {
        if let Some((block, offset)) = app.viewport_anchor {
            if let Some(&(from, to)) = bounds.get(block) {
                let start = from.saturating_add_signed(offset).min(to.saturating_sub(1));
                app.scroll_back = lines.len().saturating_sub(start + height).min(max_back);
            }
        }
    }

    let selected = focus_selection(app, &bounds, height, max_back);

    let end = lines.len() - app.scroll_back;
    let start = end.saturating_sub(height);
    app.visible_blocks = bounds
        .iter()
        .enumerate()
        .filter(|(_, (from, to))| *to > start && *from < end)
        .map(|(index, _)| index)
        .collect();
    // A negative offset preserves the blank line before the first visible block.
    app.viewport_anchor = app.visible_blocks.first().and_then(|&index| {
        let offset = isize::try_from(start).ok()? - isize::try_from(bounds[index].0).ok()?;
        Some((index, offset))
    });
    // pad the top so a short transcript still sits on the bottom
    let mut visible: Vec<Line> = vec![Line::default(); height.saturating_sub(end - start)];
    visible.extend((start..end).map(|i| {
        if selected.contains(&i) {
            lines[i]
                .clone()
                .patch_style(Style::new().add_modifier(Modifier::REVERSED))
        } else {
            lines[i].clone()
        }
    }));
    view.rows = visible;
    view.area = area;
    view.total = lines.len();
    view.copies = copies
        .into_iter()
        .filter(|(row, _)| (start..end).contains(row))
        .map(|(row, code)| (area.bottom() - u16::try_from(end - row).unwrap(), code))
        .collect();
    view.groups.clear();
    view.live_row = None;
    for &i in &app.visible_blocks {
        if !foldable(&app.transcript[i].block) || (i > 0 && bounds[i - 1] == bounds[i]) {
            continue;
        }
        let stacked = usize::from(area.width) < INLINE_WIDTH && starts_arc(&app.transcript, i);
        let from = bounds[i].0 + usize::from(stacked);
        if !(start..end).contains(&from) {
            continue;
        }
        let row = height - (end - from);
        view.groups
            .push((area.y + u16::try_from(row).unwrap_or_default(), i));
        if app.activity.as_ref().is_some_and(|live| live.first == i) {
            view.live_row = Some(row);
        }
    }
}

fn focus_selection(
    app: &mut App,
    bounds: &[(usize, usize)],
    height: usize,
    max_back: usize,
) -> Range<usize> {
    let Some(cursor) = app.visual_boundary().or_else(|| app.search_block()) else {
        return 0..0;
    };
    let (lo, hi) = app.visual_range().unwrap_or((cursor, cursor));
    let selected = bounds[lo].0..bounds[hi].1;
    if app.details_held_focus != Some(cursor) {
        // Keep both ends visible when possible, otherwise follow the moving end.
        let (from, to) = if selected.len() <= height {
            (selected.start, selected.end)
        } else {
            bounds[cursor]
        };
        let top = (max_back - app.scroll_back)
            .max(to.saturating_sub(height))
            .min(from);
        app.scroll_back = max_back.saturating_sub(top);
    }
    selected
}

fn draw_scrollbar(frame: &mut Frame, area: Rect, total: usize, height: usize, scroll_back: usize) {
    if total <= height || height == 0 {
        return;
    }

    let thumb = ((height * height) / total).max(1);
    let travel = height - thumb;
    let from_top = total - height - scroll_back.min(total - height);
    let top = (from_top * travel) / (total - height);

    let x = area.x + area.width;
    for row in 0..thumb {
        let y = area.y + u16::try_from(top + row).unwrap_or(u16::MAX);
        if y < area.y + area.height {
            frame.render_widget(Line::styled("|", theme::DIM), Rect::new(x, y, 1, 1));
        }
    }
}

fn starts_arc(entries: &[Entry], i: usize) -> bool {
    i == 0
        || !matches!(
            entries[i - 1].block,
            Block::Arc { .. } | Block::Tool { .. } | Block::Thought { .. }
        )
}

// rendered lines, plus each block's (start, end) line range
fn transcript_layout(
    app: &App,
    width: usize,
    copies: &mut Vec<(usize, String)>,
) -> (Vec<Line<'static>>, Vec<(usize, usize)>) {
    let mut out = Vec::new();
    let mut bounds = Vec::with_capacity(app.transcript.len());
    let last = app.transcript.len().saturating_sub(1);
    for group in app.transcript.chunk_by(crate::app::same_group) {
        let i = bounds.len();
        if !out.is_empty() {
            out.push(Line::default());
        }
        let block_start = out.len();
        match &group[0].block {
            block @ (Block::You(_) | Block::System(_) | Block::Arc { .. }) => {
                prose(
                    &mut out,
                    block,
                    width,
                    i == last && app.status == Status::Streaming,
                    starts_arc(&app.transcript, i),
                    matches!(app.mode, Mode::Insert | Mode::Normal | Mode::Visual)
                        && app.overlay == Overlay::None,
                    copies,
                );
            }
            Block::Fault { code, msg } => {
                out.push(Line::styled(format!("! {code}"), theme::ERROR));
                push_wrapped(&mut out, msg, width, theme::DIM);
            }
            Block::Note(text) => {
                out.push(Line::styled(format!("-- {text} --"), theme::CUT));
            }
            Block::Thought { open, .. } | Block::Tool { open, .. } => {
                let speaker = starts_arc(&app.transcript, i);
                if speaker && width < INLINE_WIDTH {
                    out.push(Line::styled("arc", theme::ACCENT));
                }
                let header = out.len();
                if app.activity.as_ref().is_some_and(|live| live.first == i) {
                    out.push(Line::default());
                } else {
                    out.push(settled_line(group, *open, width, speaker));
                }
                if *open {
                    let inset = if width >= INLINE_WIDTH { GUTTER + 2 } else { 0 };
                    for entry in group {
                        details(&mut out, &entry.block, width - inset);
                    }
                    for line in &mut out[header + 1..] {
                        line.spans.insert(0, Span::raw(" ".repeat(inset)));
                    }
                }
            }
            Block::Sources(sources) => {
                for (at, (title, uri)) in sources.iter().enumerate() {
                    let line = if title == uri {
                        format!("{}. {uri}", at + 1)
                    } else {
                        format!("{}. {title} ({uri})", at + 1)
                    };
                    out.push(Line::styled(elide(&line, width), theme::DIM));
                }
            }
            Block::StepCapped => {
                out.push(Line::styled(
                    "stopped at the step cap — say continue to keep going",
                    theme::DIM,
                ));
            }
        }
        bounds.resize(i + group.len(), (block_start, out.len()));
    }
    (out, bounds)
}

fn prose(
    out: &mut Vec<Line<'static>>,
    block: &Block,
    width: usize,
    streaming: bool,
    starts: bool,
    can_copy: bool,
    copies: &mut Vec<(usize, String)>,
) {
    let inline = width >= INLINE_WIDTH && !matches!(block, Block::System(_));
    let width = if inline { width - GUTTER - 2 } else { width };
    let first = out.len();
    let (speaker, style) = match block {
        Block::You(text) => {
            push_wrapped(out, text, width, theme::STRONG);
            ("you", theme::DIM.remove_modifier(Modifier::BOLD))
        }
        Block::System(text) => {
            push_wrapped(out, text, width, theme::DIM);
            ("system", theme::DIM)
        }
        Block::Arc { text, partial } => {
            let rendered = markdown::render(text, width, can_copy);
            let offset = first + usize::from(!inline && starts);
            copies.extend(
                rendered
                    .copies
                    .into_iter()
                    .map(|(row, source)| (offset + row, source)),
            );
            out.extend(rendered.rows);
            if streaming {
                if first == out.len() || out.last().is_some_and(|line| line.width() >= width) {
                    out.push(Line::default());
                }
                if let Some(last) = out.last_mut() {
                    last.push_span("_");
                }
            }
            if *partial {
                out.push(Line::styled("-- cut --", theme::CUT));
            }
            (if starts { "arc" } else { "" }, theme::ACCENT)
        }
        _ => unreachable!(),
    };
    if !inline {
        if !speaker.is_empty() {
            out.insert(first, Line::styled(speaker, style));
        }
        return;
    }
    if first == out.len() {
        out.push(Line::default());
    }
    for (i, line) in out[first..].iter_mut().enumerate() {
        let label = if i == 0 { speaker } else { "" };
        line.spans
            .insert(0, Span::styled(format!("{label:>GUTTER$}  "), style));
    }
}

fn activity_line(
    marker: Span<'static>,
    label: &str,
    issues: &str,
    suffix: &str,
    width: usize,
    speaker: bool,
) -> Line<'static> {
    let mut line = Line::default();
    if width >= INLINE_WIDTH {
        let name = if speaker { "arc" } else { "" };
        line.push_span(Span::styled(format!("{name:>GUTTER$}  "), theme::ACCENT));
    }
    line.push_span(marker);
    line.push_span(" ");
    let mut room = width.saturating_sub(line.width());
    let sep = if !issues.is_empty() && !label.is_empty() {
        " · "
    } else {
        ""
    };
    room = room.saturating_sub(issues.chars().count() + sep.chars().count());
    let trailing = !suffix.is_empty() && room >= 16 + suffix.len();
    if trailing {
        room -= suffix.len() + 2;
    }
    let label = label.replace(['\r', '\n', '\t'], " ");
    line.push_span(Span::styled(elide(&label, room), theme::DIM));
    if !issues.is_empty() {
        line.push_span(Span::styled(format!("{sep}{issues}"), theme::ERROR));
    }
    if trailing {
        line.push_span(" ".repeat(width.saturating_sub(line.width() + suffix.len())));
        line.push_span(Span::styled(suffix.to_owned(), theme::DIM));
    }
    line
}

fn live_line(
    live: &mut activity::Live,
    transcript: &[Entry],
    width: usize,
    now: Instant,
) -> Line<'static> {
    const FRAMES: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
    let group = &transcript[live.first..];
    let index = now.duration_since(live.started).subsec_millis() / 100;
    let label = live.label(group, now).to_owned();
    let marker = match (group[0].block.details(), live.running()) {
        (Some(true), _) => Span::styled("▾", theme::DIM),
        (_, false) => Span::styled("▸", theme::DIM),
        (_, true) => Span::styled(FRAMES[usize::try_from(index).unwrap()], theme::ACCENT),
    };
    let steps = group
        .iter()
        .filter(|e| matches!(e.block, Block::Tool { .. }))
        .count();
    let failed = group
        .iter()
        .filter(|e| {
            matches!(
                e.block,
                Block::Tool {
                    outcome: Some("error"),
                    ..
                }
            )
        })
        .count();
    let suffix = if steps > 1 {
        format!("{steps} steps")
    } else {
        String::new()
    };
    let last_failed = !live.running()
        && matches!(
            group.last().map(|e| &e.block),
            Some(Block::Tool {
                outcome: Some("error"),
                ..
            })
        );
    let issues = if failed > usize::from(last_failed) {
        format!("{failed} failed")
    } else {
        String::new()
    };
    let speaker = starts_arc(transcript, live.first);
    activity_line(marker, &label, &issues, &suffix, width, speaker)
}

fn settled_line(group: &[Entry], open: bool, width: usize, speaker: bool) -> Line<'static> {
    let (label, issues) = activity::summary(group);
    let marker = Span::styled(if open { "▾" } else { "▸" }, theme::DIM);
    activity_line(marker, &label, &issues, "", width, speaker)
}

fn details(out: &mut Vec<Line<'static>>, block: &Block, width: usize) {
    match block {
        Block::Thought { text, done, .. } => {
            let label = if *done { "Thought" } else { "Thinking" };
            out.push(Line::styled(label, theme::DIM));
            push_wrapped(out, text, width, theme::DIM);
        }
        Block::Tool {
            name,
            args,
            outcome,
            content,
            ..
        } => {
            let mut heading = name.clone();
            if matches!(name.as_str(), "web_search" | "google_search") {
                heading.push(' ');
                heading.push_str(&crate::app::tool_activity(args, content));
            }
            out.push(Line::styled(elide(&heading, width), theme::DIM));
            push_tool_input(out, name, args, width);
            if let Some(state) = outcome {
                let (status, output) = tool_completion(name, state, content);
                out.push(Line::styled("Output", theme::DIM));
                push_literal(out, output, width);
                let style = if *state == "error" {
                    theme::ERROR
                } else {
                    theme::DIM
                };
                out.push(Line::styled(format!("Status: {status}"), style));
            }
        }
        _ => {}
    }
}

fn push_wrapped(out: &mut Vec<Line<'static>>, text: &str, width: usize, style: Style) {
    let options = textwrap::Options::new(width.max(2));
    for paragraph in text.split('\n') {
        if paragraph.is_empty() {
            out.push(Line::default());
            continue;
        }
        for line in textwrap::wrap(paragraph, options.clone()) {
            out.push(Line::styled(line.into_owned(), style));
        }
    }
}

fn push_tool_input(out: &mut Vec<Line<'static>>, name: &str, args: &str, width: usize) {
    match serde_json::from_str::<serde_json::Value>(args) {
        Ok(serde_json::Value::Object(mut fields)) => {
            if name == "bash" {
                if let Some(serde_json::Value::String(command)) = fields.get("command") {
                    out.push(Line::styled("Command", theme::DIM));
                    push_literal(out, command, width);
                    fields.remove("command");
                }
            }
            if !fields.is_empty() {
                out.push(Line::styled("Input", theme::DIM));
                for (key, value) in fields {
                    push_literal(out, &format!("{key}:"), width);
                    push_input_value(out, &value, width);
                }
            }
        }
        Ok(value) => {
            out.push(Line::styled("Input", theme::DIM));
            push_input_value(out, &value, width);
        }
        Err(_) => {
            out.push(Line::styled("Input", theme::DIM));
            push_literal(out, args, width);
        }
    }
}

fn push_input_value(out: &mut Vec<Line<'static>>, value: &serde_json::Value, width: usize) {
    if let Some(text) = value.as_str() {
        push_literal(out, text, width);
    } else {
        push_literal(
            out,
            &serde_json::to_string_pretty(value).unwrap_or_default(),
            width,
        );
    }
}

// Bash errors prefix retained output with their exit status.
fn tool_completion<'a>(name: &str, outcome: &str, content: &'a str) -> (String, &'a str) {
    if name == "bash" {
        if outcome == "ok" {
            return ("exit 0".to_owned(), content);
        }
        if outcome == "error" {
            let (first, rest) = content.split_once('\n').unwrap_or((content, ""));
            if first
                .strip_prefix("exit ")
                .is_some_and(|code| code == "signal" || code.parse::<i32>().is_ok())
            {
                return (first.to_owned(), rest);
            }
        }
    }
    (outcome.to_owned(), content)
}

fn push_literal(out: &mut Vec<Line<'static>>, text: &str, width: usize) {
    let width = width.max(2);
    for source in text.split('\n') {
        let mut row = String::new();
        let mut column = 0;
        let mut source_column = 0;
        for c in source.chars() {
            let (c, count) = if c == '\t' {
                (' ', 8 - source_column % 8)
            } else {
                (c, 1)
            };
            let cell_width = textwrap::core::display_width(c.encode_utf8(&mut [0; 4]));
            source_column += cell_width * count;
            for _ in 0..count {
                if column + cell_width > width {
                    out.push(Line::styled(std::mem::take(&mut row), theme::PLAIN));
                    column = 0;
                }
                row.push(c);
                column += cell_width;
            }
        }
        out.push(Line::styled(row, theme::PLAIN));
    }
}

fn draw_session_heading(frame: &mut Frame, area: Rect, app: &App) {
    let session = app
        .session_id
        .as_ref()
        .and_then(|id| app.sessions.iter().find(|s| &s.id == id));
    let title = session
        .filter(|s| !s.title.is_empty())
        .map(|s| s.title.as_str())
        .or_else(|| {
            app.transcript.iter().find_map(|entry| match &entry.block {
                Block::You(text) => text.lines().next(),
                _ => None,
            })
        })
        .unwrap_or("New session");
    let model = current_status(app)
        .map(|s| s.model.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| match session {
            Some(session) if session.model.is_empty() => "model not recorded",
            Some(session) => &session.model,
            None => "loading model…",
        });
    let room = usize::from(area.width);
    let mut heading = Line::default();
    let folder = session
        .map(|s| s.folder.as_str())
        .or_else(|| app.launch_folder());
    if let Some(folder) = folder.filter(|s| !s.is_empty()) {
        heading.push_span(Span::styled(elide(folder, room / 3), theme::ACCENT));
        heading.push_span(Span::styled(" · ", theme::DIM));
    }
    let indent = heading.width();
    heading.push_span(Span::styled(
        elide(title, room.saturating_sub(indent)),
        theme::STRONG,
    ));
    frame.render_widget(
        Paragraph::new(vec![
            heading,
            session_details(app, model, indent, room),
            Line::styled("─".repeat(room), theme::DIM),
        ]),
        area,
    );
}

fn session_details<'a>(app: &App, model: &'a str, indent: usize, room: usize) -> Line<'a> {
    let status = current_status(app);
    let state = match (app.status, status.and_then(|s| s.turn_running)) {
        (Status::Reconnecting, _) => Span::styled("reconnecting", theme::DIM),
        (Status::Streaming, _) | (_, Some(true)) => Span::styled("running", theme::ACCENT),
        (Status::Idle, _) => Span::styled("idle", theme::IDLE),
    };
    if state.width() > room {
        return Line::default();
    }
    let mut right = Line::from(state);
    let mut left = Line::default();
    let mut available = room.saturating_sub(right.width() + 2);
    let model = Span::styled(model, theme::DIM);
    let (mut counts, percent) = context_usage(app);
    let compact = model.width() + 2 + counts.width() > available;
    if compact && let Some(percent) = percent {
        counts.content = format!("{percent}%").into();
    }
    let show_context = counts.width() <= available;
    if show_context {
        available -= counts.width();
    }
    if model.width() + 2 <= available {
        left.push_span(model);
        available -= left.width() + 2;
        if let Some(effort) = status
            .map(|s| &s.effective_thinking)
            .filter(|s| !s.is_empty())
        {
            let effort = Span::styled(format!(" · {effort}"), theme::DIM);
            if effort.width() <= available {
                available -= effort.width();
                left.push_span(effort);
            }
        }
    }
    if show_context {
        right.push_span("  ");
        if !compact
            && let Some(percent) = percent
            && available >= 11
        {
            let filled = usize::try_from((percent.min(100) + 5) / 10).unwrap_or(10);
            let style = if counts.style == theme::ERROR {
                theme::ERROR
            } else {
                theme::ACCENT
            };
            right.push_span(Span::styled("━".repeat(filled), style));
            right.push_span(Span::styled("─".repeat(10 - filled), theme::DIM));
            right.push_span(" ");
        }
        right.push_span(counts);
    }
    for window in allowance_spans(app) {
        if left.width() + 2 + right.width() + window.width() > room {
            break;
        }
        right.push_span(window);
    }
    let gap = room - left.width() - right.width();
    let offset = if gap >= indent + 2 { indent } else { 0 };
    let mut line = Line::from(" ".repeat(offset));
    line.extend(left.spans);
    line.push_span(" ".repeat(gap - offset));
    line.extend(right.spans);
    line
}

fn current_status(app: &App) -> Option<&arc_proto::v1::SessionStatus> {
    app.session_id
        .as_ref()
        .and_then(|id| app.session_status.get(id))
}

fn allowance_label(window: &arc_proto::v1::AllowanceWindow) -> String {
    if !window.label.is_empty() {
        return window.label.clone();
    }
    match window.window_seconds {
        Some(604_800) => "week".to_owned(),
        Some(seconds) if seconds >= 3600 && seconds % 3600 == 0 => format!("{}h", seconds / 3600),
        Some(seconds) => format!("{}m", seconds / 60),
        None => "window".to_owned(),
    }
}

fn allowance_stale(status: &arc_proto::v1::SessionStatus) -> bool {
    status.allowance_stale
        || chrono::Utc::now()
            .timestamp()
            .saturating_sub(status.allowance_observed_at)
            > 120
}

fn context_usage(app: &App) -> (Span<'static>, Option<u64>) {
    let Some(context) = current_status(app).and_then(|s| s.context.as_ref()) else {
        return (Span::styled("unmeasured", theme::DIM), None);
    };
    let used = u64::from(context.input_tokens);
    let window = context.context_window.filter(|&w| w > 0);
    let percent = window.map(|w| (used * 100 + u64::from(w) / 2) / u64::from(w));
    let near_limit = window.is_some_and(|w| used * 10 >= u64::from(w) * 9);
    let text = format!(
        "{}/{}",
        status_tokens(context.input_tokens),
        window.map_or_else(|| "?".to_owned(), status_tokens)
    );
    let style = if near_limit { theme::ERROR } else { theme::DIM };
    (Span::styled(text, style), percent)
}

fn allowance_spans(app: &App) -> Vec<Span<'static>> {
    let status = current_status(app);
    if let Some(status) = status.filter(|s| !s.allowance.is_empty()) {
        let stale = allowance_stale(status);
        let mut prefix = if stale { " · stale" } else { "" };
        let mut spans = Vec::new();
        for window in &status.allowance {
            spans.push(Span::styled(
                format!(
                    "{prefix} · {} {}% left",
                    allowance_label(window),
                    window.remaining_percent
                ),
                if !stale && window.remaining_percent <= 10 {
                    theme::ERROR
                } else {
                    theme::DIM
                },
            ));
            prefix = "";
        }
        return spans;
    }
    let codex = status.is_some_and(|s| s.codex)
        || app.session_id.as_ref().is_some_and(|id| {
            app.sessions
                .iter()
                .any(|s| &s.id == id && s.provider == "codex")
        });
    let source = status
        .map(|s| s.allowance_source.as_str())
        .filter(|source| !source.is_empty())
        .or_else(|| codex.then_some("Codex"));
    source
        .into_iter()
        .map(|s| Span::styled(format!(" · {s} usage unknown"), theme::DIM))
        .collect()
}

fn draw_status(frame: &mut Frame, full: Rect, app: &App) {
    let (counts, _) = context_usage(app);
    let mut summary = Line::from(vec![Span::styled("ctx ", counts.style), counts]);
    if let Some(thinking) = current_status(app)
        .map(|s| s.effective_thinking.as_str())
        .filter(|thinking| !thinking.is_empty())
    {
        summary.push_span(Span::styled(format!(" · thinking {thinking}"), theme::DIM));
    }
    summary.extend(allowance_spans(app));
    let mut lines = vec![summary, Line::default()];
    if app.status == Status::Streaming
        && let Some(seconds) = app.turn_elapsed_seconds()
    {
        let tokens = format_tokens(app.streamed_tokens_estimate());
        lines.push(Line::from(format!("Streaming: {seconds}s · ~{tokens} tok")));
    }
    if let Some(status) = current_status(app) {
        match &status.context {
            Some(context) => {
                let age = chrono::Utc::now()
                    .timestamp()
                    .saturating_sub(status.context_observed_at)
                    .max(0);
                lines.push(Line::from(format!(
                    "Context: last reported prompt, measured {age}s ago"
                )));
                lines.push(Line::from(format!(
                    "Compaction threshold: {}",
                    context
                        .compact_at
                        .map_or_else(|| "not configured".to_owned(), status_tokens)
                )));
            }
            None => lines.push(Line::from(
                "Context: no measurement since creation or compaction",
            )),
        }
        if status.codex || !status.allowance_source.is_empty() || !status.allowance.is_empty() {
            lines.push(Line::default());
            if status.allowance_observed_at > 0 {
                let age = chrono::Utc::now()
                    .timestamp()
                    .saturating_sub(status.allowance_observed_at)
                    .max(0);
                lines.push(Line::from(format!(
                    "Account allowance: observed {age}s ago"
                )));
            } else {
                lines.push(Line::from("Account allowance: unavailable"));
            }
            for window in &status.allowance {
                let reset = window
                    .resets_at
                    .and_then(|ts| chrono::DateTime::from_timestamp(ts, 0))
                    .map_or_else(
                        || "unknown".to_owned(),
                        |ts| {
                            ts.with_timezone(&chrono::Local)
                                .format("%a %d %b %H:%M %Z")
                                .to_string()
                        },
                    );
                lines.push(Line::from(format!(
                    "{}: {}% left · resets {reset}",
                    allowance_label(window),
                    window.remaining_percent
                )));
            }
            if allowance_stale(status) && !status.allowance.is_empty() {
                lines.push(Line::from(
                    "Stale: the last allowance refresh failed or is overdue",
                ));
            }
        }
    } else {
        lines.push(Line::from("Waiting for session status"));
    }
    lines.push(Line::default());
    lines.push(Line::styled(
        "Context is not turn spend. Allowance is shared across sessions.",
        theme::DIM,
    ));
    lines.push(Line::styled("Esc close", theme::DIM));
    let area = popup(
        frame,
        full,
        76,
        u16::try_from(lines.len()).unwrap_or(u16::MAX),
        "status",
    );
    frame.render_widget(
        Paragraph::new(lines).wrap(ratatui::widgets::Wrap { trim: false }),
        area,
    );
}

fn status_tokens(tokens: u32) -> String {
    format_tokens(u64::from(tokens))
        .replace(".0k", "k")
        .replace(".0M", "M")
}

fn draw_masthead(frame: &mut Frame, area: Rect, app: &App) {
    let hint = if app.mode == Mode::Normal && !app.searching && app.pending.is_empty() {
        "? help"
    } else {
        "Esc ? help"
    };
    let mut help = Line::default();
    if let Some(folder) = app.launch_folder() {
        let room = usize::from(area.width) - hint.len() - 3;
        let label = if textwrap::core::display_width(folder) <= room {
            folder.to_owned()
        } else {
            let mut width = 0;
            let mut prefix: String = folder
                .chars()
                .take_while(|c| {
                    width += textwrap::core::display_width(c.encode_utf8(&mut [0; 4]));
                    width < room
                })
                .collect();
            prefix.push('…');
            prefix
        };
        help.push_span(Span::styled(label, theme::ACCENT));
        help.push_span(Span::styled(" · ", theme::DIM));
    }
    help.push_span(Span::styled(hint, theme::DIM));

    let lines = WORDMARK
        .into_iter()
        .map(|row| Line::styled(row, theme::ACCENT))
        .chain([
            Line::default(),
            Line::default(),
            Line::styled(TAGLINE, theme::DIM),
            Line::default(),
            help,
        ]);
    let top = (usize::from(area.height) - WORDMARK.len() - 5) / 2;
    for (row, line) in area.rows().skip(top).zip(lines) {
        frame.render_widget(line.centered(), row);
    }
}

fn push_hints(line: &mut Line, hints: &'static str, room: usize) {
    for hint in hints.split(" · ") {
        let used = line.width();
        let separator = if used == 0 { 0 } else { 3 };
        let hint = Span::styled(hint, theme::DIM);
        if used + separator + hint.width() > room {
            break;
        }
        if used > 0 {
            line.push_span(Span::styled(" · ", theme::DIM));
        }
        line.push_span(hint);
    }
}

fn draw_rule(frame: &mut Frame, area: Rect, app: &App) {
    let draft_hints = |idle| match app.status {
        Status::Streaming => match app.stop_escape_count() {
            Some(1) => "Esc stop",
            Some(_) => "Esc ×2 stop",
            None => "",
        },
        Status::Reconnecting => "reconnecting",
        Status::Idle if app.overlay == Overlay::None => idle,
        Status::Idle => "",
    };
    let (mode, style, hints) = match app.mode {
        _ if app.picker().is_some_and(|p| p.filtering) => {
            ("filter", theme::ACCENT, "Enter open · Esc back")
        }
        _ if app.searching => ("search", theme::ACCENT, "Enter search · Esc cancel"),
        Mode::Cmd => ("command", theme::ACCENT, "Enter run · Esc cancel"),
        Mode::Rewind => (
            "rewind",
            theme::VISUAL,
            "j/k select · Enter edit · Esc cancel",
        ),
        Mode::Visual => (
            "visual",
            theme::VISUAL,
            if app.visual_point {
                "j/k select · V extend · o toggle · y yank · Esc back"
            } else {
                "j/k extend · v single · y yank · Esc back"
            },
        ),
        Mode::Normal => ("normal", theme::NORMAL, draft_hints("i insert · ? help")),
        Mode::Insert => (
            "insert",
            theme::ACCENT,
            draft_hints("Esc normal · Tab model"),
        ),
    };
    let mut line = Line::from(Span::styled(mode, style));
    if !app.pending.is_empty() {
        line.push_span(Span::styled(format!(" {}", app.pending), theme::PLAIN));
    }
    let width = usize::from(area.width);
    let room = width.saturating_sub(line.width() + 3);
    let mut right = Line::default();
    if room > 0
        && app.status == Status::Idle
        && let Some(error) = &app.last_error
    {
        right.push_span(Span::styled(elide(error, room), theme::ERROR));
    }
    if let Some(note) = &app.yank_note
        && right.width() + 3 < room
    {
        if right.width() > 0 {
            right.push_span(Span::styled(" · ", theme::DIM));
        }
        right.push_span(Span::styled(elide(note, room - right.width()), theme::DIM));
    }
    if right.width() == 0 {
        push_hints(&mut right, hints, room);
    }
    line.push_span(" ");
    if right.width() > 0 {
        right.spans.insert(0, Span::raw(" "));
    }
    let gap = width.saturating_sub(line.width() + right.width());
    line.push_span(Span::styled("─".repeat(gap), theme::DIM));
    line.extend(right.spans);
    frame.render_widget(line, area);
}

const DRAFT_PREFIX: &str = "❯ ";

const INPUT_ROWS_CAP: u16 = 8;

fn wrap_input(chars: &[char], cursor_index: usize, width: usize) -> (Vec<String>, usize, usize) {
    let width = width.max(1);
    let mut rows = vec![String::new()];
    let mut col = 0usize;
    let mut cursor = None;
    for (i, &c) in chars.iter().enumerate() {
        if c != '\n' && col == width {
            rows.push(String::new());
            col = 0;
        }
        if i == cursor_index {
            cursor = Some((rows.len() - 1, col));
        }
        if c == '\n' {
            rows.push(String::new());
            col = 0;
        } else {
            rows.last_mut().expect("at least one row").push(c);
            col += 1;
        }
    }
    let (cursor_row, cursor_col) = match cursor {
        Some(pos) => pos,
        None if col == width => (rows.len(), 0),
        None => (rows.len() - 1, col),
    };
    (rows, cursor_row, cursor_col)
}

fn input_height(app: &App, frame: Rect) -> u16 {
    let width = frame.width.saturating_sub(2 * MARGIN).max(1) as usize;
    let filtering = app.picker().is_some_and(|picker| picker.filtering);
    let (prefix, text): (&str, &str) = if app.mode == Mode::Cmd {
        (":", &app.cmd)
    } else if filtering || app.searching {
        ("/", &app.input)
    } else {
        (DRAFT_PREFIX, &app.input)
    };
    let chars: Vec<char> = prefix.chars().chain(text.chars()).collect();
    let count = chars.len();
    let (rows, cursor_row, _) = wrap_input(&chars, count, width);
    let needed = rows
        .len()
        .max(cursor_row + 1)
        .saturating_add(app.pending_attachments().len());
    let rows = u16::try_from(needed).unwrap_or(u16::MAX);
    rows.min(INPUT_ROWS_CAP).min(frame.height / 3).max(1)
}

fn draw_input(frame: &mut Frame, area: Rect, app: &App) {
    let attachment_rows = u16::try_from(app.pending_attachments().len())
        .unwrap_or(u16::MAX)
        .min(area.height.saturating_sub(1));
    for (row, attachment) in (0..attachment_rows).zip(app.pending_attachments()) {
        frame.render_widget(
            Line::styled(
                elide(
                    &format!("[image: {}]", attachment.name),
                    area.width as usize,
                ),
                theme::DIM,
            ),
            Rect::new(area.x, area.y + row, area.width, 1),
        );
    }
    let area = Rect {
        y: area.y + attachment_rows,
        height: area.height.saturating_sub(attachment_rows),
        ..area
    };
    let filtering = app.picker().is_some_and(|picker| picker.filtering);
    let (prefix, prefix_style, text, style, cursor) = if app.mode == Mode::Cmd {
        (":", theme::PLAIN, &app.cmd, theme::PLAIN, app.cmd.len())
    } else if filtering || app.searching {
        ("/", theme::ACCENT, &app.input, theme::PLAIN, app.cursor)
    } else {
        let style = if app.overlay == Overlay::None {
            theme::PLAIN
        } else {
            theme::DIM
        };
        (DRAFT_PREFIX, theme::ACCENT, &app.input, style, app.cursor)
    };

    let width = (area.width.max(1)) as usize;
    let chars: Vec<char> = prefix.chars().chain(text.chars()).collect();
    let cursor_index = prefix.chars().count() + text[..cursor].chars().count();
    let (rows, cursor_row, cursor_col) = wrap_input(&chars, cursor_index, width);

    let visible = area.height.max(1) as usize;
    let start = (cursor_row + 1).saturating_sub(visible);

    let lines: Vec<Line> = rows
        .iter()
        .enumerate()
        .skip(start)
        .take(visible)
        .map(|(index, row)| {
            if index == 0 {
                let body: String = row.chars().skip(prefix.chars().count()).collect();
                Line::from(vec![
                    Span::styled(prefix, prefix_style),
                    Span::styled(body, style),
                ])
            } else {
                Line::from(Span::styled(row.clone(), style))
            }
        })
        .collect();
    frame.render_widget(Paragraph::new(lines), area);

    if app.mode == Mode::Cmd || filtering || app.searching || app.overlay == Overlay::None {
        let col = u16::try_from(cursor_col).unwrap_or(u16::MAX);
        let row = u16::try_from(cursor_row.saturating_sub(start)).unwrap_or(u16::MAX);
        frame.set_cursor_position((area.x.saturating_add(col), area.y.saturating_add(row)));
    }
}

const POPUP_BORDER: border::Set = border::Set {
    top_left: "+",
    top_right: "+",
    bottom_left: "+",
    bottom_right: "+",
    vertical_left: "|",
    vertical_right: "|",
    horizontal_top: "-",
    horizontal_bottom: "-",
};

// every popup shares one frame: ASCII border, dim, name in the top rule
fn popup(frame: &mut Frame, full: Rect, want_width: u16, content: u16, title: &str) -> Rect {
    let width = want_width.min(full.width.saturating_sub(4));
    let height = content
        .saturating_add(2)
        .min(full.height.saturating_sub(2))
        .max(3);
    let area = Rect {
        x: (full.width.saturating_sub(width)) / 2,
        y: (full.height.saturating_sub(height)) / 2,
        width,
        height,
    };
    frame.render_widget(Clear, area);
    let block = Panel::new()
        .borders(Borders::ALL)
        .border_set(POPUP_BORDER)
        .border_style(theme::ACCENT)
        .title(Span::styled(format!(" {title} "), theme::ACCENT));
    let inner = block.inner(area);
    frame.render_widget(block, area);
    inner
}

fn draw_picker(frame: &mut Frame, full: Rect, app: &App, picker: &crate::app::Picker) {
    let rows = app.picker_rows();
    let height = rows.len() + 1;
    let inner = popup(
        frame,
        full,
        full.width.saturating_sub(8).clamp(64, 120),
        u16::try_from(height + 2).unwrap_or(u16::MAX),
        "sessions",
    );
    let [area, footer] =
        Layout::vertical([Constraint::Fill(1), Constraint::Length(2)]).areas(inner);
    let selected_title = app
        .picker_session(picker.selected)
        .map_or("New session", |session| {
            if session.title.is_empty() {
                session.preview.lines().next().unwrap_or("")
            } else {
                session.title.as_str()
            }
        });
    frame.render_widget(
        Paragraph::new(vec![
            Line::styled(
                elide(selected_title, usize::from(footer.width)),
                theme::PLAIN,
            ),
            Line::styled("/ filter · Enter open", theme::DIM),
        ]),
        footer,
    );
    let width = area.width;

    let now = chrono::Utc::now();
    let visible = area.height as usize;
    let start = picker.selected.saturating_sub(visible.saturating_sub(1));
    for row in start..height.min(start + visible) {
        let prefix = if row == picker.selected { " > " } else { "   " };
        let spans = match row.checked_sub(1).and_then(|i| rows.get(i)) {
            None => vec![Span::styled(format!("{prefix}new session"), theme::PLAIN)],
            Some(session) => {
                let active = app.session_id.as_deref() == Some(session.id.as_str());
                let bullet = if active { "● " } else { "○ " };
                let room = (width as usize).saturating_sub(8 + TIME_WIDTH);
                vec![
                    Span::styled(prefix.to_owned(), theme::PLAIN),
                    Span::styled(bullet, if active { theme::ACCENT } else { theme::DIM }),
                    Span::styled(format!("{:<room$}", label(session, room)), theme::PLAIN),
                    Span::styled(
                        format!("  {:>TIME_WIDTH$}", last_active(session, now)),
                        theme::DIM,
                    ),
                ]
            }
        };
        let style = if row == picker.selected {
            Style::new().bg(ratatui::style::Color::Indexed(236))
        } else {
            theme::PLAIN
        };
        let row_area = Rect::new(
            area.x,
            area.y + u16::try_from(row - start).unwrap_or(u16::MAX),
            width,
            1,
        );
        frame.render_widget(Paragraph::new(Line::from(spans)).style(style), row_area);
    }
}

fn menu_area(
    frame: &mut Frame,
    full: Rect,
    width: u16,
    rows: usize,
    title: &str,
    hint: &str,
) -> Rect {
    let inner = popup(
        frame,
        full,
        width,
        u16::try_from(rows + 1).unwrap_or(u16::MAX),
        title,
    );
    let [body, footer] =
        Layout::vertical([Constraint::Fill(1), Constraint::Length(1)]).areas(inner);
    frame.render_widget(
        Line::styled(elide(hint, usize::from(footer.width)), theme::DIM),
        footer,
    );
    body
}

fn draw_models(frame: &mut Frame, full: Rect, models: &crate::app::Models) {
    let rows = models.items.len().max(1);
    let area = menu_area(
        frame,
        full,
        60,
        rows,
        "model",
        "j/k model · h/l thinking · Enter apply · Esc cancel",
    );
    let mut lines = Vec::new();
    if models.items.is_empty() {
        let word = if models.loaded {
            "no model choices available"
        } else {
            "loading"
        };
        lines.push(Line::styled(format!("   {word}"), theme::DIM));
        frame.render_widget(Paragraph::new(lines), area);
        return;
    }

    let visible = area.height as usize;
    let start = models.selected.saturating_sub(visible.saturating_sub(1));
    let width = (area.width as usize).saturating_sub(17);
    for (row, choice) in models.items.iter().enumerate().skip(start).take(visible) {
        let pointed = row == models.selected;
        let prefix = if pointed { " >" } else { "  " };
        let mark = if choice.selected { '*' } else { ' ' };
        let model = elide(&choice.model, width);
        let level = if pointed && choice.supported_thinking.len() > 1 {
            format!("‹ {} ›", choice.thinking)
        } else {
            choice.thinking.clone()
        };
        lines.push(Line::styled(
            format!("{prefix} {mark} {model:<width$} {level:^10}"),
            if pointed { theme::ACCENT } else { theme::PLAIN },
        ));
    }
    frame.render_widget(Paragraph::new(lines), area);
}

const HELP: &[&str] = &[
    "Enter       send or steer · Ctrl-J newline",
    "Esc         stop in normal mode · twice in insert",
    "Tab         model and thinking (:model)",
    "U           usage and streaming (:status)",
    "Ctrl-P      sessions · Ctrl-N new",
    "v / V       select one / extend · o toggle steps",
    "Mouse       click copy or drag to copy text",
    "Ctrl-O      toggle all steps",
    "R           rewind to your message in a new chat",
    "y / Y       copy last reply / conversation",
    ":attach     add an image by path",
    ":compact    summarize older messages",
    "Ctrl-C      quit",
];

fn draw_help(frame: &mut Frame, app: &mut App, full: Rect) {
    let total = u16::try_from(HELP.len()).unwrap_or(u16::MAX);
    let area = popup(frame, full, 56, total, "help");
    let width = area.width.saturating_sub(2).max(8) as usize;
    let lines: Vec<_> = HELP
        .iter()
        .flat_map(|line| textwrap::wrap(line, width))
        .map(|line| Line::styled(format!(" {line}"), theme::PLAIN))
        .collect();
    let visible = area.height as usize;
    let Overlay::Help { scroll } = &mut app.overlay else {
        return;
    };
    *scroll = (*scroll).min(lines.len().saturating_sub(visible));
    let top = *scroll;
    let more_below = lines.len() > top + visible;
    let mut lines: Vec<Line> = lines.into_iter().skip(top).take(visible).collect();
    if more_below {
        if let Some(last) = lines.last_mut() {
            *last = Line::styled("   ... j to scroll", theme::CUT);
        }
    }
    frame.render_widget(Paragraph::new(lines), area);
}

fn elide(text: &str, room: usize) -> String {
    if room == 0 {
        return String::new();
    }
    if textwrap::core::display_width(text) <= room {
        return text.to_owned();
    }
    let mut width = 0;
    let cut: String = text
        .chars()
        .take_while(|c| {
            width += textwrap::core::display_width(c.encode_utf8(&mut [0; 4]));
            width < room
        })
        .collect();
    format!("{}…", cut.trim_end())
}

const TIME_WIDTH: usize = 8;

fn label(session: &arc_proto::v1::SessionInfo, room: usize) -> String {
    let text = if session.title.is_empty() {
        &session.preview
    } else {
        &session.title
    };
    let first = text.lines().next().unwrap_or_default().trim();
    if first.is_empty() {
        let fallback = if session.project.is_empty() {
            "(empty)".to_owned()
        } else {
            format!("(empty) · {}", session.project)
        };
        return elide(&fallback, room);
    }
    elide(first, room)
}

fn last_active(session: &arc_proto::v1::SessionInfo, now: chrono::DateTime<chrono::Utc>) -> String {
    let Some(at) = session
        .last_at
        .as_ref()
        .or(session.started_at.as_ref())
        .and_then(|ts| {
            chrono::DateTime::from_timestamp(ts.seconds, u32::try_from(ts.nanos).unwrap_or(0))
        })
    else {
        return String::new();
    };

    let seconds = (now - at).num_seconds().max(0);
    match seconds {
        ..60 => "now".to_owned(),
        60..3_600 => format!("{}m", seconds / 60),
        3_600..86_400 => format!("{}h", seconds / 3_600),
        86_400..604_800 => format!("{}d", seconds / 86_400),
        _ => format!("{}w", seconds / 604_800),
    }
}

#[cfg(test)]
mod tests {
    use arc_proto::v1::{
        AllowanceWindow, ContextMeasured, ModelChoice, SessionInfo, SessionRole, SessionStatus,
    };
    use crossterm::event::{KeyCode, KeyModifiers};
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    use super::{View, draw};
    use crate::app::{App, Block, Command, NetEvent, Overlay, Picker};

    fn rendered(app: &mut App) -> ratatui::buffer::Buffer {
        rendered_at(app, 100, 30)
    }

    fn rendered_at(app: &mut App, width: u16, height: u16) -> ratatui::buffer::Buffer {
        render_view(app, width, height, &mut View::default(), false)
    }

    pub(super) fn render_view(
        app: &mut App,
        width: u16,
        height: u16,
        view: &mut View,
        tick: bool,
    ) -> ratatui::buffer::Buffer {
        let backend = TestBackend::new(width, height);
        let mut terminal = Terminal::new(backend).expect("terminal");
        terminal
            .draw(|frame| draw(frame, app, view, tick))
            .expect("draw");
        terminal.backend().buffer().clone()
    }

    pub(super) fn plain_text(buffer: &ratatui::buffer::Buffer) -> String {
        let mut out = String::new();
        for y in 0..buffer.area.height {
            for x in 0..buffer.area.width {
                out.push_str(buffer.cell((x, y)).expect("cell").symbol());
            }
            out.push('\n');
        }
        out
    }

    fn key(code: KeyCode) -> crossterm::event::KeyEvent {
        crossterm::event::KeyEvent::new(code, KeyModifiers::NONE)
    }

    fn plain_session(id: &str, title: &str) -> SessionInfo {
        SessionInfo {
            id: id.to_owned(),
            title: title.to_owned(),
            preview: "hello".to_owned(),
            source: arc_proto::v1::Source::User as i32,
            ..Default::default()
        }
    }

    fn choice(role: SessionRole, name: &str, model: &str, selected: bool) -> ModelChoice {
        ModelChoice {
            role: role as i32,
            name: name.to_owned(),
            provider: "codex".to_owned(),
            model: model.to_owned(),
            thinking: "medium".to_owned(),
            selected,
            supported_thinking: vec!["low".into(), "medium".into(), "high".into()],
        }
    }

    #[test]
    fn model_and_thinking_share_one_picker() {
        let mut app = App::new();
        app.on_key(key(KeyCode::Tab));
        app.on_net(crate::app::NetEvent::ModelItems(vec![
            choice(SessionRole::Chat, "first", "gpt-6.3-astra", true),
            choice(SessionRole::Chat, "second", "gpt-6.2-sol", false),
        ]));
        app.on_key(key(KeyCode::Char('j')));
        app.on_key(key(KeyCode::Char('l')));
        let text = plain_text(&rendered(&mut app));
        assert!(text.contains("‹ high ›"), "{text}");
    }

    pub(super) fn working_session() -> App {
        let mut app = App::new();
        let mut info = plain_session("code", "Repair adjacent long session titles");
        info.folder = "arc".to_owned();
        info.model = "pinned-model".to_owned();
        app.session_id = Some(info.id.clone());
        app.session_status.insert(
            info.id.clone(),
            SessionStatus {
                effective_thinking: "high".into(),
                context: Some(ContextMeasured {
                    input_tokens: 218_000,
                    context_window: Some(840_000),
                    ..Default::default()
                }),
                context_observed_at: chrono::Utc::now().timestamp(),
                allowance_observed_at: chrono::Utc::now().timestamp(),
                allowance: vec![AllowanceWindow {
                    window_seconds: Some(18_000),
                    remaining_percent: 65,
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        app.sessions.push(info);
        app.transcript = vec![Block::You("hello".to_owned()).into()];
        app
    }

    fn tool(id: &str, name: &str, args: &serde_json::Value) -> NetEvent {
        NetEvent::ToolStarted {
            call_id: id.into(),
            name: name.into(),
            arguments_json: args.to_string(),
        }
    }

    fn result(id: &str, outcome: arc_proto::v1::ToolOutcome) -> NetEvent {
        NetEvent::ToolEnded {
            call_id: id.into(),
            outcome: outcome as i32,
            content: "sample output".into(),
        }
    }

    #[test]
    fn visual_selection_tracks_the_visible_message_across_resize() {
        use ratatui::style::Modifier;
        let mut app = working_session();
        for i in 0..12 {
            app.push_block(Block::Arc {
                text: format!("Reply {i} has a short explanation that wraps."),
                partial: false,
            });
        }
        app.on_key(key(KeyCode::Esc));
        app.on_scroll(true, 9);
        let before = plain_text(&rendered_at(&mut app, 56, 14));
        let first = app.visible_blocks[0];
        assert!(first > 0 && first + 1 < app.transcript.len());
        app.on_key(key(KeyCode::Char('V')));
        let selected = rendered_at(&mut app, 56, 14);
        assert_eq!(app.visual_range(), Some((first, first)));
        assert_eq!(before.lines().nth(3), plain_text(&selected).lines().nth(3));
        app.on_key(key(KeyCode::Char('j')));
        let resized = rendered_at(&mut app, 44, 20);
        let text = plain_text(&resized);
        println!("{text}");
        for i in [first - 1, first] {
            let y = text
                .lines()
                .position(|l| l.contains(&format!("Reply {i} ")))
                .unwrap();
            assert!(
                resized[(2, u16::try_from(y).unwrap())]
                    .modifier
                    .contains(Modifier::REVERSED)
            );
        }
        assert_eq!(app.visual_range(), Some((first, first + 1)));
        let Some(Command::Yank(yank)) = app.on_key(key(KeyCode::Char('y'))) else {
            panic!("expected yank")
        };
        assert_eq!(yank.matches("arc: Reply").count(), 2);
    }

    #[test]
    fn table_keeps_metrics_together_and_copy_below_it_targets_the_snippet() {
        let mut app = working_session();
        app.sessions[0].title = "Compare layout strategies".into();
        app.transcript[0].block = Block::You("Which one should we use?".into());
        app.push_block(Block::Arc {
            text: "| Strategy | First draw | Scroll | Result | Trade-off |\n\
                   | :-- | --: | --: | :-: | :-- |\n\
                   | Full layout | 182 ms | 15 ms | Exact | Renders the entire conversation on every scroll. |\n\
                   | Cached | 188 ms | 2 ms | Exact | Keeps the last layout in memory. |\n\
                   | Windowed | 23 ms | 4 ms | Approx | Estimates the height of unseen messages. |\n\n\
                   ```sh\ncargo test\n```".into(),
            partial: false,
        });
        app.on_key(key(KeyCode::Esc));
        app.on_key(key(KeyCode::Char('v')));
        let mut view = View::default();
        for (width, height) in [(118, 19), (56, 26), (44, 29), (32, 46)] {
            let frame = plain_text(&render_view(&mut app, width, height, &mut view, false));
            println!("{frame}");
            let header = frame
                .lines()
                .find(|line| line.contains("Strategy"))
                .unwrap();
            assert_eq!(header.contains("Trade-off"), width == 118);
            assert_eq!(header.contains("First draw"), width != 32);
            assert_eq!(
                frame.matches("Trade-off").count(),
                if width == 118 { 1 } else { 3 }
            );
            assert!(frame.contains("messages."));
            let row = frame
                .lines()
                .position(|line| line.ends_with("copy  "))
                .unwrap();
            assert_eq!(
                view.click(&mut app, width - 3, u16::try_from(row).unwrap()),
                Some(Command::Yank("cargo test".into()))
            );
        }
    }

    #[test]
    fn code_copy_tracks_the_rendered_header_and_preserves_source() {
        let mut app = working_session();
        app.sessions[0].title = "Wrapping code".into();
        app.transcript[0].block = Block::You("How do I check the parser?".into());
        let snippet = "fn main() {\n\tlet parsed = parse_records(source, options, default_separator);  \n\n\tprintln!(\"界: {parsed:?}\");\n}";
        app.push_block(Block::Arc {
            text: format!("Run this example:\n```rust\n{snippet}\n```\n\n> [!TIP]\n> Try this too:\n> > ~~~\n> > cargo test  \n> > \n> > ~~~"),
            partial: false,
        });
        let mut view = View::default();
        let initial = plain_text(&render_view(&mut app, 68, 26, &mut view, false));
        println!("{initial}");
        assert!(!initial.contains("v · copy"));
        let first = initial.lines().position(|s| s.ends_with("copy  ")).unwrap();
        let first = u16::try_from(first).unwrap();
        assert_eq!(
            view.click(&mut app, 62, first),
            Some(Command::Yank(snippet.into()))
        );
        app.on_key(key(KeyCode::Esc));
        assert_eq!(
            view.click(&mut app, 62, first),
            Some(Command::Yank(snippet.into()))
        );
        app.on_key(key(KeyCode::Char('v')));
        for width in [68, 38] {
            let text = plain_text(&render_view(&mut app, width, 27, &mut view, false));
            println!("{text}");
            assert!(text.contains("↳ ") && !text.contains("v · copy"));
            let headers: Vec<_> = text
                .lines()
                .enumerate()
                .filter(|(_, line)| line.ends_with("copy  "))
                .map(|(row, _)| u16::try_from(row).unwrap())
                .collect();
            assert_eq!(headers.len(), 2);
            assert_eq!(view.click(&mut app, width - 7, headers[0]), None);
            assert_eq!(
                view.click(&mut app, width - 6, headers[0]),
                Some(Command::Yank(snippet.into()))
            );
            assert_eq!(
                view.click(&mut app, width - 3, headers[1]),
                Some(Command::Yank("cargo test  \n".into()))
            );
        }
        app.on_scroll(true, 6);
        let text = plain_text(&render_view(&mut app, 38, 15, &mut view, false));
        let row = text
            .lines()
            .position(|line| line.ends_with("copy  "))
            .unwrap();
        assert_eq!(
            view.click(&mut app, 34, u16::try_from(row).unwrap()),
            Some(Command::Yank(snippet.into()))
        );
        assert_eq!(view.copies.len(), 1);
        app.on_key(key(KeyCode::Esc));
        assert_eq!(
            view.click(&mut app, 34, u16::try_from(row).unwrap()),
            Some(Command::Yank(snippet.into()))
        );
        app.overlay = Overlay::Help { scroll: 0 };
        assert_eq!(view.click(&mut app, 34, u16::try_from(row).unwrap()), None);
    }

    #[test]
    fn markdown_spacing_survives_a_split_pane() {
        let mut app = working_session();
        app.push_block(Block::Arc {
            text: "## Frame timing\n\nThe app finished on time.\n### Evidence\n> The buffer arrived before the deadline, but missed the next refresh.\n\n---\n\nCheck the trace.".into(),
            partial: false,
        });
        for width in [44, 56, 118] {
            let frame = plain_text(&rendered_at(&mut app, width, 22));
            println!("{frame}");
            let rows: Vec<_> = frame.lines().map(str::trim).collect();
            let title = rows
                .iter()
                .position(|r| r.ends_with("Frame timing"))
                .unwrap();
            assert_eq!(rows[title + 1], "");
            assert_eq!(rows[title + 2], "The app finished on time.");
            let evidence = rows.iter().position(|r| *r == "Evidence").unwrap();
            assert!(rows[evidence + 1].starts_with("“ The buffer"));
            assert_eq!(frame.matches('“').count(), 1);
            assert!(rows.contains(&"────────────"));
        }
    }

    #[test]
    fn activity_keeps_progress_separate_and_clicks_match_padded_rows() {
        use arc_proto::v1::ToolOutcome;
        use serde_json::json;
        let mut app = working_session();
        app.sessions[0].title = "Fix the parser".into();
        app.transcript[0].block = Block::You("Why does the parser skip blank lines?".into());
        app.on_net(NetEvent::Accepted {
            session_id: "code".into(),
        });
        app.on_net(NetEvent::Reasoning("Read the parsing loop".into()));
        app.on_net(tool("a", "read", &json!({"path":"src/parser.rs"})));
        app.on_net(result("a", ToolOutcome::Ok));
        app.on_net(NetEvent::Delta(
            "The loop skips empty strings. I'll check the tests.".into(),
        ));
        app.on_net(tool(
            "b",
            "bash",
            &json!({"command":"cd parser && cargo test"}),
        ));
        app.on_net(tool("c", "read", &json!({"path":"tests/lines.rs"})));
        let mut view = View::default();
        let live = plain_text(&render_view(&mut app, 80, 18, &mut view, false));
        println!("{live}");
        assert!(view.animating());
        assert!(live.contains("Running tests") && live.contains("2 steps"));
        assert!(!live.contains("cargo test") && !live.contains("Read the parsing loop"));
        assert!(live.contains("   arc  ▸ Read 1 file") && live.contains("        The loop"));
        let row = u16::try_from(
            live.lines()
                .position(|s| s.contains("Running tests"))
                .unwrap(),
        )
        .unwrap();
        assert_eq!(view.group_at(9, row), Some(4));
        assert_eq!(view.group_at(9, row - 1), None);
        let cached = plain_text(&render_view(&mut app, 80, 18, &mut view, true));
        assert!(cached.contains("        The loop") && cached.contains("Running tests"));
        app.scroll_back = 4;
        render_view(&mut app, 80, 10, &mut view, false);
        assert!(!view.animating());
        app.scroll_back = 0;
        let narrow = plain_text(&render_view(&mut app, 48, 18, &mut view, true));
        println!("{narrow}");
        assert!(narrow.lines().any(|l| l.trim() == "you"));
        app.on_key(key(KeyCode::Esc));
        app.on_key(key(KeyCode::Char('v')));
        app.on_key(key(KeyCode::Char('o')));
        let opened = plain_text(&rendered(&mut app));
        assert!(opened.contains("cargo test") && !opened.contains("Read the parsing loop"));
        app.on_key(key(KeyCode::Char('k')));
        assert_eq!(app.visual_boundary(), Some(3));
        app.toggle_group(4);
        assert!(!plain_text(&rendered(&mut app)).contains("cargo test"));
        app.on_key(key(KeyCode::Esc));
        app.on_net(result("b", ToolOutcome::Error));
        app.on_net(result("c", ToolOutcome::Ok));
        app.on_net(NetEvent::Delta(
            "The blank-line test fails on the early return.".into(),
        ));
        app.on_net(NetEvent::End {
            partial: false,
            input_tokens: 0,
            output_tokens: 0,
            step_capped: false,
            grounding_json: String::new(),
            queued: false,
        });
        let settled = plain_text(&render_view(&mut app, 80, 18, &mut view, false));
        println!("{settled}");
        assert!(!view.animating());
        assert_eq!(settled.matches('▸').count(), 2);
        assert!(
            settled.contains("▸ Read 1 file · 1 failed")
                && settled.contains("        The blank-line")
        );
        app.on_key(key(KeyCode::Char('/')));
        app.on_paste("empty strings");
        app.on_key(key(KeyCode::Enter));
        assert_eq!(app.search_block(), Some(3));
        app.on_key(key(KeyCode::Esc));
        let Some(Command::Yank(all)) = app.on_key(key(KeyCode::Char('Y'))) else {
            panic!("yank")
        };
        assert!(all.contains("empty strings") && !all.contains("cargo test"));
    }

    #[test]
    fn activity_dwell_shows_only_the_latest_pending_step() {
        use arc_proto::v1::ToolOutcome;
        use serde_json::json;
        use std::time::Duration;
        let mut app = working_session();
        app.on_net(NetEvent::Accepted {
            session_id: "code".into(),
        });
        app.on_net(tool("a", "read", &json!({"path":"src/parser.rs"})));
        app.on_net(tool("b", "bash", &json!({"command":"printf hidden"})));
        app.on_net(tool(
            "c",
            "apply_patch",
            &json!({"input":"*** Begin Patch\n*** Update File: src/main.rs"}),
        ));
        let mut live = app.activity.take().unwrap();
        let start = live.started;
        let label = |live: &mut crate::activity::Live, app: &App, ms| {
            super::live_line(live, &app.transcript, 72, start + Duration::from_millis(ms))
                .to_string()
        };
        assert!(label(&mut live, &app, 0).starts_with(" arc  ⠋ Reading parser.rs"));
        app.on_net(result("a", ToolOutcome::Ok));
        assert!(label(&mut live, &app, 100).starts_with(" arc  ⠙ Reading parser.rs"));
        app.on_net(result("b", ToolOutcome::Ok));
        assert!(label(&mut live, &app, 599).contains("Reading parser.rs"));
        assert!(label(&mut live, &app, 600).contains("Editing main.rs"));
    }

    #[test]
    fn activity_tracks_summary_headings_without_promoting_body_text() {
        use arc_proto::v1::ToolOutcome;
        use serde_json::json;
        use std::time::Duration;
        let mut app = working_session();
        app.on_net(NetEvent::Accepted {
            session_id: "code".into(),
        });
        let mut view = View::default();
        let mut frame = |app: &mut App, expected: &str| {
            let text = plain_text(&render_view(app, 80, 16, &mut view, false));
            let line = text
                .lines()
                .find(|s| s.contains(expected))
                .unwrap_or_else(|| panic!("{expected} missing:\n{text}"));
            println!("{}", line.trim_end());
            assert!(!text.contains("Body text") && !text.contains("**"));
        };
        app.on_net(NetEvent::Reasoning("**Checking blank".into()));
        frame(&mut app, "Thinking");
        app.on_net(NetEvent::Reasoning(" lines**\n\nBody text.".into()));
        frame(&mut app, "Checking blank lines");
        app.on_net(NetEvent::Reasoning("\n\n### Testing the".into()));
        frame(&mut app, "Checking blank lines");
        app.on_net(NetEvent::Reasoning(" `parser`\nBody text.".into()));
        let live = app.activity.as_mut().unwrap();
        let later = std::time::Instant::now() + Duration::from_secs(1);
        assert_eq!(
            live.label(&app.transcript[live.first..], later),
            "Testing the parser"
        );
        app.on_net(tool("a", "bash", &json!({"command":"cargo test"})));
        let live = app.activity.as_mut().unwrap();
        assert_eq!(
            live.label(
                &app.transcript[live.first..],
                later + Duration::from_secs(1)
            ),
            "Testing the parser"
        );
        frame(&mut app, "Testing the parser");
        app.on_net(result("a", ToolOutcome::Ok));
        frame(&mut app, "▸ Ran tests");
        app.on_net(NetEvent::Delta("Passed.".into()));
        app.on_net(NetEvent::Reasoning(
            "Body text.\n\n[Reasoning redacted]".into(),
        ));
        frame(&mut app, "Thinking");
        app.on_net(tool("b", "read", &json!({"path":"src/parser.rs"})));
        frame(&mut app, "Reading parser.rs");
    }

    #[test]
    fn activity_pauses_on_the_result_until_the_next_call() {
        use arc_proto::v1::ToolOutcome;
        use serde_json::json;
        let mut app = working_session();
        app.on_net(NetEvent::Accepted {
            session_id: "code".into(),
        });
        let mut view = View::default();
        app.on_net(tool("a", "read", &json!({"path":"src/parser.rs"})));
        let mut frame = |app: &mut App, expected: &str, moving: bool| {
            let text = plain_text(&render_view(app, 80, 16, &mut view, false));
            let line = text
                .lines()
                .find(|s| s.contains(expected))
                .unwrap_or_else(|| panic!("{expected} missing:\n{text}"));
            println!("{}", line.trim_end());
            assert_eq!(view.animating(), moving);
            assert!(!text.contains("Waiting for reply"));
        };
        frame(&mut app, "Reading parser.rs", true);
        app.on_net(result("a", ToolOutcome::Ok));
        frame(&mut app, "▸ Read parser.rs", false);
        app.on_net(tool("b", "bash", &json!({"command":"cargo test"})));
        frame(&mut app, "Running tests", true);
        app.on_net(result("b", ToolOutcome::Ok));
        frame(&mut app, "▸ Ran tests", false);
        app.on_net(tool("c", "read", &json!({"path":"missing.rs"})));
        app.on_net(result("c", ToolOutcome::Error));
        frame(&mut app, "▸ Failed while reading missing.rs", false);
        app.on_net(NetEvent::Delta("Not found.".into()));
        frame(&mut app, "▸ Read 1 file, ran tests · 1 failed", false);
    }

    #[test]
    fn activity_stays_in_place_on_completion_and_steering() {
        use arc_proto::v1::ToolOutcome;
        use serde_json::json;
        for width in [32, 55, 56, 100] {
            let mut app = working_session();
            app.on_net(NetEvent::Accepted {
                session_id: "code".into(),
            });
            app.on_net(tool("a", "read", &json!({"path":"src/parser.rs"})));
            let mut view = View::default();
            let live = plain_text(&render_view(&mut app, width, 18, &mut view, false));
            let y = live
                .lines()
                .position(|s| s.contains("Reading parser.rs"))
                .unwrap();
            assert_eq!(view.group_at(8, u16::try_from(y).unwrap()), Some(1));
            assert!(!live.contains("1 step"));
            app.on_net(result("a", ToolOutcome::Ok));
            app.on_net(tool("b", "bash", &json!({"command":"cargo test"})));
            app.on_net(result("b", ToolOutcome::Ok));
            app.activity.as_mut().unwrap().started -= std::time::Duration::from_secs(22);
            app.on_net(NetEvent::End {
                partial: false,
                input_tokens: 0,
                output_tokens: 0,
                step_capped: false,
                grounding_json: String::new(),
                queued: false,
            });
            let settled = plain_text(&render_view(&mut app, width, 18, &mut view, false));
            assert!(!view.animating());
            let summary = settled.lines().nth(y).unwrap().trim_end();
            println!("{summary}");
            assert!(summary.ends_with("▸ Read 1 file, ran tests"), "{settled}");
            app.on_net(NetEvent::Accepted {
                session_id: "code".into(),
            });
            app.on_net(NetEvent::Delta("Checking now.".into()));
            app.on_net(tool("c", "read", &json!({"path":"other.rs"})));
            app.on_paste("one more thing");
            app.on_key(key(KeyCode::Enter));
            let steered = plain_text(&render_view(&mut app, width, 24, &mut view, false));
            assert!(
                steered.contains("Checking now.")
                    && steered.contains("one more thing")
                    && steered.contains("▸ 1 pending")
                    && !steered.contains("other.rs"),
                "{steered}"
            );
        }
    }

    #[test]
    fn rewind_selects_user_messages_and_opens_an_editable_draft() {
        use crate::app::Mode;
        use arc_proto::v1::{HistoryEntry, HistoryMessage, Role, Source, history_entry};
        let mut app = working_session();
        app.mode = Mode::Normal;
        assert!(matches!(
            app.on_key(key(KeyCode::Char('R'))),
            Some(Command::History { .. })
        ));
        let message = |seq, role: Role, text: &str| HistoryEntry {
            seq,
            entry: Some(history_entry::Entry::Message(HistoryMessage {
                role: role as i32,
                source: if role == Role::User {
                    Source::User
                } else {
                    Source::Model
                } as i32,
                content: text.into(),
                ..Default::default()
            })),
        };
        app.on_net(NetEvent::History {
            session_id: "code".into(),
            entries: vec![
                message(2, Role::User, "Check the parser."),
                message(5, Role::Assistant, "It skips blank lines."),
                message(8, Role::User, "Fix it."),
                message(10, Role::Assistant, "Done."),
            ],
        });
        assert_eq!(app.visual_range(), Some((2, 2)));
        app.on_key(key(KeyCode::Char('k')));
        assert_eq!(app.visual_range(), Some((0, 0)));
        app.on_key(key(KeyCode::Esc));
        assert_eq!(app.mode, Mode::Normal);
        app.on_key(key(KeyCode::Char('R')));
        let frame = plain_text(&rendered(&mut app));
        println!("{frame}");
        assert!(frame.contains("rewind") && frame.contains("Enter edit"));
        assert!(matches!(
            app.on_key(key(KeyCode::Enter)),
            Some(Command::Rewind { message_seq: 8, .. })
        ));
        assert!(app.on_key(key(KeyCode::Enter)).is_none());
        let draft = arc_proto::v1::SessionRewound {
            session_id: "new".into(),
            content: "Fix it.".into(),
            attachments: vec![],
        };
        assert_eq!(
            app.on_net(NetEvent::Rewound(draft)),
            Some(Command::History {
                session_id: "new".into()
            })
        );
        assert_eq!(app.mode, Mode::Insert);
        assert_eq!(app.cursor, app.input.len());
        assert_eq!(app.input, "Fix it.");
        app.on_net(NetEvent::History {
            session_id: "new".into(),
            entries: vec![
                message(2, Role::User, "Check the parser."),
                message(5, Role::Assistant, "It skips blank lines."),
            ],
        });
        let frame = plain_text(&rendered(&mut app));
        println!("{frame}");
        assert!(frame.contains("❯ Fix it.") && !frame.contains("Done."));
    }

    #[test]
    fn activity_history_never_invents_timing_or_live_work() {
        use arc_proto::v1::{HistoryEntry, HistoryToolCall, history_entry};
        let mut app = working_session();
        let call = HistoryEntry {
            seq: 1,
            entry: Some(history_entry::Entry::ToolCall(HistoryToolCall {
                call_id: "a".into(),
                name: "read".into(),
                arguments_json: "{}".into(),
            })),
        };
        let history = NetEvent::History {
            session_id: "code".into(),
            entries: vec![call],
        };
        app.on_net(history.clone());
        let mut view = View::default();
        let text = plain_text(&render_view(&mut app, 80, 12, &mut view, false));
        assert!(!view.animating());
        assert!(text.contains("▸ 1 unknown") && !text.contains("Read 1 file"));
        app.toggle_group(0);
        app.on_net(history);
        assert!(plain_text(&rendered(&mut app)).contains("Status: unknown"));
    }

    #[test]
    fn working_header_uses_the_recorded_model_and_title() {
        let mut app = working_session();
        let text = plain_text(&rendered(&mut app));
        println!("{text}");
        let mut lines = text.lines().map(str::trim_end);
        assert_eq!(
            lines.next(),
            Some("  arc · Repair adjacent long session titles")
        );
        let details = lines.next().unwrap();
        assert!(details.starts_with("        pinned-model · high"));
        assert!(details.ends_with("idle  ━━━─────── 218k/840k · 5h 65% left"));
        assert_eq!(lines.next().unwrap().trim(), "─".repeat(96));
    }

    #[test]
    fn working_header_drops_whole_fields_in_narrow_panes() {
        let mut app = working_session();
        for (width, expected) in [
            (60, "pinned-model · high     idle  ━━━─────── 218k/840k"),
            (40, "pinned-model · high  idle  218k/840k"),
            (36, "pinned-model     idle  218k/840k"),
            (27, "pinned-model  idle  26%"),
            (26, "idle  26%"),
            (12, "idle"),
        ] {
            let text = plain_text(&rendered_at(&mut app, width, 12));
            println!("{text}");
            assert_eq!(text.lines().nth(1).unwrap().trim(), expected);
        }
    }

    #[test]
    fn working_header_marks_stale_allowance_and_high_context() {
        let mut app = working_session();
        let status = app.session_status.get_mut("code").unwrap();
        status.turn_running = Some(true);
        status.effective_thinking.clear();
        status.allowance_stale = true;
        status.context.as_mut().unwrap().input_tokens = 756_000;
        let buffer = rendered(&mut app);
        let text = plain_text(&buffer);
        println!("{text}");
        let details = text.lines().nth(1).unwrap();
        assert!(details.contains("pinned-model   "));
        assert!(details.contains("running  ━━━━━━━━━─ 756k/840k · stale · 5h 65% left"));
        let x = u16::try_from(details.chars().position(|c| c == '7').unwrap()).unwrap();
        assert_eq!(buffer[(x, 1)].fg, ratatui::style::Color::Red);
        app.overlay = Overlay::SessionStatus;
        let popup = plain_text(&rendered(&mut app));
        assert!(popup.contains("ctx 756k/840k · stale · 5h 65% left"));
        assert!(popup.contains("Stale: the last allowance refresh failed or is overdue"));
    }

    #[test]
    fn welcome_centers_the_folder_and_shows_the_keys_for_help() {
        let mut app = App::new();
        app.set_launch_dir(Some("/tmp/sample".into()));
        for width in [27, 32, 44, 60, 80, 118] {
            let text = plain_text(&rendered_at(&mut app, width, 24));
            let rows: Vec<_> = text.lines().map(str::trim_end).collect();
            if width == 60 {
                println!("{text}");
            }
            let centered = |s: &str| format!("{s:^w$}", w = usize::from(width));
            assert_eq!(rows[8], centered("| (_| | | | (__ ").trim_end());
            assert_eq!(rows[12], centered("autonomous robotic core").trim_end());
            assert_eq!(rows[14], centered("sample · Esc ? help").trim_end());
            assert!(!text.contains("Ctrl-P sessions"));
        }
        app.on_paste("why?");
        app.on_key(key(KeyCode::Esc));
        assert!(plain_text(&rendered(&mut app)).contains("sample · ? help"));
        app.on_key(key(KeyCode::Char('?')));
        let popup = plain_text(&rendered(&mut app));
        assert!(popup.contains(":model") && !popup.contains("autonomous robotic core"));
        app.on_key(key(KeyCode::Esc));
        app.on_key(key(KeyCode::Char('i')));
        let restored = plain_text(&rendered(&mut app));
        assert!(restored.contains("sample · Esc ? help") && restored.contains("❯ why?"));
    }

    #[test]
    fn welcome_keeps_help_visible_in_a_wide_character_folder() {
        let mut app = App::new();
        app.set_launch_dir(Some("/tmp/漢字漢字漢字漢字".into()));
        let narrow = rendered_at(&mut app, 27, 24);
        for (x, symbol) in [(2, "漢"), (4, "字"), (6, "漢"), (8, "字"), (10, "…")] {
            assert_eq!(narrow[(x, 14)].symbol(), symbol);
        }
        assert!(plain_text(&narrow).contains("… · Esc ? help"));
        let short = plain_text(&rendered_at(&mut app, 60, 10));
        assert!(short.contains("New session") && !short.contains("autonomous robotic core"));
    }

    #[test]
    fn composer_keeps_the_draft_and_drops_whole_hints() {
        let mut app = working_session();
        app.set_launch_dir(Some("/tmp/sample".into()));
        app.on_paste("fix the parser");
        let buffer = rendered_at(&mut app, 60, 12);
        let text = plain_text(&buffer);
        println!("{text}");
        assert!(!text.contains("sample"));
        assert_eq!(text.matches("arc").count(), 1);
        assert!(text.contains(&format!(
            "  insert {} Esc normal · Tab model  \n  ❯ fix the parser",
            "─".repeat(26)
        )));
        assert_eq!(buffer[(2, 10)].fg, ratatui::style::Color::Indexed(208));
        assert_eq!(buffer[(2, 11)].fg, buffer[(2, 10)].fg);
        let narrow = plain_text(&rendered_at(&mut app, 26, 12));
        assert!(narrow.contains("  insert ──── Esc normal  "));
        app.on_key(key(KeyCode::Esc));
        let normal = plain_text(&rendered_at(&mut app, 60, 12));
        println!("{normal}");
        assert!(normal.contains("  normal ─") && normal.contains("i insert · ? help"));
        app.on_key(key(KeyCode::Char('d')));
        assert!(plain_text(&rendered(&mut app)).contains("  normal d ─"));
        app.on_key(key(KeyCode::Esc));
        assert_eq!(app.input, "fix the parser");
    }

    #[test]
    fn draft_word_edits_show_the_pending_operator_and_restore_the_mode() {
        let mut app = working_session();
        app.on_paste("fix the typo");
        app.on_key(key(KeyCode::Esc));
        for c in "0c".chars() {
            app.on_key(key(KeyCode::Char(c)));
        }
        assert!(plain_text(&rendered(&mut app)).contains("normal c ─"));
        app.on_key(key(KeyCode::Esc));
        assert_eq!(app.input, "fix the typo");
        for c in "dwcwthis".chars() {
            app.on_key(key(KeyCode::Char(c)));
        }
        let text = plain_text(&rendered_at(&mut app, 60, 12));
        println!("{text}");
        assert!(text.contains("insert ─") && text.contains("❯ this typo"));
    }

    #[test]
    fn composer_streaming_counters_live_in_status_and_escape_still_stops() {
        let mut app = working_session();
        app.on_paste("continue");
        app.on_key(key(KeyCode::Enter));
        app.on_net(NetEvent::Accepted {
            session_id: "code".into(),
        });
        app.on_net(NetEvent::Delta("response".into()));
        let text = plain_text(&rendered_at(&mut app, 60, 14));
        println!("{text}");
        assert!(text.contains("─ Esc ×2 stop  ") && !text.contains("~2 tok"));
        app.on_key(key(KeyCode::Esc));
        assert!(plain_text(&rendered(&mut app)).contains("─ Esc stop  "));
        app.on_key(key(KeyCode::Char('U')));
        let popup = plain_text(&rendered(&mut app));
        println!("{popup}");
        assert!(popup.contains("Streaming: ") && popup.contains("s · ~2 tok"));
        app.on_key(key(KeyCode::Esc));
        assert!(matches!(
            app.on_key(key(KeyCode::Esc)),
            Some(Command::CancelTurn { .. })
        ));
    }

    #[test]
    fn composer_tracks_the_active_prompt_and_notices() {
        let mut app = working_session();
        app.on_key(key(KeyCode::Esc));
        for (c, label, hint) in [
            ('v', "visual", "y yank"),
            ('/', "search", "Enter search"),
            (':', "command", "Enter run"),
        ] {
            app.on_key(key(KeyCode::Char(c)));
            let text = plain_text(&rendered(&mut app));
            assert!(
                text.contains(&format!("  {label} ─")) && text.contains(hint),
                "{text}"
            );
            app.on_key(key(KeyCode::Esc));
        }
        app.on_key(key(KeyCode::Char('s')));
        app.on_key(key(KeyCode::Char('/')));
        let text = plain_text(&rendered(&mut app));
        assert!(text.contains("  filter ─") && text.contains("Enter open · Esc back"));
        app.on_key(key(KeyCode::Esc));
        app.on_key(key(KeyCode::Esc));
        app.last_error = Some("request failed".into());
        app.yank_note = Some("yanked".into());
        assert!(plain_text(&rendered(&mut app)).contains("request failed · yanked"));
    }

    #[test]
    fn the_picker_renders_flat_recency_and_the_filter_hint() {
        let mut app = App::new();
        app.sessions = vec![
            plain_session("old", "older thread"),
            plain_session("new", "newer thread"),
        ];
        app.overlay = Overlay::Picker(Picker {
            selected: 1,
            filtering: false,
        });

        let text = plain_text(&rendered(&mut app));
        assert!(text.contains(" sessions "), "{text}");
        assert!(text.contains("new session"), "{text}");
        assert!(text.contains("older thread"), "{text}");
        assert!(text.contains("/ filter · Enter open"), "{text}");
        assert!(!text.contains("tree"), "{text}");
    }

    #[test]
    fn the_help_popup_lists_core_commands_only() {
        let mut app = App::new();
        app.on_key(key(KeyCode::Esc));
        app.on_key(key(KeyCode::Char('?')));
        let text = plain_text(&rendered(&mut app));
        println!("{text}");
        assert!(
            text.contains(":model") && text.contains(":compact") && text.contains("toggle steps")
        );
        assert!(!text.contains("cw / dw") && !text.contains("cc / dd"));
    }
}
