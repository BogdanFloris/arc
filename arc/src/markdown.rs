use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};
use textwrap::core::display_width;

use crate::{syntax, theme};

const CODE_INDENT: &str = "    ";

const MARKER_OPEN: char = '\u{e200}';
const MARKER_SEPARATOR: char = '\u{e202}';
const MARKER_CLOSE: char = '\u{e201}';

#[derive(Default)]
pub struct Rendered {
    pub rows: Vec<Line<'static>>,
    pub copies: Vec<(usize, String)>,
}

pub fn render(text: &str, width: usize, visual: bool) -> Rendered {
    let mut rendered = Rendered::default();
    render_lines(
        &mut rendered,
        &text.split('\n').collect::<Vec<_>>(),
        width,
        visual,
        0,
    );
    rendered
}

fn render_lines(rendered: &mut Rendered, lines: &[&str], width: usize, visual: bool, depth: usize) {
    let base = theme::PLAIN;
    let first = rendered.rows.len();
    let mut at = 0;
    while at < lines.len() {
        let raw = lines[at];
        if let Some((fence, info)) = fence_info(raw) {
            let rest = &lines[at + 1..];
            let end = rest.iter().position(|line| closes(line, fence));
            let body = &rest[..end.unwrap_or(rest.len())];
            let tag = info
                .trim()
                .split([',', ' ', '\t'])
                .next()
                .unwrap_or_default();
            let (title, language) = if tag.is_empty() {
                ("code", syntax::sniff(body))
            } else {
                (tag, syntax::language(tag))
            };
            let mut header = Line::styled(format!("  {title}"), theme::DIM);
            let hint = if visual { "copy" } else { "v · copy" };
            let gap = width.saturating_sub(header.width() + display_width(hint));
            if end.is_some() && gap > 0 && !matches!(body, [] | ["" | "\r"]) {
                header.push_span(" ".repeat(gap));
                header.push_span(hint);
                if visual {
                    let mut source = body.join("\n");
                    if source.ends_with('\r') {
                        source.pop();
                    }
                    rendered.copies.push((rendered.rows.len(), source));
                }
            }
            rendered.rows.push(header);
            let mut carry = syntax::Carry::None;
            for raw in body {
                carry = push_code(&mut rendered.rows, raw, width, language, carry);
            }
            at += 1 + body.len() + usize::from(end.is_some());
            continue;
        }
        let out = &mut rendered.rows;
        if let Some((body, span)) = math_block(lines, at) {
            for line in body {
                wrap_into(
                    out,
                    vec![(line, theme::CODE)],
                    width,
                    Indent {
                        initial: CODE_INDENT,
                        hanging: CODE_INDENT,
                        style: theme::CODE,
                    },
                );
            }
            at += span;
            continue;
        }
        if let Some(span) = table_span(lines, at) {
            push_table(out, &lines[at..at + span], width, base);
            at += span;
            continue;
        }
        let line = raw.trim_end();
        if line.trim().is_empty() {
            out.push(Line::default());
        } else if let Some(rule) = horizontal_rule(line, width) {
            out.push(rule);
        } else if let Some((style, rest)) = heading(line) {
            if out.len() > first && out.last().is_some_and(|row| !row.spans.is_empty()) {
                out.push(Line::default());
            }
            wrap_into(out, inline(rest, style), width, Indent::none());
        } else if depth < 16 && width > 2 && blockquote(line).is_some() {
            let quoted: Vec<_> = lines[at..].iter().map_while(|s| blockquote(s)).collect();
            at += quoted.len();
            quote_rows(rendered, &quoted, width - 2, visual, depth + 1);
            continue;
        } else if let Some((marker, rest)) = list_item(line) {
            let hanging = " ".repeat(display_width(&marker));
            let mut spans = vec![(marker, theme::MARKER)];
            spans.extend(inline(rest, base));
            wrap_into(
                out,
                spans,
                width,
                Indent {
                    initial: "",
                    hanging: &hanging,
                    style: base,
                },
            );
        } else {
            wrap_into(out, inline(line, base), width, Indent::none());
        }
        at += 1;
    }
}

fn fence_info(line: &str) -> Option<(&str, &str)> {
    let line = line.trim_start();
    let mark = line.chars().next().filter(|c| matches!(c, '`' | '~'))?;
    let info = line.trim_start_matches(mark);
    let length = line.len() - info.len();
    (length >= 3).then(|| line.split_at(length))
}

fn closes(line: &str, fence: &str) -> bool {
    line.trim_start()
        .strip_prefix(fence)
        .is_some_and(|rest| rest.trim_end().bytes().all(|b| b == fence.as_bytes()[0]))
}

fn push_code(
    out: &mut Vec<Line<'static>>,
    raw: &str,
    width: usize,
    language: syntax::Language,
    carry: syntax::Carry,
) -> syntax::Carry {
    let room = width.saturating_sub(2).max(2);
    let mut expanded = String::new();
    let mut column = 0;
    for part in raw.trim_end_matches('\r').split_inclusive('\t') {
        if let Some(head) = part.strip_suffix('\t') {
            expanded.push_str(head);
            column += display_width(head);
            let spaces = 4 - column % 4;
            expanded.push_str(&" ".repeat(spaces));
            column += spaces;
        } else {
            expanded.push_str(part);
        }
    }
    let (spans, carry) = syntax::highlight(&expanded, language, carry);
    let line = Line::from(
        spans
            .into_iter()
            .map(|(text, style)| Span::styled(text, style))
            .collect::<Vec<_>>(),
    );
    let cells: Vec<_> = line.styled_graphemes(Style::default()).collect();
    let mut rest = cells.as_slice();
    let mut gutter = "│ ";
    loop {
        let mut used = 0;
        let mut boundary = 0;
        let mut take = 0;
        let mut word = false;
        for cell in rest {
            used += Span::raw(cell.symbol).width();
            if used > room {
                break;
            }
            take += 1;
            if cell.symbol != " " {
                word = true;
            } else if word {
                boundary = take;
            }
        }
        if take < rest.len() && rest[take].symbol != " " && boundary > 0 {
            take = boundary;
        }
        let mut row = Line::from(Span::styled(gutter, theme::DIM));
        for run in rest[..take].chunk_by(|a, b| a.style == b.style) {
            let text = run.iter().map(|cell| cell.symbol).collect::<String>();
            row.push_span(Span::styled(text, run[0].style));
        }
        out.push(row);
        if take == rest.len() || take == 0 {
            break;
        }
        rest = &rest[take..];
        if word && rest[0].symbol == " " {
            rest = &rest[1..];
            if rest.is_empty() {
                break;
            }
        }
        gutter = "↳ ";
    }
    carry
}

const CELL_GAP: &str = "  ";

const CELL_FLOOR: usize = 3;

fn table_span(lines: &[&str], at: usize) -> Option<usize> {
    row_cells(lines[at])?;
    if !lines
        .get(at + 1)
        .copied()
        .and_then(row_cells)
        .is_some_and(|cells| {
            cells.iter().all(|cell| {
                let dashes = cell.trim_start_matches(':').trim_end_matches(':');
                !dashes.is_empty() && dashes.chars().all(|c| c == '-')
            })
        })
    {
        return None;
    }
    let rows = lines[at..]
        .iter()
        .take_while(|line| row_cells(line).is_some())
        .count();
    Some(rows)
}

fn row_cells(line: &str) -> Option<Vec<String>> {
    let trimmed = line.trim();
    let body = trimmed.strip_prefix('|')?;
    let body = body.strip_suffix('|').unwrap_or(body);
    Some(body.split('|').map(|cell| cell.trim().to_owned()).collect())
}

fn push_table(out: &mut Vec<Line<'static>>, lines: &[&str], width: usize, base: Style) {
    let rows: Vec<Vec<String>> = lines
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != 1)
        .filter_map(|(_, line)| row_cells(line))
        .collect();
    let columns = rows.iter().map(Vec::len).max().unwrap_or(0);
    if columns == 0 {
        return;
    }

    let styled: Vec<Vec<Vec<(String, Style)>>> = rows
        .iter()
        .enumerate()
        .map(|(i, row)| {
            let style = if i == 0 {
                base.patch(theme::STRONG)
            } else {
                base
            };
            (0..columns)
                .map(|col| inline(row.get(col).map_or("", String::as_str), style))
                .collect()
        })
        .collect();

    let mut widths: Vec<usize> = (0..columns)
        .map(|col| {
            styled
                .iter()
                .map(|row| segments_width(&row[col]))
                .max()
                .unwrap_or(0)
        })
        .collect();
    let gaps = CELL_GAP.len() * (columns - 1);
    while widths.iter().sum::<usize>() + gaps > width {
        let widest = (0..columns).max_by_key(|&col| widths[col]).unwrap_or(0);
        if widths[widest] <= CELL_FLOOR {
            break;
        }
        widths[widest] -= 1;
    }

    for (i, row) in styled.iter().enumerate() {
        push_row(out, row, &widths);
        if i == 0 {
            let rule = widths
                .iter()
                .map(|w| "-".repeat(*w))
                .collect::<Vec<_>>()
                .join(CELL_GAP);
            out.push(Line::styled(rule, theme::MARKER));
        }
    }
}

fn push_row(out: &mut Vec<Line<'static>>, row: &[Vec<(String, Style)>], widths: &[usize]) {
    let cells: Vec<Vec<Vec<(String, Style)>>> = row
        .iter()
        .zip(widths)
        .map(|(cell, w)| wrap_cell(cell, *w))
        .collect();
    let height = cells.iter().map(Vec::len).max().unwrap_or(0).max(1);

    for line in 0..height {
        let mut spans: Vec<Span<'static>> = Vec::new();
        for (col, cell) in cells.iter().enumerate() {
            let filled = match cell.get(line) {
                Some(segments) => {
                    let used = segments_width(segments);
                    spans.extend(
                        segments
                            .iter()
                            .map(|(text, style)| Span::styled(text.clone(), *style)),
                    );
                    used
                }
                None => 0,
            };
            if col + 1 < cells.len() {
                let pad = widths[col].saturating_sub(filled) + CELL_GAP.len();
                spans.push(Span::raw(" ".repeat(pad)));
            }
        }
        out.push(Line::from(spans));
    }
}

fn wrap_cell(segments: &[(String, Style)], width: usize) -> Vec<Vec<(String, Style)>> {
    let mut lines: Vec<Vec<(String, Style)>> = Vec::new();
    let mut current: Vec<(String, Style)> = Vec::new();
    let mut col = 0;

    for word in split_words(segments.to_vec()) {
        let word_width: usize = word.iter().map(|(text, _)| display_width(text)).sum();
        if !current.is_empty() && col + 1 + word_width > width {
            lines.push(std::mem::take(&mut current));
            col = 0;
        } else if !current.is_empty() {
            current.push((" ".to_owned(), Style::new()));
            col += 1;
        }
        col += word_width;
        current.extend(word);
    }
    if !current.is_empty() {
        lines.push(current);
    }
    lines
}

fn segments_width(segments: &[(String, Style)]) -> usize {
    segments.iter().map(|(text, _)| display_width(text)).sum()
}

fn horizontal_rule(line: &str, width: usize) -> Option<Line<'static>> {
    let trimmed = line.trim();
    let marker = trimmed.chars().next()?;
    let is_rule = matches!(marker, '-' | '*' | '_')
        && trimmed.len() >= 3
        && trimmed.chars().all(|c| c == marker);
    is_rule.then(|| Line::styled("─".repeat(width.min(12)), theme::DIM))
}

fn heading(line: &str) -> Option<(Style, &str)> {
    let hashes = line.chars().take_while(|c| *c == '#').count();
    if hashes == 0 || hashes > 6 {
        return None;
    }
    let rest = line[hashes..].strip_prefix(' ')?;
    let style = match hashes {
        1 | 2 => theme::HEADING,
        3 => theme::STRONG,
        _ => theme::STRONG.patch(theme::EMPHASIS),
    };
    Some((style, rest.trim_start()))
}

fn blockquote(line: &str) -> Option<&str> {
    let rest = line.trim_start().strip_prefix('>')?;
    Some(rest.strip_prefix(' ').unwrap_or(rest))
}

fn quote_rows(rendered: &mut Rendered, lines: &[&str], width: usize, visual: bool, depth: usize) {
    let alert = match lines[0].trim() {
        "[!NOTE]" => Some(("Note", Color::Cyan)),
        "[!TIP]" => Some(("Tip", Color::Green)),
        "[!IMPORTANT]" => Some(("Important", Color::Magenta)),
        "[!WARNING]" => Some(("Warning", Color::Yellow)),
        "[!CAUTION]" => Some(("Caution", Color::Red)),
        _ => None,
    };
    let first = rendered.rows.len();
    if let Some((title, color)) = alert {
        rendered
            .rows
            .push(Line::styled(title, theme::STRONG.fg(color)));
    }
    render_lines(
        rendered,
        &lines[usize::from(alert.is_some())..],
        width,
        visual,
        depth,
    );
    let rows = &mut rendered.rows[first..];
    if let Some((_, color)) = alert {
        for row in rows {
            row.spans
                .insert(0, Span::styled("│ ", Style::new().fg(color)));
        }
    } else {
        let mut first = true;
        for row in rows {
            if !row.spans.is_empty() {
                let prefix = if first {
                    Span::styled("“ ", theme::QUOTE)
                } else {
                    Span::raw("  ")
                };
                row.spans.insert(0, prefix);
                first = false;
            }
        }
    }
}

fn list_item(line: &str) -> Option<(String, &str)> {
    let indent = line.len() - line.trim_start().len();
    let body = &line[indent..];
    let pad = &line[..indent];

    if let Some(rest) = body
        .strip_prefix("- ")
        .or_else(|| body.strip_prefix("* "))
        .or_else(|| body.strip_prefix("+ "))
    {
        return Some((format!("{pad}- "), rest.trim_start()));
    }

    let digits = body.chars().take_while(char::is_ascii_digit).count();
    if digits > 0 {
        let rest = body[digits..].strip_prefix(". ")?;
        let number = &body[..digits];
        return Some((format!("{pad}{number}. "), rest.trim_start()));
    }
    None
}

fn inline(line: &str, base: Style) -> Vec<(String, Style)> {
    let mut out: Vec<(String, Style)> = Vec::new();
    let mut plain = String::new();
    let mut rest = line;

    while !rest.is_empty() {
        let taken = if let Some(escaped) = escape(rest) {
            plain.push(escaped);
            2
        } else if let Some((text, url, len)) = link(rest) {
            flush(&mut out, &mut plain, base);
            out.push((text.to_owned(), base.patch(theme::LINK)));
            out.push((format!(" ({url})"), theme::DIM));
            len
        } else if let Some((body, len)) = delimited(rest, "`") {
            flush(&mut out, &mut plain, base);
            out.push((body.to_owned(), theme::CODE));
            len
        } else if let Some(len) = marker_run(rest) {
            len
        } else if let Some((body, len)) = inline_math(rest) {
            flush(&mut out, &mut plain, base);
            out.push((body, theme::CODE));
            len
        } else if let Some((body, len)) = delimited(rest, "**") {
            flush(&mut out, &mut plain, base);
            out.push((body.to_owned(), base.patch(theme::STRONG)));
            len
        } else if let Some((body, len)) = delimited(rest, "*") {
            flush(&mut out, &mut plain, base);
            out.push((body.to_owned(), base.patch(theme::EMPHASIS)));
            len
        } else {
            let c = rest.chars().next().expect("rest is not empty");
            plain.push(c);
            c.len_utf8()
        };
        rest = &rest[taken..];
    }
    flush(&mut out, &mut plain, base);
    out
}

fn link(rest: &str) -> Option<(&str, &str, usize)> {
    let after = rest.strip_prefix('[')?;
    let close = after.find(']')?;
    let text = &after[..close];
    let tail = after[close + 1..].strip_prefix('(')?;
    let end = tail.find(')')?;
    let url = &tail[..end];
    (!text.is_empty() && !text.contains('[') && !url.is_empty() && !url.contains(' ')).then_some((
        text,
        url,
        close + end + 4,
    ))
}

fn escape(rest: &str) -> Option<char> {
    let after = rest.strip_prefix('\\')?;
    let c = after.chars().next()?;
    matches!(c, '*' | '`' | '_' | '\\' | '#' | '>' | '-' | '$').then_some(c)
}

fn delimited<'a>(rest: &'a str, mark: &str) -> Option<(&'a str, usize)> {
    let after = rest.strip_prefix(mark)?;
    if after.starts_with(mark) {
        return None;
    }
    let end = after.find(mark)?;
    (end > 0).then(|| (&after[..end], mark.len() * 2 + end))
}

fn flush(out: &mut Vec<(String, Style)>, plain: &mut String, base: Style) {
    if !plain.is_empty() {
        out.push((std::mem::take(plain), base));
    }
}

fn marker_run(rest: &str) -> Option<usize> {
    let after = rest.strip_prefix(MARKER_OPEN)?;
    let close = after.find(MARKER_CLOSE)?;
    let kind = after[..close].split(MARKER_SEPARATOR).next().unwrap_or("");
    (kind.trim() == "cite").then(|| MARKER_OPEN.len_utf8() + close + MARKER_CLOSE.len_utf8())
}

fn inline_math(rest: &str) -> Option<(String, usize)> {
    for (open, close) in [("\\(", "\\)"), ("\\[", "\\]")] {
        if let Some(body) = rest.strip_prefix(open) {
            let end = body.find(close)?;
            let source = &body[..end];
            return (!source.trim().is_empty())
                .then(|| (plain_math(source), open.len() + end + close.len()));
        }
    }
    let body = rest.strip_prefix('$')?;
    if let Some(display) = body.strip_prefix('$') {
        let end = display.find("$$")?;
        let source = &display[..end];
        return (!source.trim().is_empty()).then(|| (plain_math(source), 2 + 2 + end));
    }
    if body.chars().next()?.is_whitespace() {
        return None;
    }
    let end = body.find('$')?;
    let source = &body[..end];
    // edge spaces and no math keep currency literal
    if source.chars().next_back()?.is_whitespace()
        || !source
            .chars()
            .any(|c| c.is_alphabetic() || matches!(c, '\\' | '_' | '^'))
    {
        return None;
    }
    Some((plain_math(source), 2 + end))
}

fn math_block(lines: &[&str], at: usize) -> Option<(Vec<String>, usize)> {
    let trimmed = lines[at].trim();
    let close = if trimmed.starts_with("\\[") {
        "\\]"
    } else if trimmed.starts_with("$$") {
        "$$"
    } else {
        return None;
    };
    let body = &trimmed[2..];
    if let Some(end) = body.find(close) {
        if !body[end + close.len()..].trim().is_empty() {
            return None;
        }
        return Some((vec![plain_math(&body[..end])], 1));
    }
    let mut body = vec![plain_math(body)];
    for (offset, line) in lines[at + 1..].iter().enumerate() {
        let line = line.trim();
        if let Some(end) = line.find(close) {
            if !line[end + close.len()..].trim().is_empty() {
                return None;
            }
            body.push(plain_math(&line[..end]));
            while body.first().is_some_and(String::is_empty) {
                body.remove(0);
            }
            while body.last().is_some_and(String::is_empty) {
                body.pop();
            }
            return Some((body, offset + 2));
        }
        body.push(plain_math(line));
    }
    None
}

const MATH_SYMBOLS: &[(&str, &str)] = &[
    ("cdot", "·"),
    ("times", "×"),
    ("pm", "±"),
    ("le", "≤"),
    ("leq", "≤"),
    ("ge", "≥"),
    ("geq", "≥"),
    ("ne", "≠"),
    ("neq", "≠"),
    ("approx", "≈"),
    ("to", "→"),
    ("infty", "∞"),
    ("sum", "Σ"),
    ("int", "∫"),
    ("ldots", "…"),
    ("dots", "…"),
    ("alpha", "α"),
    ("beta", "β"),
    ("gamma", "γ"),
    ("delta", "δ"),
    ("theta", "θ"),
    ("lambda", "λ"),
    ("mu", "μ"),
    ("pi", "π"),
    ("sigma", "σ"),
    ("phi", "φ"),
    ("omega", "ω"),
];

// terminal fallback only: no positioning, no full TeX
fn plain_math(source: &str) -> String {
    let mut out = String::new();
    let mut rest = source.trim();
    while let Some(c) = rest.chars().next() {
        if c == '\\' {
            let after = &rest[1..];
            let name_len = after
                .char_indices()
                .find(|(_, c)| !c.is_ascii_alphabetic())
                .map_or(after.len(), |(at, _)| at);
            if name_len == 0 {
                let Some(symbol) = after.chars().next() else {
                    break;
                };
                match symbol {
                    ',' | ';' | ':' | '!' | ' ' => out.push(' '),
                    '[' | ']' | '(' | ')' => {}
                    _ => {
                        out.push('\\');
                        out.push(symbol);
                    }
                }
                rest = &after[symbol.len_utf8()..];
                continue;
            }
            let (name, tail) = after.split_at(name_len);
            rest = tail;
            match name {
                "left" | "right" => {}
                "quad" => out.push_str("  "),
                "qquad" => out.push_str("    "),
                "text" | "mathrm" | "operatorname" | "mathit" => {
                    if let Some((inner, tail)) = brace_group(rest) {
                        out.push_str(inner.trim());
                        rest = tail;
                    } else {
                        out.push_str(name);
                    }
                }
                "sqrt" => {
                    if let Some((inner, tail)) = brace_group(rest) {
                        out.push_str("sqrt(");
                        out.push_str(&plain_math(inner));
                        out.push(')');
                        rest = tail;
                    } else {
                        out.push_str(name);
                    }
                }
                // unknown macros stay verbatim; a guess would misread them
                _ => {
                    if let Some((_, symbol)) =
                        MATH_SYMBOLS.iter().find(|(command, _)| *command == name)
                    {
                        out.push_str(symbol);
                    } else {
                        out.push('\\');
                        out.push_str(name);
                    }
                }
            }
            continue;
        }
        if c == '_' || c == '^' {
            if let Some((inner, tail)) = brace_group(&rest[c.len_utf8()..]) {
                if c == '^' {
                    out.push('^');
                }
                out.push('[');
                out.push_str(&plain_math(inner));
                out.push(']');
                rest = tail;
                continue;
            }
        }
        out.push(c);
        rest = &rest[c.len_utf8()..];
    }
    out.trim().to_owned()
}

fn brace_group(rest: &str) -> Option<(&str, &str)> {
    let body = rest.strip_prefix('{')?;
    let mut depth = 0usize;
    for (at, c) in body.char_indices() {
        match c {
            '{' => depth += 1,
            '}' if depth == 0 => return Some((&body[..at], &body[at + 1..])),
            '}' => depth -= 1,
            _ => {}
        }
    }
    None
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Citations {
    // provider reference id to 1-based source number
    pub refs: Vec<(String, usize)>,
    // byte start, byte end, 1-based source number
    pub spans: Vec<(usize, usize, usize)>,
}

// numbered refs replace cite markers outside code
pub(crate) fn cite(text: &str, citations: &Citations) -> String {
    cite_from(text, citations, 0)
}

// base is this block's offset in the spans' message
pub(crate) fn cite_from(text: &str, citations: &Citations, base: usize) -> String {
    let code = code_spans(text);
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    let groups = groups(citations);
    let mut cited = vec![false; groups.len()];
    let mut runs: Vec<(usize, usize)> = Vec::new();
    let mut at = 0;
    while let Some(open) = text[at..].find(MARKER_OPEN) {
        let start = at + open;
        let body = start + MARKER_OPEN.len_utf8();
        let Some(close) = text[body..].find(MARKER_CLOSE) else {
            break;
        };
        let end = body + close + MARKER_CLOSE.len_utf8();
        let inner = &text[body..body + close];
        let (kind, ids) = inner.split_once(MARKER_SEPARATOR).unwrap_or((inner, ""));
        if code.iter().any(|(from, to)| *from <= start && end <= *to) {
            at = end;
            continue;
        }
        runs.push((start, end));
        if kind.trim() != "cite" {
            at = end;
            continue;
        }
        for (index, (from, to, _)) in groups.iter().enumerate() {
            if *from <= base + start && base + end <= *to {
                cited[index] = true;
            }
        }
        edits.push((
            start,
            end,
            replacement(citations, &groups, ids, base + start, base + end),
        ));
        at = end;
    }

    for (index, (start, end, numbers)) in groups.iter().enumerate() {
        if cited[index] || start >= end || *start < base || *end > base + text.len() {
            continue;
        }
        let (start, end) = (*start - base, *end - base);
        if !text.is_char_boundary(start) || !text.is_char_boundary(end) {
            continue;
        }
        if text[start..end].trim().is_empty() {
            continue;
        }
        if code.iter().any(|(from, to)| *from <= end && end <= *to) {
            continue;
        }
        if runs.iter().any(|(from, to)| *from < end && end < *to) {
            continue;
        }
        let marker = format!("[{}]", join_numbers(numbers));
        if edits
            .iter()
            .any(|(from, to, text)| *from == end && *to == end && *text == marker)
        {
            continue;
        }
        edits.push((end, end, marker));
    }

    edits.sort_by(|a, b| b.0.cmp(&a.0).then(b.1.cmp(&a.1)));
    let mut out = text.to_owned();
    for (start, end, text) in edits {
        if start <= end
            && end <= out.len()
            && out.is_char_boundary(start)
            && out.is_char_boundary(end)
        {
            out.replace_range(start..end, &text);
        }
    }
    out
}

// one span can cite several sources
fn groups(citations: &Citations) -> Vec<(usize, usize, Vec<usize>)> {
    let mut groups: Vec<(usize, usize, Vec<usize>)> = Vec::new();
    for (start, end, number) in &citations.spans {
        match groups
            .iter_mut()
            .find(|(from, to, _)| from == start && to == end)
        {
            Some((_, _, numbers)) => {
                if !numbers.contains(number) {
                    numbers.push(*number);
                }
            }
            None => groups.push((*start, *end, vec![*number])),
        }
    }
    groups
}

fn join_numbers(numbers: &[usize]) -> String {
    numbers
        .iter()
        .map(usize::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn replacement(
    citations: &Citations,
    groups: &[(usize, usize, Vec<usize>)],
    ids: &str,
    start: usize,
    end: usize,
) -> String {
    let mut numbers: Vec<usize> = Vec::new();
    let mut unresolved = false;
    for id in ids
        .split(MARKER_SEPARATOR)
        .map(str::trim)
        .filter(|id| !id.is_empty())
    {
        let found = resolve(citations, groups, id, start, end);
        if found.is_empty() {
            unresolved = true;
        }
        for number in found {
            if !numbers.contains(&number) {
                numbers.push(number);
            }
        }
    }
    let mut text = if numbers.is_empty() {
        String::new()
    } else {
        format!("[{}]", join_numbers(&numbers))
    };
    if unresolved || text.is_empty() {
        text.push_str("[source unavailable]");
    }
    text
}

fn resolve(
    citations: &Citations,
    groups: &[(usize, usize, Vec<usize>)],
    id: &str,
    start: usize,
    end: usize,
) -> Vec<usize> {
    let mut found: Vec<usize> = citations
        .refs
        .iter()
        .filter(|(name, _)| name == id)
        .map(|(_, number)| *number)
        .collect();
    if !found.is_empty() {
        found.sort_unstable();
        found.dedup();
        return found;
    }
    for (from, to, numbers) in groups {
        if *from <= start && end <= *to {
            found.extend(numbers.iter().copied());
        }
    }
    found.sort_unstable();
    found.dedup();
    found
}

fn code_spans(text: &str) -> Vec<(usize, usize)> {
    let mut spans = Vec::new();
    let mut offset = 0;
    let mut fenced: Option<(usize, &str)> = None;
    for line in text.split('\n') {
        let start = offset;
        offset += line.len() + 1;
        if let Some((from, fence)) = fenced {
            if closes(line, fence) {
                spans.push((from, offset.min(text.len())));
                fenced = None;
            }
            continue;
        }
        if let Some((fence, _)) = fence_info(line) {
            fenced = Some((start, fence));
            continue;
        }
        let mut rest = line;
        while let Some(backtick) = rest.find('`') {
            let consumed = start + line.len() - rest.len() + backtick;
            let Some((_, len)) = delimited(&rest[backtick..], "`") else {
                rest = &rest[backtick + 1..];
                continue;
            };
            spans.push((consumed, consumed + len));
            rest = &rest[backtick + len..];
        }
    }
    if let Some((from, _)) = fenced {
        spans.push((from, text.len()));
    }
    spans
}

#[derive(Clone, Copy)]
struct Indent<'a> {
    initial: &'a str,
    hanging: &'a str,
    style: Style,
}

impl Indent<'_> {
    fn none() -> Self {
        Self {
            initial: "",
            hanging: "",
            style: Style::new(),
        }
    }
}

fn wrap_into(
    out: &mut Vec<Line<'static>>,
    segments: Vec<(String, Style)>,
    width: usize,
    indent: Indent<'_>,
) {
    let words = split_words(segments);
    if words.is_empty() {
        out.push(Line::default());
        return;
    }

    let mut spans: Vec<Span<'static>> = Vec::new();
    let mut col = 0;
    let mut first_on_line = true;
    let mut prefix = indent.initial;

    for word in words {
        let word_width: usize = word.iter().map(|(text, _)| display_width(text)).sum();
        if first_on_line {
            if !prefix.is_empty() {
                spans.push(Span::styled(prefix.to_owned(), indent.style));
                col += display_width(prefix);
            }
        } else if col + 1 + word_width > width {
            out.push(Line::from(std::mem::take(&mut spans)));
            prefix = indent.hanging;
            col = display_width(prefix);
            if !prefix.is_empty() {
                spans.push(Span::styled(prefix.to_owned(), indent.style));
            }
        } else {
            spans.push(Span::raw(" "));
            col += 1;
        }
        for (text, style) in word {
            col += display_width(&text);
            spans.push(Span::styled(text, style));
        }
        first_on_line = false;
    }
    if !spans.is_empty() {
        out.push(Line::from(spans));
    }
}

fn split_words(segments: Vec<(String, Style)>) -> Vec<Vec<(String, Style)>> {
    let mut words = Vec::new();
    let mut current: Vec<(String, Style)> = Vec::new();

    for (text, style) in segments {
        let mut rest = text.as_str();
        while !rest.is_empty() {
            let Some(at) = rest.find(char::is_whitespace) else {
                current.push((rest.to_owned(), style));
                break;
            };
            if at > 0 {
                current.push((rest[..at].to_owned(), style));
            }
            if !current.is_empty() {
                words.push(std::mem::take(&mut current));
            }
            let skipped = rest[at..]
                .find(|c: char| !c.is_whitespace())
                .map_or(rest.len(), |i| at + i);
            rest = &rest[skipped..];
        }
    }
    if !current.is_empty() {
        words.push(current);
    }
    words
}

#[cfg(test)]
mod tests {
    use super::*;
    use expect_test::expect;

    fn lines(src: &str, width: usize) -> String {
        text(src, width).join("\n")
    }

    fn text(text: &str, width: usize) -> Vec<String> {
        render(text, width, false)
            .rows
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    fn styles(text: &str, width: usize) -> Vec<(String, Style)> {
        render(text, width, false)
            .rows
            .into_iter()
            .flat_map(|line| line.spans)
            .map(|span| (span.content.into_owned(), span.style))
            .collect()
    }

    #[test]
    fn headings_keep_the_authors_spacing_and_emphasis() {
        let src = "Intro\n## Results\n\nFirst\n### Notes\nSecond\n\n---";
        assert_eq!(
            text(src, 40),
            [
                "Intro",
                "",
                "Results",
                "",
                "First",
                "",
                "Notes",
                "Second",
                "",
                "────────────"
            ]
        );
        assert_eq!(styles("## Results", 40)[0].1, theme::HEADING);
        assert_eq!(styles("### Notes", 40)[0].1, theme::STRONG);
        assert_eq!(lines("---", 8), "────────");
    }

    #[test]
    fn quotes_mark_the_start_not_every_wrapped_line() {
        assert_eq!(
            text("> short text\n> more\n>\n> again\n>> nest", 8),
            ["“ short", "  text", "  more", "", "  again", "  “ nest"]
        );
        let quoted = styles("> example", 32);
        assert_eq!(quoted[0].1, theme::QUOTE);
        assert_eq!(quoted[1].1, theme::PLAIN);
        assert_eq!(
            text("> [!WARNING]\n> Avoid this.", 32),
            ["│ Warning", "│ Avoid this."]
        );
        assert_eq!(
            text("```\n> literal\n---\n```", 20),
            ["  code      v · copy", "│ > literal", "│ ---"]
        );
    }

    #[test]
    fn a_paragraph_wraps_at_the_message_margin() {
        assert_eq!(
            text("one two three four five", 12),
            ["one two", "three four", "five"]
        );
    }

    #[test]
    fn inline_markup_becomes_style_not_punctuation() {
        assert_eq!(
            styles("a **b** `c` *d*", 40),
            [
                ("a".to_owned(), theme::PLAIN),
                (" ".to_owned(), Style::default()),
                ("b".to_owned(), theme::PLAIN.patch(theme::STRONG)),
                (" ".to_owned(), Style::default()),
                ("c".to_owned(), theme::CODE),
                (" ".to_owned(), Style::default()),
                ("d".to_owned(), theme::PLAIN.patch(theme::EMPHASIS)),
            ]
        );
    }

    #[test]
    fn escaped_markup_renders_literally() {
        expect!["a *not italic* b"].assert_eq(&lines(r"a \*not italic\* b", 40));
    }

    #[test]
    fn lists_normalise_their_markers_and_hang() {
        expect![[r#"
            - one
            - two
            - three"#]]
        .assert_eq(&lines("- one\n* two\n+ three", 40));
        assert_eq!(
            text("1. first item here\n2. second", 14),
            ["1. first item", "   here", "2. second"],
            "wrapped text aligns under the text, not the ordinal"
        );
    }

    #[test]
    fn code_copy_uses_only_complete_matching_fences() {
        let src = "````md\n```text\nhello\n```\n````\n~~~\nstill streaming";
        let rendered = render(src, 30, true);
        assert_eq!(rendered.copies, [(0, "```text\nhello\n```".to_owned())]);
        assert_eq!(
            rendered.rows.last().unwrap().to_string(),
            "│ still streaming"
        );
        assert!(render("```\nhello\n```", 8, true).copies.is_empty());
    }

    #[test]
    fn code_wraps_at_spaces_then_at_grapheme_boundaries() {
        let block = render(
            "```rust\nlet total = alpha + beta;\n界界界界界界界界界界\n```",
            16,
            true,
        );
        assert!(block.rows.iter().all(|line| line.width() <= 16));
        let rows: Vec<_> = block
            .rows
            .iter()
            .map(|r| r.to_string().trim_end().to_owned())
            .collect();
        assert_eq!(
            rows,
            [
                "  rust      copy",
                "│ let total =",
                "↳ alpha + beta;",
                "│ 界界界界界界界",
                "↳ 界界界"
            ]
        );
        let block = render("~~~rust\n// one two three four five\n~~~", 12, true);
        assert!(
            block.rows[2]
                .spans
                .iter()
                .skip(1)
                .all(|span| span.style == theme::SYN_COMMENT)
        );
        assert_eq!(
            text("```\ne\u{301}e\u{301}e\u{301}\n```", 4)[1..],
            ["│ e\u{301}e\u{301}", "↳ e\u{301}"]
        );
    }

    #[test]
    fn code_blocks_keep_their_columns() {
        assert_eq!(
            text("before\n```rust\nfn main() {}\n```\nafter", 40),
            [
                "before",
                "  rust                          v · copy",
                "│ fn main() {}",
                "after"
            ],
            "the fences themselves are not drawn"
        );
        assert_eq!(
            styles("```\nlet x = 1;\n```", 40)
                .into_iter()
                .find(|(s, _)| s == "let")
                .unwrap()
                .1,
            theme::SYN_KEYWORD,
            "an untagged block is sniffed, so `let` still reads as Rust"
        );
    }

    #[test]
    fn markup_inside_a_code_block_is_not_markup() {
        assert_eq!(text("```\nlet a = **b;\n```", 40)[1], "│ let a = **b;");
    }

    #[test]
    fn a_table_aligns_columns_under_a_bold_header_with_a_rule() {
        expect![[r#"
            Task    Status
            ------  ------
            fork    todo
            rewind  done"#]]
        .assert_eq(&lines(
            "| Task | Status |\n|---|---|\n| fork | todo |\n| rewind | done |",
            40,
        ));
        assert_eq!(
            styles("| Task | Status |\n|---|---|\n| fork | todo |", 40)[0].1,
            theme::PLAIN.patch(theme::STRONG),
            "the header row is bold"
        );
    }

    #[test]
    fn a_wide_table_wraps_cells_within_their_columns() {
        expect![[r#"
            Concept     ARC
            ----------  -----------------
            provenance  record level, not
                        derivation level
            intervals   implicit"#]]
        .assert_eq(&lines(
            "| Concept | ARC |\n|---|---|\n| provenance | record level, not derivation level |\n| intervals | implicit |",
            29,
        ));
    }

    #[test]
    fn a_link_renders_its_text_underlined_with_the_url_dimmed_beside_it() {
        expect!["the post (https://pwning.systems/x) says"]
            .assert_eq(&lines("the [post](https://pwning.systems/x) says", 60));
        let styled = styles("[post](https://a.b)", 60);
        assert_eq!(
            styled[0].1,
            theme::PLAIN.patch(theme::LINK),
            "text underlined"
        );
        assert_eq!(
            styled.last().expect("the url span").1,
            theme::DIM,
            "url dimmed"
        );
    }

    #[test]
    fn a_word_split_across_styles_stays_one_word() {
        assert_eq!(
            text("xxxxx **bo**ld", 8),
            ["xxxxx", "bold"],
            "the styled and plain halves wrap together"
        );
    }

    #[test]
    fn display_math_reads_as_plain_text_in_a_code_block() {
        assert_eq!(
            text(r"\[ x_{b,t} = E[\text{token}_{b,t}] + P[t] \]", 60),
            ["    x[b,t] = E[token[b,t]] + P[t]"]
        );
        assert_eq!(
            styles(r"\[ x_{b,t} + P[t] \]", 60)[0].1,
            theme::CODE,
            "terminal fallback, styled like code"
        );
        assert_eq!(
            text("$$\nx_{b,t} = E[\\text{token}_{b,t}]\n+ P[t]\n$$", 60),
            ["    x[b,t] = E[token[b,t]]", "    + P[t]"]
        );
    }

    #[test]
    fn inline_math_drops_its_delimiters_but_keeps_code_literal() {
        assert_eq!(
            lines(r"the value \(a_i\) counts", 40),
            "the value a_i counts"
        );
        assert_eq!(
            lines(r"the value \(a_{i}\) counts", 40),
            "the value a[i] counts"
        );
        assert_eq!(
            lines("the value $a_{i}$ counts", 40),
            "the value a[i] counts"
        );
        expect!["$a_i$ counts"].assert_eq(&lines("`$a_i$` counts", 40));
        assert_eq!(text("```\n$$ a_i $$\n```", 40)[1], "│ $$ a_i $$");
    }

    #[test]
    fn display_math_keeps_the_prose_that_follows_its_closer() {
        expect!["x = 1 trailing"].assert_eq(&lines(r"\[ x = 1 \] trailing", 60));
        expect!["x = 1 tail"].assert_eq(&lines("$$x = 1$$ tail", 60));
        expect!["    x = 1"].assert_eq(&lines("\\[\nx = 1\n\\]", 60));
    }

    #[test]
    fn currency_and_escaped_dollars_stay_literal() {
        expect!["it costs $5 and $10 today"].assert_eq(&lines("it costs $5 and $10 today", 60));
        expect!["a dollar sign $5"].assert_eq(&lines(r"a dollar sign \$5", 60));
    }

    #[test]
    fn an_unknown_macro_survives_rather_than_being_guessed() {
        expect!["    \\mathbb{R} over x[i]"].assert_eq(&lines(r"\[ \mathbb{R} over x_{i} \]", 60));
        expect!["    \\frac{a}{b} and sqrt(2)"]
            .assert_eq(&lines(r"\[ \frac{a}{b} and \sqrt{2} \]", 60));
    }

    fn citations(refs: &[(&str, usize)], spans: &[(usize, usize, usize)]) -> Citations {
        Citations {
            refs: refs
                .iter()
                .map(|(id, number)| ((*id).to_owned(), *number))
                .collect(),
            spans: spans.to_vec(),
        }
    }

    #[test]
    fn a_marker_inside_a_cited_span_becomes_its_number() {
        let source = "the answer\u{e200}cite\u{e202}turn0search0\u{e201} holds";
        assert_eq!(
            cite(source, &citations(&[], &[(0, source.len(), 1)])),
            "the answer[1] holds"
        );
    }

    #[test]
    fn a_named_reference_resolves_without_a_span() {
        let source = "claim\u{e200}cite\u{e202}turn1news0\u{e201}.";
        assert_eq!(
            cite(source, &citations(&[("turn1news0", 2)], &[])),
            "claim[2]."
        );
        let pair = "a\u{e200}cite\u{e202}turn0search0\u{e202}turn1news0\u{e201}";
        assert_eq!(
            cite(
                pair,
                &citations(&[("turn0search0", 1), ("turn1news0", 2)], &[])
            ),
            "a[1,2]"
        );
    }

    #[test]
    fn an_unknown_marker_says_so_and_other_marker_kinds_stay_put() {
        assert_eq!(
            cite(
                "claim\u{e200}cite\u{e202}turn9search3\u{e201}.",
                &Citations::default()
            ),
            "claim[source unavailable]."
        );
        let location = "chart\u{e200}i\u{e202}turn0image1\u{e201} here";
        assert_eq!(
            cite(location, &Citations::default()),
            location,
            "not hidden"
        );
        assert_eq!(
            cite("empty\u{e200}cite\u{e201}", &Citations::default()),
            "empty[source unavailable]"
        );
    }

    #[test]
    fn markers_inside_code_are_left_alone() {
        let marker = "\u{e200}cite\u{e202}turn0search0\u{e201}";
        let source = format!("```\n{marker}\n```\nand `{marker}` outside{marker}");
        let cited = cite(&source, &Citations::default());
        assert_eq!(cited.matches("turn0search0").count(), 2, "{cited}");
        assert!(cited.ends_with("[source unavailable]"), "{cited}");
    }

    #[test]
    fn a_cited_span_without_a_marker_gets_its_number_at_the_end() {
        assert_eq!(
            cite("alpha beta gamma", &citations(&[], &[(6, 10, 3)])),
            "alpha beta[3] gamma"
        );
        assert_eq!(
            cite_from(
                "see\u{e200}cite\u{e202}turn0search0\u{e201}",
                &citations(&[], &[(100, 200, 5)]),
                100
            ),
            "see[5]",
            "spans cover the whole reply, not just this block"
        );
    }
}
