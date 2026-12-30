use ratatui::layout::Alignment;
use ratatui::text::{Line, Span};

use super::{delimited, inline, inline_math, link, theme, wrap_styled};

type Cell = Vec<Line<'static>>;

pub(super) fn push(out: &mut Vec<Line<'static>>, lines: &[&str], width: usize) -> Option<usize> {
    let separator = lines.get(1)?;
    if !separator.contains('|') || !separator.contains('-') {
        return None;
    }
    let mut align = fields(separator)?
        .into_iter()
        .map(alignment)
        .collect::<Option<Vec<_>>>()?;
    let header = fields(lines[0])?;
    let mut rows = vec![header];
    rows.extend(lines[2..].iter().map_while(|s| fields(s)));
    let count = rows.len() + 1;
    let columns = rows.iter().map(Vec::len).max()?;
    align.resize(columns, Alignment::Left);
    let mut widths = vec![0; columns];
    let mut rows: Vec<Vec<Cell>> = rows
        .into_iter()
        .enumerate()
        .map(|(index, row)| {
            (0..columns)
                .map(|i| {
                    let cell = if index == 0 && i >= row.len() {
                        vec![Line::from(format!("Column {}", i + 1))]
                    } else {
                        parse_cell(row.get(i).copied().unwrap_or_default())
                    };
                    for line in &cell {
                        widths[i] = widths[i].max(line.width());
                    }
                    cell
                })
                .collect()
        })
        .collect();
    let header = rows.remove(0);
    let mut visible: Vec<_> = (0..columns).collect();
    let mut note = None;
    let mut gap = fit(&mut widths, &visible, width);
    if gap.is_none() && columns >= 3 && !rows.is_empty() {
        let widest = *visible.iter().max_by_key(|&&i| widths[i])?;
        if visible
            .iter()
            .all(|&i| i == widest || widths[widest] >= 2 * widths[i])
        {
            visible.remove(widest);
            note = Some(widest);
            gap = fit(&mut widths, &visible, width);
        }
    }
    let Some(gap) = gap else {
        let labels = header.iter().flatten().map(Line::width).max().unwrap_or(0);
        if rows.is_empty() {
            rows.push(vec![vec![]; columns]);
        }
        for (index, row) in rows.iter().enumerate() {
            if index > 0 {
                out.push(Line::default());
            }
            for (i, value) in row.iter().enumerate() {
                pair(out, &header[i], value, width, labels, 0);
            }
        }
        return Some(count);
    };
    let natural = visible.iter().map(|&i| widths[i]).sum::<usize>();
    let rule = natural + gap * (visible.len() - 1);
    let labels = note.map_or(0, |i| header[i].iter().map(Line::width).max().unwrap_or(0));
    for (index, row) in std::iter::once(&header).chain(&rows).enumerate() {
        let cells: Vec<_> = visible
            .iter()
            .map(|&i| wrapped(&row[i], widths[i]))
            .collect();
        let height = cells.iter().map(Vec::len).max().unwrap_or(1);
        for y in 0..height {
            let mut line = Line::default();
            let mut x = 0;
            for (&i, cell) in visible.iter().zip(&cells) {
                if let Some(part) = cell.get(y) {
                    let spare = widths[i].saturating_sub(part.width());
                    let offset = match align[i] {
                        Alignment::Left => 0,
                        Alignment::Center => spare / 2,
                        Alignment::Right => spare,
                    };
                    let pad = (x + offset).saturating_sub(line.width());
                    if pad > 0 {
                        line.push_span(" ".repeat(pad));
                    }
                    let style = if index == 0 {
                        theme::STRONG
                    } else {
                        theme::PLAIN
                    };
                    line.extend(
                        part.spans
                            .iter()
                            .cloned()
                            .map(|span| span.patch_style(style)),
                    );
                }
                x += widths[i] + gap;
            }
            out.push(line);
        }
        if index == 0 {
            out.push(Line::styled("─".repeat(rule), theme::DIM));
        } else if let Some(i) = note {
            pair(out, &header[i], &row[i], width, labels, 2);
            if index < rows.len() {
                out.push(Line::default());
            }
        }
    }
    Some(count)
}

// Keep short columns intact and share the remaining space among wider ones.
fn fit(widths: &mut [usize], visible: &[usize], width: usize) -> Option<usize> {
    let gaps = visible.len() - 1;
    let natural = visible.iter().map(|&i| widths[i]).sum::<usize>();
    if natural + gaps <= width {
        return Some(if natural + 2 * gaps <= width { 2 } else { 1 });
    }
    let floor = if visible.len() <= 2 { 6 } else { 14 };
    let minimum = visible.iter().map(|&i| widths[i].min(floor)).sum::<usize>();
    let gap = (1..=2).rev().find(|gap| minimum + gaps * gap <= width)?;
    let mut remaining = width - gap * gaps;
    let mut order = visible.to_vec();
    order.sort_by_key(|&i| widths[i]);
    for (at, i) in order.into_iter().enumerate() {
        widths[i] = widths[i].min(remaining.div_ceil(visible.len() - at));
        remaining -= widths[i];
    }
    Some(gap)
}

fn alignment(field: &str) -> Option<Alignment> {
    let dashes = field.trim_matches(':');
    if dashes.is_empty() || !dashes.bytes().all(|b| b == b'-') {
        return None;
    }
    Some(match (field.starts_with(':'), field.ends_with(':')) {
        (true, true) => Alignment::Center,
        (_, true) => Alignment::Right,
        _ => Alignment::Left,
    })
}

fn fields(line: &str) -> Option<Vec<&str>> {
    let line = line.trim();
    if !line.contains('|') {
        return None;
    }
    let mut field = line.strip_prefix('|').unwrap_or(line);
    let mut rest = field;
    let mut cells = Vec::new();
    while let Some(first) = rest.chars().next() {
        if let Some(next) = rest.strip_prefix('|') {
            cells.push(field[..field.len() - rest.len()].trim());
            field = next;
            rest = next;
        } else if let Some((_, len)) = delimited(rest, "`") {
            rest = &rest[len..];
        } else if let Some((_, _, len)) = link(rest) {
            rest = &rest[len..];
        } else if let Some((_, len)) = inline_math(rest) {
            rest = &rest[len..];
        } else if let Some(next) = rest.strip_prefix('\\') {
            rest = next.chars().next().map_or("", |c| &next[c.len_utf8()..]);
        } else {
            rest = &rest[first.len_utf8()..];
        }
    }
    if cells.is_empty() && !line.starts_with('|') {
        return None;
    }
    if !field.is_empty() || cells.is_empty() {
        cells.push(field.trim());
    }
    Some(cells)
}

fn parse_cell(text: &str) -> Cell {
    let mut rows = vec![Line::default()];
    for (text, style) in inline(text, theme::PLAIN) {
        let text = if style == theme::CODE || !text.contains("<br") {
            text
        } else {
            text.replace("<br>", "\n")
                .replace("<br/>", "\n")
                .replace("<br />", "\n")
        };
        for (i, part) in text.split('\n').enumerate() {
            if i > 0 {
                rows.push(Line::default());
            }
            if !part.is_empty() {
                rows.last_mut()
                    .unwrap()
                    .push_span(Span::styled(part.to_owned(), style));
            }
        }
    }
    rows
}

fn wrapped(cell: &Cell, width: usize) -> Cell {
    let mut out = Vec::new();
    for line in cell {
        wrap_styled(&mut out, line.clone(), width.max(2));
    }
    out
}

fn pair(
    out: &mut Vec<Line<'static>>,
    header: &Cell,
    value: &Cell,
    width: usize,
    labels: usize,
    indent: usize,
) {
    let indent = indent.min(width.saturating_sub(2));
    let side = labels + 2 + indent + 6 <= width;
    let offset = if side {
        labels + 2 + indent
    } else {
        (indent + 2).min(width.saturating_sub(2))
    };
    let top = out.len();
    for label in wrapped(header, width.saturating_sub(indent)) {
        let mut line = Line::from(" ".repeat(indent));
        line.extend(label.spans.into_iter().map(|s| s.patch_style(theme::DIM)));
        out.push(line);
    }
    let start = if side { top } else { out.len() };
    let values = if value.len() == 1 && value[0].width() == 0 {
        vec![Line::styled("—", theme::DIM)]
    } else {
        wrapped(value, width.saturating_sub(offset))
    };
    for (y, row) in values.into_iter().enumerate() {
        if start + y == out.len() {
            out.push(Line::default());
        }
        let line = &mut out[start + y];
        line.push_span(" ".repeat(offset.saturating_sub(line.width())));
        line.extend(row.spans);
    }
}
