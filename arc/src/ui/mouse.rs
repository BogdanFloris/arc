use std::hash::{DefaultHasher, Hash, Hasher};

use crossterm::event::{MouseButton, MouseEvent, MouseEventKind};
use ratatui::style::Color;

use super::{App, Command, Frame, Mode, Modifier, Overlay, Rect, Span, Style, View};

// Row first, so sorting the endpoints also handles backwards selections.
type Point = (u16, u16);

pub(super) struct Drag {
    start: Point,
    end: Option<Point>,
    mode: Mode,
    origin: u64,
}

impl View {
    // Unrelated streaming updates and spinner ticks shouldn't cancel a gesture.
    fn origin(&self, app: &App, (y, x): Point) -> u64 {
        let mut h = DefaultHasher::new();
        app.session_id.hash(&mut h);
        app.viewport_anchor.hash(&mut h);
        self.area.hash(&mut h);
        if let Some(group) = self.group_at(x, y) {
            group.hash(&mut h);
        } else if let Some((_, source)) = self.copies.iter().find(|(row, _)| *row == y) {
            source.hash(&mut h);
        } else {
            self.rows
                .get(usize::from(y.saturating_sub(self.area.y)))
                .hash(&mut h);
        }
        h.finish()
    }

    fn valid(&self, app: &App, drag: &Drag) -> bool {
        app.overlay == Overlay::None
            && drag.mode == app.mode
            && drag.origin == self.origin(app, drag.start)
    }

    pub fn mouse(&mut self, app: &mut App, mouse: MouseEvent) -> Option<Command> {
        use MouseEventKind::{Down, Drag as Motion, ScrollDown, ScrollUp, Up};
        let point = (mouse.row, mouse.column);
        if matches!(mouse.kind, ScrollUp | ScrollDown) {
            self.drag = None;
            if app.mode != Mode::Rewind {
                app.on_scroll(mouse.kind == ScrollUp, 3);
            }
            return None;
        }
        if app.overlay != Overlay::None
            || !matches!(app.mode, Mode::Insert | Mode::Normal | Mode::Visual)
        {
            self.drag = None;
            return None;
        }
        match mouse.kind {
            Down(MouseButton::Left) if self.area.contains((point.1, point.0).into()) => {
                self.drag = Some(Drag {
                    start: point,
                    end: None,
                    mode: app.mode,
                    origin: self.origin(app, point),
                });
            }
            Motion(MouseButton::Left) => {
                if let Some(drag) = &mut self.drag {
                    drag.end = Some(point);
                }
            }
            Up(MouseButton::Left) => {
                let drag = self.drag.take()?;
                if !self.valid(app, &drag) {
                    return None;
                }
                if drag.end.is_none() {
                    if point == drag.start {
                        return self.click(app, mouse.column, mouse.row);
                    }
                    return None;
                }
                let text = self.selection(drag.start, point, None);
                if !text.trim().is_empty() {
                    app.yank_note = Some("copied text".into());
                    return Some(Command::Yank(text));
                }
            }
            _ => self.drag = None,
        }
        None
    }

    pub(super) fn draw_drag(&mut self, frame: &mut Frame, app: &App) {
        let Some(drag) = &self.drag else { return };
        if !self.valid(app, drag) {
            self.drag = None;
        } else if let Some(end) = drag.end {
            self.selection(drag.start, end, Some(frame));
        }
    }

    fn selection(&self, anchor: Point, cursor: Point, mut frame: Option<&mut Frame>) -> String {
        let (first, last) = (anchor.min(cursor), anchor.max(cursor));
        let area = self.area;
        let mut text = String::new();
        for y in first.0.max(area.y)..=last.0.min(area.bottom() - 1) {
            let mut left = if y == first.0 {
                first.1.max(area.x)
            } else {
                area.x
            };
            let mut right = if y == last.0 {
                last.1.saturating_add(1).min(area.right())
            } else {
                area.right()
            };
            let mut x = area.x;
            let line = &self.rows[usize::from(y - area.y)];
            for cell in line.styled_graphemes(Style::default()) {
                if x >= right {
                    break;
                }
                let next = x.saturating_add(
                    u16::try_from(Span::raw(cell.symbol).width()).unwrap_or_default(),
                );
                if next > left && next <= area.right() {
                    left = left.min(x);
                    right = right.max(next);
                    if frame.is_none() {
                        text.push_str(cell.symbol);
                    }
                }
                x = next;
            }
            if let Some(frame) = &mut frame {
                let style = Style::new()
                    .fg(Color::Black)
                    .bg(Color::Cyan)
                    .remove_modifier(Modifier::REVERSED);
                frame
                    .buffer_mut()
                    .set_style(Rect::new(left, y, right.saturating_sub(left), 1), style);
            } else {
                text.truncate(text.trim_end_matches(' ').len());
                text.push('\n');
            }
        }
        text.pop();
        text
    }
}

#[cfg(test)]
mod tests {
    use super::{Color, Command, Mode, MouseEvent, MouseEventKind, Overlay, Point, View};
    use crate::app::Block;
    use crate::ui::tests::{plain_text, render_view, working_session};
    use crossterm::event::{
        KeyModifiers,
        MouseButton::Left,
        MouseEventKind::{Down, Drag, ScrollDown, ScrollUp, Up},
    };

    fn mouse(kind: MouseEventKind, (row, column): Point) -> MouseEvent {
        MouseEvent {
            kind,
            row,
            column,
            modifiers: KeyModifiers::NONE,
        }
    }

    #[test]
    fn mouse_copies_on_matching_release_but_not_a_drag_or_stale_target() {
        let mut app = working_session();
        app.on_paste("draft");
        app.push_block(Block::Arc {
            text: "```sh\ncargo test\n```".into(),
            partial: false,
        });
        let mut view = View::default();
        for mode in [Mode::Insert, Mode::Normal, Mode::Visual] {
            app.mode = mode;
            let text = plain_text(&render_view(&mut app, 60, 16, &mut view, false));
            let y = u16::try_from(
                text.lines()
                    .position(|line| line.ends_with("copy  "))
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(view.mouse(&mut app, mouse(Up(Left), (y, 54))), None);
            assert_eq!(view.mouse(&mut app, mouse(Down(Left), (y, 54))), None);
            assert_eq!(
                view.mouse(&mut app, mouse(Up(Left), (y, 54))),
                Some(Command::Yank("cargo test".into()))
            );
            view.mouse(&mut app, mouse(Down(Left), (y, 54)));
            view.mouse(&mut app, mouse(Drag(Left), (y, 57)));
            assert_eq!(
                view.mouse(&mut app, mouse(Up(Left), (y, 57))),
                Some(Command::Yank("copy".into()))
            );
            assert_eq!(app.mode, mode);
            assert_eq!(app.input, "draft");
            view.mouse(&mut app, mouse(Down(Left), (y, 54)));
            render_view(&mut app, 61, 16, &mut view, false);
            assert_eq!(view.mouse(&mut app, mouse(Up(Left), (y, 54))), None);
        }
        let target = (view.copies[0].0, 55);
        view.mouse(&mut app, mouse(Down(Left), target));
        app.session_id = Some("other".into());
        assert_eq!(view.mouse(&mut app, mouse(Up(Left), target)), None);
        view.mouse(&mut app, mouse(Down(Left), target));
        app.overlay = Overlay::Help { scroll: 0 };
        assert_eq!(view.mouse(&mut app, mouse(Up(Left), target)), None);
        view.mouse(&mut app, mouse(ScrollDown, target));
        assert_eq!(app.overlay, Overlay::Help { scroll: 3 });
        view.mouse(&mut app, mouse(ScrollUp, target));
        assert_eq!(app.overlay, Overlay::Help { scroll: 0 });
        assert_eq!(app.scroll_back, 0);
    }

    #[test]
    fn mouse_opens_long_activity_without_losing_the_header() {
        let mut app = working_session();
        for i in 0..12 {
            app.push_block(Block::You(format!("history {i}")));
        }
        app.push_block(Block::Tool {
            call_id: "one".into(),
            name: "bash".into(),
            args: "ls".into(),
            outcome: Some("ok"),
            content: "output\n".repeat(30),
            open: false,
        });
        app.push_block(Block::Arc {
            text: "Finished".into(),
            partial: false,
        });
        let mut view = View::default();
        render_view(&mut app, 60, 16, &mut view, false);
        let point = (view.groups[0].0, 9);
        for mode in [Mode::Insert, Mode::Normal] {
            app.mode = mode;
            view.mouse(&mut app, mouse(Down(Left), point));
            view.mouse(&mut app, mouse(Up(Left), point));
            let frame = plain_text(&render_view(&mut app, 60, 16, &mut view, false));
            assert_eq!(frame.contains("bash"), mode == Mode::Insert);
            assert_eq!(view.groups[0].0, point.0);
            assert_eq!(app.mode, mode);
        }
    }

    #[test]
    fn mouse_drag_highlights_and_copies_whole_graphemes_in_both_directions() {
        let mut app = working_session();
        app.set_blocks(vec![Block::You("abc界def\nxye\u{301}z".into())]);
        let mut view = View::default();
        let frame = plain_text(&render_view(&mut app, 42, 14, &mut view, false));
        println!("{frame}");
        let y =
            u16::try_from(frame.lines().position(|line| line.contains("abc")).unwrap()).unwrap();
        let a = (y, 6);
        let b = (y + 1, 4);
        for (start, end) in [(a, b), (b, a)] {
            view.mouse(&mut app, mouse(Down(Left), start));
            view.mouse(&mut app, mouse(Drag(Left), end));
            let highlighted = render_view(&mut app, 42, 14, &mut view, true);
            assert_eq!(highlighted[(5, y)].bg, Color::Cyan);
            assert_ne!(highlighted[(4, y)].bg, Color::Cyan);
            assert_ne!(highlighted[(5, y + 1)].bg, Color::Cyan);
            assert_eq!(
                view.mouse(&mut app, mouse(Up(Left), end)),
                Some(Command::Yank("界def\nxye\u{301}".into()))
            );
        }
        view.mouse(&mut app, mouse(Down(Left), a));
        view.mouse(&mut app, mouse(Drag(Left), b));
        app.set_blocks(vec![Block::You("different\ncontent".into())]);
        render_view(&mut app, 42, 14, &mut view, false);
        assert_eq!(view.mouse(&mut app, mouse(Up(Left), b)), None);
    }
}
