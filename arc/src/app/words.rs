use std::ops::Range;

// Lowercase motions separate identifiers from punctuation. WORDs stop only at whitespace.
fn same_run(first: char, big: bool) -> impl Fn(char) -> bool {
    move |c| {
        c.is_whitespace() == first.is_whitespace()
            && (big || unicode_ident::is_xid_continue(c) == unicode_ident::is_xid_continue(first))
    }
}

fn after_run(text: &str, big: bool) -> &str {
    match text.chars().next() {
        Some(first) => text.trim_start_matches(same_run(first, big)),
        None => text,
    }
}

pub(super) fn motion(text: &str, at: usize, key: char) -> usize {
    let big = key.is_ascii_uppercase();
    let rest = &text[at..];
    match key {
        'w' | 'W' => text.len() - after_run(rest, big).trim_start().len(),
        'b' | 'B' => {
            let before = text[..at].trim_end();
            before
                .chars()
                .next_back()
                .map_or(0, |last| before.trim_end_matches(same_run(last, big)).len())
        }
        'e' | 'E' => {
            let Some(first) = rest.chars().next() else {
                return at;
            };
            let tail = after_run(rest, big);
            let end = if first.is_whitespace() || rest.len() - tail.len() == first.len_utf8() {
                after_run(tail.trim_start(), big)
            } else {
                tail
            };
            text[..text.len() - end.len()]
                .char_indices()
                .next_back()
                .map_or(at, |(i, _)| i)
        }
        _ => unreachable!(),
    }
}

pub(super) fn edit_range(text: &str, at: usize, keys: &str) -> Option<Range<usize>> {
    let mut keys = keys.chars();
    let op = keys.next()?;
    if !matches!(op, 'd' | 'c') {
        return None;
    }
    let key = keys.next()?;
    let rest = text[at..].split('\n').next()?;
    match key {
        'w' | 'W' => {
            let tail = after_run(rest, key == 'W');
            // cw leaves trailing space for the replacement, dw consumes it.
            let tail = if op == 'd' { tail.trim_start() } else { tail };
            Some(at..at + rest.len() - tail.len())
        }
        'b' | 'B' => Some(motion(text, at, key)..at),
        'e' | 'E' => {
            let end = motion(text, at, key);
            Some(at..end + text[end..].chars().next()?.len_utf8())
        }
        'i' | 'a' => {
            let word @ ('w' | 'W') = keys.next()? else {
                return None;
            };
            let big = word == 'W';
            let first = rest.chars().next()?;
            let before = text[..at].rsplit('\n').next()?;
            let prefix = before.trim_end_matches(same_run(first, big));
            let mut start = at - (before.len() - prefix.len());
            let mut tail = after_run(rest, big);
            if key == 'a' {
                if first.is_whitespace() {
                    tail = after_run(tail, big);
                } else if tail.starts_with(char::is_whitespace) {
                    tail = tail.trim_start();
                } else {
                    start -= prefix.len() - prefix.trim_end().len();
                }
            }
            Some(start..at + rest.len() - tail.len())
        }
        _ => None,
    }
}
