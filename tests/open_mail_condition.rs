//! One open-mail condition for `wait`, `read` and `inbox`.
//!
//! A file under `src/` that is not in the list, or a different count, fails this test.
//! Use `src/open_mail.rs`, or add an exception with a reason.
//! Code in a `#[cfg(test)]` module, and a file with `tests` in its name, does not count.

use std::fs;
use std::path::{Path, PathBuf};

const CONDITION: &str = "acknowledged_at_ms IS NULL";
const USE_SHARED: &str = "Use src/open_mail.rs, or add an exception with a reason.";

struct Exception {
    file: &'static str,
    count: usize,
    reason: &'static str,
}

/// Each reason comes from the code at that file. These are not a second rule for
/// `wait`, `read` or `inbox`.
const EXCEPTIONS: &[Exception] = &[
    Exception {
        file: "src/adapters/grok_bot/grok_wake.rs",
        count: 1,
        reason: "The GrokBot wake scans never-claimed rows.",
    },
    Exception {
        file: "src/arrival_notify.rs",
        count: 1,
        reason: "The arrival notice takes the next unclaimed row.",
    },
    Exception {
        file: "src/deferred_terminal.rs",
        count: 1,
        reason: "A completion writes an ACK only on an open answer.",
    },
    Exception {
        file: "src/events/delivery.rs",
        count: 3,
        reason: "Dot Events selects, reserves and confirms callback rows.",
    },
    Exception {
        file: "src/lib.rs",
        count: 3,
        reason: "A claim and a lease renewal use an open row.",
    },
    Exception {
        file: "src/mailbox/engine.rs",
        count: 1,
        reason: "Doctor counts answers whose original has no ACK.",
    },
    Exception {
        file: "src/old_names.rs",
        count: 2,
        reason: "A reversal counts unfinished rows that 0.3.18 still owns.",
    },
    Exception {
        file: "src/open_mail.rs",
        count: 2,
        reason: "Wait uses the shared check. Doctor scans rows that check cannot compare.",
    },
    Exception {
        file: "src/queue_read.rs",
        count: 4,
        reason: "Dead letters, the send limit and two inspections count open rows.",
    },
    Exception {
        file: "src/receiver/receiver_api.rs",
        count: 1,
        reason: "The receiver claims the next open row of an active sender.",
    },
    Exception {
        file: "src/runtime_admission.rs",
        count: 1,
        reason: "An admission starts only while the claimed row is open.",
    },
];

#[test]
fn a_second_open_mail_condition_fails() {
    assert!(
        EXCEPTIONS.iter().all(|place| !place.reason.is_empty()),
        "an exception needs a reason"
    );
    let mut listed = EXCEPTIONS
        .iter()
        .map(|place| place.file)
        .collect::<Vec<_>>();
    let count = listed.len();
    listed.sort_unstable();
    listed.dedup();
    assert_eq!(listed.len(), count, "the exception list names a file twice");

    let mut problems = Vec::new();
    let found = open_mail_files();
    for (file, count) in &found {
        match EXCEPTIONS.iter().find(|place| place.file == file) {
            None => problems.push(format!(
                "{file} has {count} occurrence(s) of `{CONDITION}`, and the list has no entry."
            )),
            Some(place) if place.count != *count => problems.push(format!(
                "{file} has {count} occurrence(s) of `{CONDITION}`, and the list has {} ({}).",
                place.count, place.reason
            )),
            Some(_) => {}
        }
    }
    for place in EXCEPTIONS {
        if !found.iter().any(|(file, _)| file == place.file) {
            problems.push(format!(
                "{} has 0 occurrences of `{CONDITION}`, and the list has {} ({}).",
                place.file, place.count, place.reason
            ));
        }
    }
    assert!(problems.is_empty(), "{}\n{USE_SHARED}", problems.join("\n"));
}

#[test]
fn a_test_module_does_not_count_as_an_open_mail_condition() {
    let source = r##"
        const LIVE: &str = "acknowledged_at_ms IS NULL";
        // acknowledged_at_ms IS NULL
        /* acknowledged_at_ms IS NULL */
        const TEXT: &str = "#[cfg(test)]
            mod tests { acknowledged_at_ms IS NULL";
        #[cfg(test)]
        fn still_counts() {
            let _hidden = "acknowledged_at_ms IS NULL";
        }
        #[cfg(test)]
        mod tests {
            const HIDDEN: &str = "acknowledged_at_ms IS NULL";
            const BRACES: &str = "} acknowledged_at_ms IS NULL";
        }
        const AFTER: &str = "acknowledged_at_ms IS NULL";
    "##;
    assert_eq!(count_condition(source), 4);
}

fn open_mail_files() -> Vec<(String, usize)> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut found = Vec::new();
    walk(&root, &mut found);
    found.sort();
    found
}

fn walk(dir: &Path, found: &mut Vec<(String, usize)>) {
    let entries =
        fs::read_dir(dir).unwrap_or_else(|error| panic!("read {}: {error}", dir.display()));
    for entry in entries {
        let path = entry
            .unwrap_or_else(|error| panic!("read {}: {error}", dir.display()))
            .path();
        if path.is_dir() {
            walk(&path, found);
            continue;
        }
        if path.extension() != Some(std::ffi::OsStr::new("rs")) || test_file(&path) {
            continue;
        }
        let source = fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
        let count = count_condition(&source);
        if count > 0 {
            found.push((relative(&path), count));
        }
    }
}

fn test_file(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.contains("tests"))
}

fn relative(path: &Path) -> String {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    path.strip_prefix(root)
        .unwrap_or(path)
        .components()
        .map(|component| component.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

fn count_condition(source: &str) -> usize {
    production(source).matches(CONDITION).count()
}

/// Source that is outside comments and outside a `#[cfg(test)]` module.
fn production(source: &str) -> String {
    let mut out = String::new();
    let mut index = 0;
    let mut depth = 0usize;
    let mut test_modules = Vec::new();
    while index < source.len() {
        if let Some(end) = comment_end(source, index) {
            index = end;
            continue;
        }
        if let Some(end) = literal_end(source, index) {
            if test_modules.is_empty() {
                out.push_str(&source[index..end]);
            }
            index = end;
            continue;
        }
        if test_modules.is_empty()
            && let Some(module) = test_module(source, index)
        {
            match module {
                Module::Declaration { end } => {
                    index = end;
                    continue;
                }
                Module::Block { brace } => {
                    test_modules.push(depth);
                    index = brace;
                }
            }
        }
        let next = source[index..]
            .chars()
            .next()
            .expect("index is on a character");
        match next {
            '{' => {
                depth += 1;
                if test_modules.is_empty() {
                    out.push('{');
                }
            }
            '}' => {
                depth = depth.saturating_sub(1);
                let ended = test_modules.last().copied() == Some(depth);
                if ended {
                    test_modules.pop();
                } else if test_modules.is_empty() {
                    out.push('}');
                }
            }
            _ if test_modules.is_empty() => out.push(next),
            _ => {}
        }
        index += next.len_utf8();
    }
    out
}

enum Module {
    Declaration { end: usize },
    Block { brace: usize },
}

/// `#[cfg(test)]` on a module. Other items keep their bodies.
fn test_module(source: &str, index: usize) -> Option<Module> {
    let end = attribute_end(source, index)?;
    let text: String = source[index + 2..end - 1]
        .chars()
        .filter(|ch| !ch.is_whitespace())
        .collect();
    if text != "cfg(test)" {
        return None;
    }
    let mut cursor = skip_gap(source, end);
    while let Some(next) = attribute_end(source, cursor) {
        cursor = skip_gap(source, next);
    }
    cursor = skip_visibility(source, cursor);
    cursor = skip_gap(source, cursor);
    let rest = &source[cursor..];
    if !rest.starts_with("mod") || rest.chars().nth(3).is_some_and(ident_continue) {
        return None;
    }
    cursor = skip_gap(source, cursor + 3);
    cursor = skip_ident(source, cursor);
    cursor = skip_gap(source, cursor);
    match source.as_bytes().get(cursor).copied() {
        Some(b'{') => Some(Module::Block { brace: cursor }),
        Some(b';') => Some(Module::Declaration { end: cursor + 1 }),
        _ => None,
    }
}

fn attribute_end(source: &str, index: usize) -> Option<usize> {
    let bytes = source.as_bytes();
    if bytes.get(index) != Some(&b'#') || bytes.get(index + 1) != Some(&b'[') {
        return None;
    }
    let mut cursor = index + 2;
    let mut brackets = 1usize;
    while cursor < source.len() {
        if let Some(end) = literal_end(source, cursor) {
            cursor = end;
            continue;
        }
        match bytes[cursor] {
            b'[' => brackets += 1,
            b']' => {
                brackets -= 1;
                if brackets == 0 {
                    return Some(cursor + 1);
                }
            }
            _ => {}
        }
        cursor += source[cursor..].chars().next()?.len_utf8();
    }
    None
}

fn skip_visibility(source: &str, index: usize) -> usize {
    let rest = &source[index..];
    if !rest.starts_with("pub") || rest.chars().nth(3).is_some_and(ident_continue) {
        return index;
    }
    let mut cursor = skip_gap(source, index + 3);
    if source.as_bytes().get(cursor) == Some(&b'(')
        && let Some(end) = close_group(source, cursor, b'(', b')')
    {
        cursor = end;
    }
    cursor
}

fn close_group(source: &str, index: usize, open: u8, close: u8) -> Option<usize> {
    let bytes = source.as_bytes();
    if bytes.get(index) != Some(&open) {
        return None;
    }
    let mut cursor = index + 1;
    let mut depth = 1usize;
    while cursor < source.len() {
        if let Some(end) = literal_end(source, cursor) {
            cursor = end;
            continue;
        }
        match bytes.get(cursor) {
            Some(byte) if *byte == open => depth += 1,
            Some(byte) if *byte == close => {
                depth -= 1;
                if depth == 0 {
                    return Some(cursor + 1);
                }
            }
            _ => {}
        }
        cursor += source[cursor..].chars().next()?.len_utf8();
    }
    None
}

fn skip_gap(source: &str, mut index: usize) -> usize {
    loop {
        let start = index;
        index = trim_whitespace(source, index);
        if let Some(end) = comment_end(source, index) {
            index = end;
        }
        if index == start {
            return index;
        }
    }
}

fn trim_whitespace(source: &str, mut index: usize) -> usize {
    while source[index..]
        .chars()
        .next()
        .is_some_and(char::is_whitespace)
    {
        index += source[index..].chars().next().unwrap().len_utf8();
    }
    index
}

fn skip_ident(source: &str, index: usize) -> usize {
    let mut chars = source[index..].chars();
    let Some(first) = chars.next() else {
        return index;
    };
    if !ident_start(first) {
        return index;
    }
    let mut end = index + first.len_utf8();
    if first == 'r'
        && source[end..].starts_with('#')
        && source[end + 1..].chars().next().is_some_and(ident_start)
    {
        end += 1 + source[end + 1..].chars().next().unwrap().len_utf8();
    }
    for ch in source[end..].chars() {
        if !ident_continue(ch) {
            break;
        }
        end += ch.len_utf8();
    }
    end
}

fn ident_start(ch: char) -> bool {
    ch == '_' || ch.is_ascii_alphabetic() || (!ch.is_ascii() && ch.is_alphabetic())
}

fn ident_continue(ch: char) -> bool {
    ch == '_' || ch.is_ascii_alphanumeric() || (!ch.is_ascii() && ch.is_alphanumeric())
}

fn comment_end(source: &str, index: usize) -> Option<usize> {
    let rest = source.get(index..)?;
    if rest.starts_with("//") {
        return Some(index + rest.find('\n').map_or(rest.len(), |at| at + 1));
    }
    if rest.starts_with("/*") {
        return rest.find("*/").map(|at| index + at + 2);
    }
    None
}

fn literal_end(source: &str, index: usize) -> Option<usize> {
    if !token_start(source, index) {
        return None;
    }
    let rest = &source[index..];
    if rest.starts_with('\'') || rest.starts_with("b'") {
        let quote = index + usize::from(rest.starts_with("b'"));
        return char_literal_end(source, quote);
    }
    for (prefix, raw) in [
        ("c\"", false),
        ("b\"", false),
        ("\"", false),
        ("cr", true),
        ("br", true),
        ("r", true),
    ] {
        if !rest.starts_with(prefix) {
            continue;
        }
        if raw {
            return raw_string_end(source, index + prefix.len());
        }
        return cooked_string_end(source, index + prefix.len() - 1);
    }
    None
}

fn token_start(source: &str, index: usize) -> bool {
    source[..index]
        .chars()
        .next_back()
        .is_none_or(|ch| !ident_continue(ch))
}

fn cooked_string_end(source: &str, quote: usize) -> Option<usize> {
    let bytes = source.as_bytes();
    if bytes.get(quote) != Some(&b'"') {
        return None;
    }
    let mut cursor = quote + 1;
    while cursor < bytes.len() {
        match bytes[cursor] {
            b'\\' => cursor += 2,
            b'"' => return Some(cursor + 1),
            _ => cursor += source[cursor..].chars().next()?.len_utf8(),
        }
    }
    None
}

fn raw_string_end(source: &str, index: usize) -> Option<usize> {
    let hashes = source[index..]
        .bytes()
        .take_while(|byte| *byte == b'#')
        .count();
    let quote = index + hashes;
    if source.as_bytes().get(quote) != Some(&b'"') {
        return None;
    }
    let closer = format!("\"{}", "#".repeat(hashes));
    source[quote + 1..]
        .find(&closer)
        .map(|at| quote + 1 + at + closer.len())
}

fn char_literal_end(source: &str, quote: usize) -> Option<usize> {
    let bytes = source.as_bytes();
    if bytes.get(quote) != Some(&b'\'') {
        return None;
    }
    let mut cursor = quote + 1;
    if bytes.get(cursor) == Some(&b'\\') {
        cursor += 1;
        if bytes.get(cursor) == Some(&b'u') && bytes.get(cursor + 1) == Some(&b'{') {
            cursor = source[cursor..].find('}')? + cursor + 1;
        } else if bytes.get(cursor) == Some(&b'x') {
            cursor += 3;
        } else {
            cursor += 1;
        }
    } else {
        cursor += source[cursor..].chars().next()?.len_utf8();
    }
    (bytes.get(cursor) == Some(&b'\'')).then_some(cursor + 1)
}
