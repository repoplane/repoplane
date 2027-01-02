//! Configuration files as a config check reads them: JSON, YAML, TOML and Java `.properties`,
//! each parsed into one shape ([`Node`]) so a key is looked up, and a value compared, the same
//! way whatever the format. Nothing here keeps or returns a file's content beyond the check:
//! what leaves is a verdict.

/// The formats, by the file's extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Json,
    Yaml,
    Toml,
    Properties,
}

impl Format {
    /// The format a path's extension names, case ignored; `None` for any other.
    pub fn of(path: &str) -> Option<Format> {
        let name = path.rsplit('/').next().unwrap_or(path);
        let (_, ext) = name.rsplit_once('.')?;
        Some(match ext.to_ascii_lowercase().as_str() {
            "json" => Format::Json,
            "yaml" | "yml" => Format::Yaml,
            "toml" => Format::Toml,
            "properties" => Format::Properties,
            _ => return None,
        })
    }
}

/// A parsed configuration file: maps keep their keys in the file's order.
#[derive(Debug, Clone, PartialEq)]
pub enum Node {
    Map(Vec<(String, Node)>),
    List(Vec<Node>),
    /// A string as it is, a number as written, `true` or `false`, a date as TOML writes it.
    Text(String),
    Null,
}

impl Node {
    /// The value's text, for `equals` and `matches`: none for a map, a list or null.
    pub fn text(&self) -> Option<&str> {
        match self {
            Node::Text(t) => Some(t),
            _ => None,
        }
    }
}

/// A file that does not parse as its format. It says nothing more: a parser's message can quote
/// the file, which may hold a secret.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NotParsed;

/// Parses a file of `format`.
pub fn parse(format: Format, bytes: &[u8]) -> Result<Node, NotParsed> {
    match format {
        Format::Json => serde_json::from_slice(bytes)
            .map(json)
            .map_err(|_| NotParsed),
        Format::Yaml => yaml_first_document(bytes),
        Format::Toml => {
            let text = std::str::from_utf8(bytes).map_err(|_| NotParsed)?;
            text.parse::<toml::Table>()
                .map(|t| toml(toml::Value::Table(t)))
                .map_err(|_| NotParsed)
        }
        Format::Properties => Ok(properties(&String::from_utf8_lossy(bytes))),
    }
}

fn json(v: serde_json::Value) -> Node {
    use serde_json::Value;
    match v {
        Value::Null => Node::Null,
        Value::Bool(b) => Node::Text(b.to_string()),
        Value::Number(n) => Node::Text(n.to_string()),
        Value::String(s) => Node::Text(s),
        Value::Array(a) => Node::List(a.into_iter().map(json).collect()),
        Value::Object(o) => Node::Map(o.into_iter().map(|(k, v)| (k, json(v))).collect()),
    }
}

/// The first document only: in a Spring `application.yaml`, the documents after `---` are
/// profiles, which a check of the file's own settings does not read. An empty file is null.
fn yaml_first_document(bytes: &[u8]) -> Result<Node, NotParsed> {
    use serde::Deserialize;
    let Some(doc) = serde_yaml_ng::Deserializer::from_slice(bytes).next() else {
        return Ok(Node::Null);
    };
    serde_yaml_ng::Value::deserialize(doc)
        .map(yaml)
        .map_err(|_| NotParsed)
}

fn yaml(v: serde_yaml_ng::Value) -> Node {
    use serde_yaml_ng::Value;
    match v {
        Value::Null => Node::Null,
        Value::Bool(b) => Node::Text(b.to_string()),
        Value::Number(n) => Node::Text(n.to_string()),
        Value::String(s) => Node::Text(s),
        Value::Sequence(s) => Node::List(s.into_iter().map(yaml).collect()),
        Value::Mapping(m) => Node::Map(
            m.into_iter()
                .filter_map(|(k, v)| Some((yaml(k).text()?.to_string(), yaml(v))))
                .collect(),
        ),
        Value::Tagged(t) => yaml(t.value),
    }
}

fn toml(v: toml::Value) -> Node {
    use toml::Value;
    match v {
        Value::String(s) => Node::Text(s),
        Value::Integer(i) => Node::Text(i.to_string()),
        Value::Float(f) => Node::Text(f.to_string()),
        Value::Boolean(b) => Node::Text(b.to_string()),
        Value::Datetime(d) => Node::Text(d.to_string()),
        Value::Array(a) => Node::List(a.into_iter().map(toml).collect()),
        Value::Table(t) => Node::Map(t.into_iter().map(|(k, v)| (k, toml(v))).collect()),
    }
}

/// A Java `.properties` file, as `java.util.Properties` reads one: one flat map. `key=value`,
/// `key: value` or `key value`; `#` and `!` start a comment line; a line ending in an odd
/// number of `\` goes on on the next, its leading blanks dropped; `\t`, `\n`, `\r`, `\f`,
/// `\uXXXX` are escapes, and `\` before any other character is that character. A key set twice
/// is the later value.
fn properties(text: &str) -> Node {
    let mut map: Vec<(String, Node)> = Vec::new();
    let mut lines = text.lines();
    while let Some(first) = lines.next() {
        let mut line = first.trim_start().to_string();
        if line.is_empty() || line.starts_with('#') || line.starts_with('!') {
            continue;
        }
        while continues(&line) {
            line.pop();
            match lines.next() {
                Some(next) => line.push_str(next.trim_start()),
                None => break,
            }
        }
        let (key, value) = split_entry(&line);
        let (key, value) = (unescape(key), Node::Text(unescape(value)));
        match map.iter_mut().find(|(k, _)| *k == key) {
            Some(entry) => entry.1 = value,
            None => map.push((key, value)),
        }
    }
    Node::Map(map)
}

/// Whether a line ends in an odd number of backslashes: the last one joins the next line.
fn continues(line: &str) -> bool {
    line.chars().rev().take_while(|c| *c == '\\').count() % 2 == 1
}

/// The key, up to the first unescaped `=`, `:` or blank, and the value after it and the blanks
/// around it.
fn split_entry(line: &str) -> (&str, &str) {
    let mut escaped = false;
    let end = line
        .char_indices()
        .find(|(_, c)| {
            let stop = !escaped && matches!(c, '=' | ':' | ' ' | '\t' | '\u{c}');
            escaped = !escaped && *c == '\\';
            stop
        })
        .map_or(line.len(), |(i, _)| i);
    let (key, rest) = line.split_at(end);
    let rest = rest.trim_start_matches([' ', '\t', '\u{c}']);
    let rest = rest
        .strip_prefix(['=', ':'])
        .unwrap_or(rest)
        .trim_start_matches([' ', '\t', '\u{c}']);
    (key, rest)
}

fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('f') => out.push('\u{c}'),
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                match u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32) {
                    Some(u) => out.push(u),
                    None => out.push_str(&hex), // as Java would refuse, kept readable
                }
            }
            Some(other) => out.push(other),
            None => {}
        }
    }
    out
}

/// The value at `at`, dot-separated. At each level of a map, the longest run of the next
/// segments that is a key there is taken: `spring.kafka.topic` is found nested (`spring:
/// kafka: topic:`), flat (`spring.kafka.topic:` in YAML, or any `.properties`), or anything
/// between. A segment that is a number indexes a list.
pub fn lookup<'a>(node: &'a Node, at: &str) -> Option<&'a Node> {
    let segments: Vec<&str> = at.split('.').collect();
    let mut node = node;
    let mut rest = &segments[..];
    while !rest.is_empty() {
        node = match node {
            Node::Map(entries) => {
                let (taken, child) = (1..=rest.len()).rev().find_map(|n| {
                    let key = rest[..n].join(".");
                    entries
                        .iter()
                        .rev()
                        .find(|(k, _)| *k == key)
                        .map(|(_, v)| (n, v))
                })?;
                rest = &rest[taken..];
                child
            }
            Node::List(items) => {
                let child = items.get(rest[0].parse::<usize>().ok()?)?;
                rest = &rest[1..];
                child
            }
            Node::Text(_) | Node::Null => return None,
        };
    }
    Some(node)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(format: Format, text: &str, key: &str) -> Option<Node> {
        let node = parse(format, text.as_bytes()).expect("parses");
        lookup(&node, key).cloned()
    }

    fn text(s: &str) -> Option<Node> {
        Some(Node::Text(s.into()))
    }

    #[test]
    fn formats_come_from_the_extension() {
        assert_eq!(Format::of("package.json"), Some(Format::Json));
        assert_eq!(Format::of("a/application.YML"), Some(Format::Yaml));
        assert_eq!(Format::of("Cargo.toml"), Some(Format::Toml));
        assert_eq!(
            Format::of("src/main/resources/application.properties"),
            Some(Format::Properties)
        );
        assert_eq!(Format::of("README.md"), None);
        assert_eq!(Format::of("json"), None);
        assert_eq!(Format::of("a.json/README"), None);
    }

    /// The Kafka case: one key, four ways of writing it, one answer.
    #[test]
    fn a_dotted_key_is_found_nested_flat_or_between() {
        let key = "spring.kafka.topic.compaction";
        for (format, file) in [
            (
                Format::Yaml,
                "spring:\n  kafka:\n    topic:\n      compaction: true\n",
            ),
            (Format::Yaml, "spring.kafka.topic.compaction: true\n"),
            (
                Format::Yaml,
                "spring:\n  kafka.topic:\n    compaction: true\n",
            ),
            (
                Format::Properties,
                "# kafka\nspring.kafka.topic.compaction=true\n",
            ),
            (
                Format::Json,
                r#"{"spring": {"kafka": {"topic": {"compaction": true}}}}"#,
            ),
            (Format::Toml, "[spring.kafka.topic]\ncompaction = true\n"),
        ] {
            assert_eq!(at(format, file, key), text("true"), "{format:?}: {file}");
        }
    }

    #[test]
    fn values_have_text_and_lists_are_indexed() {
        let j = r#"{"engines": {"node": "^22"}, "n": 3, "f": 1.5, "z": null,
                    "items": [{"name": "a"}, {"name": "b"}], "o": {}}"#;
        assert_eq!(at(Format::Json, j, "engines.node"), text("^22"));
        assert_eq!(at(Format::Json, j, "n"), text("3"));
        assert_eq!(at(Format::Json, j, "f"), text("1.5"));
        assert_eq!(at(Format::Json, j, "z"), Some(Node::Null));
        assert_eq!(at(Format::Json, j, "items.1.name"), text("b"));
        assert_eq!(at(Format::Json, j, "items.2.name"), None);
        assert_eq!(at(Format::Json, j, "items.x"), None);
        assert_eq!(at(Format::Json, j, "engines.node.x"), None);
        assert_eq!(at(Format::Json, j, "o"), Some(Node::Map(vec![])));
        assert_eq!(at(Format::Json, j, "missing"), None);
        let t = "[package]\nname = \"ledger-worker\"\nversion = \"0.1.0\"\nwhen = 1979-05-27\n";
        assert_eq!(at(Format::Toml, t, "package.name"), text("ledger-worker"));
        assert_eq!(at(Format::Toml, t, "package.when"), text("1979-05-27"));
    }

    /// Spring's profile documents come after the first `---`: only the first is read.
    #[test]
    fn yaml_reads_its_first_document() {
        let y = "log_level: info\n---\nspring.config.activate.on-profile: prod\nlog_level: warn\n";
        assert_eq!(at(Format::Yaml, y, "log_level"), text("info"));
        assert_eq!(parse(Format::Yaml, b"").unwrap(), Node::Null);
        assert_eq!(at(Format::Yaml, "1: one\ntrue: yes\n", "1"), text("one"));
    }

    #[test]
    fn properties_read_as_java_reads_them() {
        let p = "\
! a comment\n\
   # another\n\
\n\
a=1\n\
b : 2\n\
c 3\n\
d=first\\\n    second\n\
e=tab\\there\\u00e9\n\
f\\=g=h\n\
a=later\n\
empty=\n\
trailing\\\\\n\
next=1\n";
        let node = parse(Format::Properties, p.as_bytes()).unwrap();
        let get = |k: &str| lookup(&node, k).and_then(Node::text).map(str::to_string);
        assert_eq!(get("a").as_deref(), Some("later"));
        assert_eq!(get("b").as_deref(), Some("2"));
        assert_eq!(get("c").as_deref(), Some("3"));
        assert_eq!(get("d").as_deref(), Some("firstsecond"));
        assert_eq!(get("e").as_deref(), Some("tab\there\u{e9}"));
        assert_eq!(get("f=g").as_deref(), Some("h"));
        assert_eq!(get("empty").as_deref(), Some(""));
        assert_eq!(
            get("trailing\\").as_deref(),
            Some(""),
            "an escaped \\ does not continue"
        );
        assert_eq!(get("next").as_deref(), Some("1"));
        assert_eq!(get("#"), None);
    }

    #[test]
    fn what_does_not_parse_says_nothing_of_it() {
        assert_eq!(parse(Format::Json, b"{\"secret\": "), Err(NotParsed));
        assert_eq!(parse(Format::Yaml, b"a: [\n"), Err(NotParsed));
        assert_eq!(parse(Format::Toml, b"a = \n"), Err(NotParsed));
        assert_eq!(parse(Format::Toml, b"\xff"), Err(NotParsed));
    }
}
