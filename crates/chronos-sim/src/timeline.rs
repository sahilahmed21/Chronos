//! What a run looked like, as JSON for the page in `web/`. Off unless `Cluster::record_timeline`
//! is called, and nothing in the simulator reads it, so it cannot change a run.
//!
//! Spec: `docs/adr/0006-simulator-in-the-browser.md`.

use std::fmt::Write;

use chronos_protocol::{ClientResp, Cmd, Message, NodeId, Role, Term, Timestamp};

use crate::check::NodeSnap;
use crate::net::rpc_kind;

#[derive(Clone, Debug, Default)]
pub struct Timeline {
    /// One JSON object each, in the order in which they happened.
    events: Vec<String>,
    /// The last state written for each node.
    nodes: Vec<Option<String>>,
}

impl Timeline {
    /// Something that is fully told by its name and up to two numbers.
    pub fn push(&mut self, at: Timestamp, what: &str, fields: &str) {
        self.events
            .push(format!(r#"{{"t":"{what}","at":{}{fields}}}"#, at.0));
    }

    /// A message and where it ended: `ok`, `down` (its receiver was) or `flying` (the run ended).
    pub fn message(
        &mut self,
        (sent, at): (Timestamp, Timestamp),
        (from, to): (NodeId, NodeId),
        msg: &Message,
        fate: &str,
    ) {
        let (term, extra) = match msg {
            Message::Ping => (Term(0), String::new()),
            Message::RequestVote { term, .. } | Message::InstallBase { term, .. } => {
                (*term, String::new())
            }
            Message::InstallBaseResp { term, .. } => (*term, String::new()),
            Message::RequestVoteResp { term, granted } => (*term, format!(r#","yes":{granted}"#)),
            Message::AppendEntries { term, entries, .. } => {
                (*term, format!(r#","entries":{}"#, entries.len()))
            }
            Message::AppendEntriesResp { term, success, .. } => {
                (*term, format!(r#","yes":{success}"#))
            }
        };
        let fields = format!(
            r#","sent":{},"from":{},"to":{},"kind":"{:?}","term":{},"fate":"{fate}"{extra}"#,
            sent.0,
            from.0,
            to.0,
            rpc_kind(msg),
            term.0,
        );
        self.push(at, "msg", &fields);
    }

    /// Writes the state of every node that changed.
    pub fn nodes(&mut self, at: Timestamp, snaps: &[NodeSnap]) {
        self.nodes.resize(snaps.len(), None);
        for (i, s) in snaps.iter().enumerate() {
            let role = match s.role {
                Role::Follower => "follower",
                Role::Candidate => "candidate",
                Role::Leader => "leader",
            };
            let fields = format!(
                r#","node":{},"up":{},"role":"{role}","term":{},"log":{},"disk":{},"commit":{}"#,
                s.id.0, s.alive, s.term.0, s.last_index.0, s.durable.last_index.0, s.commit.0,
            );
            if self.nodes[i].as_ref() != Some(&fields) {
                self.push(at, "node", &fields);
                self.nodes[i] = Some(fields);
            }
        }
    }

    pub fn events(&self) -> String {
        self.events.join(",\n")
    }
}

/// What a client asked for, as JSON fields.
pub fn cmd_fields(cmd: &Cmd) -> String {
    match cmd {
        Cmd::OpenSession => r#""do":"open""#.into(),
        Cmd::Get { key } => format!(r#""do":"get","key":{}"#, text(key)),
        Cmd::Put { key, value, .. } => {
            format!(r#""do":"put","key":{},"value":{}"#, text(key), text(value))
        }
    }
}

/// What a client was told, as a JSON object.
pub fn answer(resp: &ClientResp) -> String {
    match resp {
        ClientResp::Ok { value } => format!(r#"{{"value":{}}}"#, text(value)),
        ClientResp::Session { id } => format!(r#"{{"session":{}}}"#, id.0),
        ClientResp::Err(e) => format!(r#"{{"error":"{e:?}"}}"#),
    }
}

fn text(bytes: &[u8]) -> String {
    quote(&String::from_utf8_lossy(bytes))
}

/// A JSON string.
pub fn quote(s: &str) -> String {
    let mut out = String::from('"');
    for c in s.chars() {
        match c {
            '"' | '\\' => {
                out.push('\\');
                out.push(c);
            }
            c if c.is_control() => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::quote;

    #[test]
    fn quotes_what_json_does_not_allow() {
        assert_eq!(quote("a\"b\\c\n\u{85}é"), "\"a\\\"b\\\\c\\u000a\\u0085é\"");
    }
}
