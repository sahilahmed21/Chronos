//! Checks the history of one key: is there an order of its reads and writes, one at a time, that
//! explains every answer and respects real time?
//!
//! Every write has its own value, so each read names the write it saw. A write and its reads must
//! then be neighbours in the order, and two such groups contradict each other exactly when some
//! operation of each ended before some operation of the other began (Gibbons and Korach, "Testing
//! Shared Memories", 1997). That takes a sort, where a search would take forever.
//!
//! `chronos-sim/tests/register_checker.rs` compares it with the checker of the simulator.

use std::collections::BTreeMap;

/// End of an operation whose outcome is unknown.
pub const NEVER: u64 = u64::MAX;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum What {
    Write(u64),
    /// `None`: the key did not exist.
    Read(Option<u64>),
}

/// Times start at 1. An operation comes before another if it ends before the other starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Op {
    pub what: What,
    pub start: u64,
    pub end: u64,
}

struct Group {
    write: Op,
    read: bool,
    /// When the first operation of the group had ended, and when the last one started.
    first_end: u64,
    last_start: u64,
}

pub fn check(ops: &[Op]) -> Result<(), String> {
    let group = |write: Op| Group {
        write,
        read: false,
        first_end: write.end,
        last_start: write.start,
    };
    // The absence of the key counts as a write before everything else.
    let absent = Op {
        what: What::Read(None),
        start: 0,
        end: 0,
    };
    let mut groups = BTreeMap::from([(None, group(absent))]);
    for op in ops {
        if let What::Write(value) = op.what {
            if groups.insert(Some(value), group(*op)).is_some() {
                return Err(format!("value {value} was written twice"));
            }
        }
    }
    for op in ops {
        let What::Read(value) = op.what else {
            continue;
        };
        let Some(group) = groups.get_mut(&value) else {
            return Err(format!("{op:?} saw a value that nobody wrote"));
        };
        if op.end < group.write.start {
            return Err(format!("{op:?} saw a later write: {:?}", group.write));
        }
        group.read = true;
        group.first_end = group.first_end.min(op.end);
        group.last_start = group.last_start.max(op.start);
    }
    // A write that may not have happened, and that nobody saw, proves nothing.
    let mut groups: Vec<Group> = groups.into_values().collect();
    groups.retain(|g| g.read || g.write.end != NEVER);
    groups.sort_by_key(|g| g.first_end);
    // Only the group that reaches furthest can contradict one that ends later.
    let mut furthest: Option<&Group> = None;
    for group in &groups {
        if let Some(other) = furthest {
            if group.first_end < other.last_start && other.first_end < group.last_start {
                return Err(format!(
                    "{:?} and {:?} were each seen after the other",
                    other.write, group.write
                ));
            }
        }
        if furthest.is_none_or(|f| f.last_start < group.last_start) {
            furthest = Some(group);
        }
    }
    Ok(())
}
