//! Writes down what this node is given, so that it can be run again (ADR-0007).
//!
//! A step reaches the kernel before anything it caused leaves the process, so `kill -9` cannot lose
//! a step that somebody else saw. A crash of the machine can, because nothing is synced.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::PathBuf;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use chronos_protocol::recording::{put_event, put_framed, put_notes, Header, Notes};
use chronos_protocol::{BlockSource, Effect, Event, IoId};

/// A new file is started at this size, and whenever the old one cannot grow.
const PART_BYTES: usize = 64 << 20;
/// Steps that caused nothing wait in memory for the next one that did, up to this many bytes.
const BUFFER: usize = 64 << 10;

pub struct Recorder {
    path: PathBuf,
    started: Instant,
    file: File,
    parts: u32,
    /// Bytes in `file`.
    written: usize,
    buffer: Vec<u8>,
    step: Vec<u8>,
    /// When each piece of disk work was asked for. Not kept for the hint.
    asked: BTreeMap<IoId, u64>,
}

impl Recorder {
    /// `header` gets its start time here. Recordings of one cluster belong in one directory.
    pub fn start(dir: &PathBuf, mut header: Header) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        let since_1970 = SystemTime::now().duration_since(UNIX_EPOCH);
        header.started = since_1970.map_or(0, |d| d.as_micros() as u64);
        // Sorts by time.
        let name = format!(
            "node{}-{:020}-{}",
            header.node.0,
            header.started,
            std::process::id()
        );
        let path = dir.join(name);
        let mut recorder = Self {
            started: Instant::now(),
            file: File::create(path.with_extension("000000"))?,
            path,
            parts: 1,
            written: 0,
            buffer: Vec::new(),
            step: Vec::new(),
            asked: BTreeMap::new(),
        };
        put_framed(&mut recorder.buffer, &header.encode());
        recorder.flush()?;
        Ok(recorder)
    }

    /// Before the node takes the event.
    pub fn event(&mut self, event: &Event) {
        let at = self.started.elapsed().as_micros() as u64;
        let asked = match event {
            Event::IoComplete { id, .. }
            | Event::BaseDone { id, .. }
            | Event::BlockRead { read: id, .. } => self.asked.remove(id),
            _ => None,
        };
        let took = asked.map_or(0, |asked| (at - asked).max(1));
        self.step.clear();
        put_event(&mut self.step, at, event, took);
    }

    /// Before anything is done about the effects.
    pub fn effects(&mut self, effects: &[Effect]) -> io::Result<()> {
        let at = self.started.elapsed().as_micros() as u64;
        for effect in effects {
            match effect {
                Effect::ReadBlock {
                    source: BlockSource::Hint,
                    ..
                } => {}
                Effect::IoSubmit { id, .. }
                | Effect::BaseSubmit { id, .. }
                | Effect::ReadBlock { read: id, .. } => {
                    self.asked.insert(*id, at);
                }
                _ => {}
            }
        }
        put_notes(&mut self.step, &Notes::of(effects));
        put_framed(&mut self.buffer, &self.step);
        if effects.is_empty() && self.buffer.len() < BUFFER {
            return Ok(());
        }
        self.flush()
    }

    fn flush(&mut self) -> io::Result<()> {
        let mut from = 0;
        while from < self.buffer.len() {
            let full = self.written >= PART_BYTES;
            let wrote = if full {
                Err(io::ErrorKind::FileTooLarge.into())
            } else {
                self.file.write(&self.buffer[from..])
            };
            match wrote {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => {
                    from += n;
                    self.written += n;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) if self.written == 0 => return Err(e),
                Err(_) => {
                    let part = format!("{:06}", self.parts);
                    self.file = File::create(self.path.with_extension(part))?;
                    self.parts += 1;
                    self.written = 0;
                }
            }
        }
        self.buffer.clear();
        Ok(())
    }
}

/// Whether an earlier process of this node was recorded there.
pub fn was_recorded(dir: &PathBuf, node: u8) -> io::Result<bool> {
    let files = match fs::read_dir(dir) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        files => files?,
    };
    let prefix = format!("node{node}-");
    for file in files {
        if file?.file_name().to_string_lossy().starts_with(&prefix) {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronos_protocol::recording::{read_framed, Input, Step};
    use chronos_protocol::{NodeId, TimerId};

    #[test]
    fn steps_that_caused_nothing_are_written_with_the_next_one_that_did() {
        let dir = std::env::temp_dir().join(format!("chronos-record-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        assert!(!was_recorded(&dir, 1).unwrap());
        let header = Header {
            node: NodeId(1),
            peers: vec![NodeId(0)],
            started: 0,
            election: 1,
            build_bytes: 1,
            mutant: None,
            base: None,
        };
        let mut recorder = Recorder::start(&dir, header).unwrap();
        assert!(was_recorded(&dir, 1).unwrap() && !was_recorded(&dir, 0).unwrap());
        let read = |dir: &PathBuf| {
            let mut files: Vec<_> = fs::read_dir(dir)
                .unwrap()
                .map(|f| f.unwrap().path())
                .collect();
            files.sort();
            let bytes: Vec<u8> = files.iter().flat_map(|f| fs::read(f).unwrap()).collect();
            let mut pos = 0;
            Header::decode(read_framed(&bytes, &mut pos).unwrap()).unwrap();
            let mut steps = Vec::new();
            while let Some(step) = read_framed(&bytes, &mut pos) {
                steps.push(Step::decode(step).unwrap().input);
            }
            steps
        };
        let timer = |n| Event::TimerFired { timer: TimerId(n) };
        recorder.event(&timer(1));
        recorder.effects(&[]).unwrap();
        assert_eq!(read(&dir), []);
        // As if the file could not grow any more.
        recorder.written = PART_BYTES;
        recorder.event(&timer(2));
        recorder.effects(&[Effect::Halt]).unwrap();
        assert_eq!(read(&dir), [1, 2].map(|n| Input::Timer(TimerId(n))));
        assert_eq!(recorder.parts, 2);
        let _ = fs::remove_dir_all(&dir);
    }
}
