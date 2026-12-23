//! Threads that do the disk work, so that the event loop never waits for a disk.
//!
//! The channels to them have no limit of their own. The protocol bounds what is outstanding in base
//! work and block reads, and the event loop takes no new input while the WAL is far behind.

use std::io::{self, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Arc;
use std::thread;

use chronos_protocol::{BaseFiles, BaseOp, Discarded, Event, Hash, IoId, IoOp};

use crate::bases::BaseDir;
use crate::disk::FileDisk;
use crate::queue::Queue;
use crate::server::Input;

#[derive(Default)]
pub struct WalStats {
    pub syncs: AtomicU64,
    pub ops: AtomicU64,
    /// Bytes in the file.
    pub len: AtomicU64,
}

pub struct Workers {
    pub wal: Sender<(IoId, IoOp)>,
    pub bases: Sender<BaseWork>,
    pub blocks: Sender<BlockWork>,
    pub wal_stats: Arc<WalStats>,
}

pub enum BaseWork {
    Run {
        id: IoId,
        op: BaseOp,
    },
    DropAllBut(Option<Hash>),
    /// Not disk work, but it takes time, and this thread has it.
    Free(Discarded),
}

pub enum BlockWork {
    Read {
        read: IoId,
        root: Hash,
        offset: u64,
        len: u32,
    },
    /// The base may have been deleted or replaced.
    CloseFile,
}

/// Starts one thread for the WAL, one for base work and one for the blocks that clients wait for,
/// which must not wait for a build.
pub fn start(disk: FileDisk, wal: &Path, inbox: &Arc<Queue<Input>>) -> io::Result<Workers> {
    let wal_stats = Arc::new(WalStats::default());
    wal_stats.len.store(disk.wal_bytes()?, Ordering::Relaxed);
    let (wal_tx, wal_rx) = channel();
    let (bases_tx, bases_rx) = channel();
    let (blocks_tx, blocks_rx) = channel();
    let spawn = |name: &str, work: Box<dyn FnOnce() + Send>| {
        thread::Builder::new().name(name.into()).spawn(work)
    };
    let (out, stats) = (Arc::clone(inbox), Arc::clone(&wal_stats));
    spawn(
        "wal",
        Box::new(move || run_wal(disk, &wal_rx, &stats, &out)),
    )?;
    let (out, dir) = (Arc::clone(inbox), BaseDir::beside(wal));
    spawn("bases", Box::new(move || run_bases(dir, &bases_rx, &out)))?;
    let (out, dir) = (Arc::clone(inbox), BaseDir::beside(wal));
    spawn(
        "blocks",
        Box::new(move || run_blocks(dir, &blocks_rx, &out)),
    )?;
    Ok(Workers {
        wal: wal_tx,
        bases: bases_tx,
        blocks: blocks_tx,
        wal_stats,
    })
}

fn run_wal(
    mut disk: FileDisk,
    jobs: &Receiver<(IoId, IoOp)>,
    stats: &WalStats,
    inbox: &Queue<Input>,
) {
    while let Ok(first) = jobs.recv() {
        let mut batch = vec![first];
        batch.extend(jobs.try_iter());
        stats.ops.fetch_add(batch.len() as u64, Ordering::Relaxed);
        let (events, syncs) = disk.run_batch(batch);
        stats.syncs.fetch_add(syncs, Ordering::Relaxed);
        if let Ok(len) = disk.wal_bytes() {
            stats.len.store(len, Ordering::Relaxed);
        }
        for event in events {
            inbox.push_urgent(Input::Event(event));
        }
    }
}

fn run_bases(mut dir: BaseDir, jobs: &Receiver<BaseWork>, inbox: &Queue<Input>) {
    while let Ok(job) = jobs.recv() {
        match job {
            BaseWork::Run { id, op } => {
                let result = op.run(&mut dir);
                inbox.push_urgent(Input::Event(Event::BaseDone { id, result }));
            }
            BaseWork::Free(discarded) => drop(discarded),
            BaseWork::DropAllBut(keep) => {
                // Whatever stays is deleted next time.
                if let Err(e) = dir.drop_all_but(keep) {
                    let _ = writeln!(io::stderr(), "event=old_bases_stay error={:?}", e.kind());
                }
            }
        }
    }
}

fn run_blocks(mut dir: BaseDir, jobs: &Receiver<BlockWork>, inbox: &Queue<Input>) {
    while let Ok(job) = jobs.recv() {
        match job {
            BlockWork::Read {
                read,
                root,
                offset,
                len,
            } => {
                let result = dir.read(root, offset, len as usize);
                inbox.push_urgent(Input::Event(Event::BlockRead { read, result }));
            }
            BlockWork::CloseFile => dir.close(),
        }
    }
}
