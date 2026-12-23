//! The hint of one node (ADR-0005 section 8), honest or not. An honest one is a cache of the blocks
//! it was offered. A lying one knows every block of the base, and of the base before it, and picks
//! what to say.

use std::collections::BTreeMap;

use chronos_protocol::base::rows;
use chronos_protocol::codec::read_u64_le;
use chronos_protocol::{Base, Hash, IoError};

use crate::rng::Rng;

/// Longer than a heartbeat at most, so some late answers find that the read has moved on.
const LATE_NS: (u64, u64) = (10_000_000, 150_000_000);
const FOOTER: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HintFault {
    /// One bit is different.
    WrongBytes,
    /// A block that another name of the same base stands for.
    OtherBlock,
    /// The block that held these keys in the base before.
    StaleBlock,
    Truncated,
    Empty,
    /// The right bytes, too late to be of use or nearly so.
    Late,
    Never,
    /// Wrong bytes, then the right ones for the same question.
    Twice,
    /// The hint dies here and knows nothing until its node restarts.
    Vanish,
}

pub const HINT_FAULTS: usize = 9;

impl HintFault {
    pub const ALL: [Self; HINT_FAULTS] = [
        Self::WrongBytes,
        Self::OtherBlock,
        Self::StaleBlock,
        Self::Truncated,
        Self::Empty,
        Self::Late,
        Self::Never,
        Self::Twice,
        Self::Vanish,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::WrongBytes => "hint_wrong_bytes",
            Self::OtherBlock => "hint_other_block",
            Self::StaleBlock => "hint_stale_block",
            Self::Truncated => "hint_truncated",
            Self::Empty => "hint_empty",
            Self::Late => "hint_late",
            Self::Never => "hint_never",
            Self::Twice => "hint_twice",
            Self::Vanish => "hint_vanished",
        }
    }
}

/// What a lying hint is asked about: the true bytes, the file they are in and the one before.
pub struct Truth<'a> {
    pub block: &'a [u8],
    pub file: &'a [u8],
    pub old_file: Option<&'a [u8]>,
}

/// One answer and how much later than usual it comes.
type Answer = (u64, Result<Vec<u8>, IoError>);

#[derive(Default)]
pub struct SimHint {
    offered: BTreeMap<Hash, Vec<u8>>,
    gone: bool,
}

impl SimHint {
    pub fn offer(&mut self, name: Hash, bytes: Vec<u8>) {
        self.offered.insert(name, bytes);
    }

    pub fn honest(&self, name: Hash) -> Vec<Answer> {
        let bytes = self.offered.get(&name).cloned();
        vec![(0, bytes.ok_or(IoError::IoFailed))]
    }

    /// Answers with one of the faults in `mask`, or with the truth. Returns the fault that really
    /// happened: a stale block may be the right one, and there may be no other block.
    pub fn lie(
        &mut self,
        truth: &Truth<'_>,
        mask: u16,
        fate: &mut Rng,
    ) -> (Option<HintFault>, Vec<Answer>) {
        let miss = || vec![(0, Err(IoError::IoFailed))];
        if self.gone {
            return (None, miss());
        }
        let right = truth.block.to_vec();
        let faults = HintFault::ALL
            .into_iter()
            .filter(|f| mask >> *f as u16 & 1 == 1);
        let faults: Vec<HintFault> = faults.collect();
        let pick = fate.delay_ns(0, faults.len() as u64) as usize;
        let Some(fault) = faults.get(pick).copied() else {
            return (None, vec![(0, Ok(right))]);
        };
        let wrong = match fault {
            HintFault::WrongBytes => Some(flipped(&right, fate)),
            HintFault::Twice => {
                let answers = vec![(0, Ok(flipped(&right, fate))), (0, Ok(right))];
                return (Some(fault), answers);
            }
            HintFault::OtherBlock => other_block(truth.file, fate),
            HintFault::StaleBlock => truth.old_file.and_then(|old| {
                let first_key = rows(&right)?.first()?.0.to_vec();
                block_of(old, &first_key)
            }),
            HintFault::Truncated => {
                let len = fate.delay_ns(0, right.len().saturating_sub(1) as u64);
                Some(right[..len as usize].to_vec())
            }
            HintFault::Empty => Some(Vec::new()),
            HintFault::Late => {
                let late = fate.delay_ns(LATE_NS.0, LATE_NS.1);
                return (Some(fault), vec![(late, Ok(right))]);
            }
            HintFault::Never => return (Some(fault), Vec::new()),
            HintFault::Vanish => {
                self.gone = true;
                return (Some(fault), miss());
            }
        };
        match wrong.filter(|bytes| *bytes != right) {
            Some(bytes) => (Some(fault), vec![(0, Ok(bytes))]),
            None => (None, vec![(0, Ok(right))]),
        }
    }
}

fn flipped(bytes: &[u8], fate: &mut Rng) -> Vec<u8> {
    let mut bytes = bytes.to_vec();
    let at = fate.delay_ns(0, bytes.len().saturating_sub(1) as u64) as usize;
    if let Some(byte) = bytes.get_mut(at) {
        *byte ^= 1;
    }
    bytes
}

/// The head of a base file and the bytes of its blocks.
fn open(file: &[u8]) -> Option<(Base, &[u8])> {
    let footer_at = file.len().checked_sub(FOOTER)?;
    let head_len = read_u64_le(file, &mut { footer_at })? as usize;
    let head_at = footer_at.checked_sub(head_len)?;
    let base = Base::decode(file[head_at..footer_at].to_vec())?;
    Some((base, &file[..head_at]))
}

fn block_of(file: &[u8], key: &[u8]) -> Option<Vec<u8>> {
    let (base, data) = open(file)?;
    let block = base.find(key)?;
    let start = block.offset as usize;
    Some(data.get(start..start + block.len as usize)?.to_vec())
}

fn other_block(file: &[u8], fate: &mut Rng) -> Option<Vec<u8>> {
    let rows = rows(open(file)?.1)?;
    let at = fate.delay_ns(0, rows.len().checked_sub(1)? as u64);
    block_of(file, rows[at as usize].0)
}
