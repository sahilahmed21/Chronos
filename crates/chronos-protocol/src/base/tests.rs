use super::build::Writer;
use super::*;
use crate::kv::machine;
use crate::kv::store::{value_in, Found, Store};
use crate::types::RequestId;

/// Files in memory, all durable.
#[derive(Default)]
struct MemFiles {
    new: Vec<u8>,
    named: BTreeMap<Hash, Vec<u8>>,
}

impl BaseFiles for MemFiles {
    fn size(&mut self, root: Hash) -> Result<u64, IoError> {
        let file = self.named.get(&root).ok_or(IoError::IoFailed)?;
        Ok(file.len() as u64)
    }

    fn read(&mut self, root: Hash, offset: u64, len: usize) -> Result<Vec<u8>, IoError> {
        let file = self.named.get(&root).ok_or(IoError::IoFailed)?;
        let bytes = file.get(offset as usize..offset as usize + len);
        Ok(bytes.ok_or(IoError::IoFailed)?.to_vec())
    }

    fn write_new(&mut self, offset: u64, bytes: &[u8]) -> Result<(), IoError> {
        self.new.truncate(offset as usize);
        self.new.extend(bytes);
        Ok(())
    }

    fn sync_new(&mut self, root: Hash) -> Result<(), IoError> {
        self.named.insert(root, std::mem::take(&mut self.new));
        Ok(())
    }
}

fn below(state: &mut u64, n: u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state % n
}

fn run(op: BaseOp, files: &mut MemFiles) -> Result<Arc<Base>, BaseError> {
    match op.run(files)? {
        BaseOut::Base(base) => Ok(base),
        other => panic!("no base in {other:?}"),
    }
}

/// Builds, syncs and checks. The new base is in `files` under its root.
fn make(job: &BuildJob, files: &mut MemFiles) -> Arc<Base> {
    let base = run(BaseOp::Build(job.clone()), files).unwrap();
    let root = base.id().root;
    files.sync_new(root).unwrap();
    let built_from = Some(job.clone());
    assert_eq!(
        run(BaseOp::Check { root, built_from }, files),
        Ok(base.clone())
    );
    base
}

fn all_rows(base: &Base, files: &mut MemFiles) -> Rows {
    let mut all = Rows::new();
    for block in base.blocks() {
        let bytes = read_block(files, base.id().root, &block).unwrap();
        for (k, v) in rows(&bytes).unwrap() {
            all.insert(k.to_vec(), v.to_vec());
        }
    }
    all
}

fn get(store: &Store, files: &mut MemFiles, key: &[u8]) -> Option<Vec<u8>> {
    match store.find(key) {
        Found::Value(value) => Some(value.to_vec()),
        Found::Missing => None,
        Found::InBlock(block) => {
            let root = store.base.as_ref().unwrap().id().root;
            let bytes = read_block(files, root, &block).unwrap();
            value_in(&bytes, key).map(<[u8]>::to_vec)
        }
    }
}

/// The store through many builds, against one plain map. Writes go on while a build runs.
#[test]
fn random_operations_match_a_model_through_many_builds() {
    const BLOCK: usize = 200;
    let mut seed = 0x9E37_79B9_7F4A_7C15u64;
    let mut files = MemFiles::default();
    let (mut store, mut model) = (Store::default(), Rows::new());
    let mut sessions = Sessions::new();
    machine::open_session(&mut sessions, 4, Index(1));
    let mut builds = 0;
    let mut in_block = 0;
    for n in 2..60_000u64 {
        let key_len = 1 + below(&mut seed, 3) as usize;
        let key: Vec<u8> = (0..key_len)
            .map(|_| b'a' + below(&mut seed, 12) as u8)
            .collect();
        if below(&mut seed, 2) == 0 {
            // Some values fill more than a block.
            let len = if below(&mut seed, 50) == 0 { 500 } else { 9 };
            let mut value = n.to_le_bytes().to_vec();
            value.resize(len, 0);
            let id = (SessionId(1), RequestId(n));
            let (tail, k) = (&mut store.tail, key.clone());
            machine::put(tail, &mut sessions, Index(n), id, k, value.clone());
            model.insert(key, value);
        } else {
            in_block += u32::from(matches!(store.find(&key), Found::InBlock(_)));
            assert_eq!(get(&store, &mut files, &key).as_ref(), model.get(&key));
        }
        if below(&mut seed, 150) == 0 {
            let Some(frozen) = &store.frozen else {
                store.freeze(Index(n), Term(3), &sessions, BLOCK);
                continue;
            };
            let base = make(&frozen.job, &mut files);
            assert_eq!(base.sessions(), *frozen.job.sessions);
            store.built(base);
            builds += 1;
            let root = store.base.as_ref().unwrap().id().root;
            files.named.retain(|name, _| *name == root);
        }
    }
    assert!(builds > 100 && in_block > 10_000, "{builds} {in_block}");
}

fn row_set(n: u64, version: u8) -> Rows {
    (0..n)
        .map(|i| (format!("key{i:04}").into_bytes(), vec![version; 10]))
        .collect()
}

fn job(old: Option<Arc<Base>>, rows: Rows, index: u64) -> BuildJob {
    let mut sessions = Sessions::new();
    machine::open_session(&mut sessions, 9, Index(2));
    machine::open_session(&mut sessions, 9, Index(5));
    BuildJob {
        old,
        rows: Arc::new(rows),
        sessions: Arc::new(sessions),
        index: Index(index),
        term: Term(2),
        block_bytes: 100,
    }
}

#[test]
fn one_state_gives_the_same_bytes_however_it_was_built() {
    let mut files = MemFiles::default();
    let mut target = row_set(90, 1);
    target.extend(row_set(30, 2));
    let at_once = make(&job(None, target.clone(), 50), &mut files);
    let once_bytes = files.named[&at_once.id().root].clone();
    files.named.clear();

    let first = make(&job(None, row_set(90, 1), 20), &mut files);
    let second = make(&job(Some(first), row_set(30, 2), 50), &mut files);
    assert_eq!(second, at_once);
    assert_eq!(files.named[&second.id().root], once_bytes);
    assert_eq!(all_rows(&second, &mut files), target);
}

#[test]
fn an_empty_state_has_a_base() {
    let mut files = MemFiles::default();
    let base = make(&job(None, Rows::new(), 1), &mut files);
    assert_eq!(base.find(b"k"), None);
    let root = base.id().root;
    assert_eq!(run(BaseOp::Open { root }, &mut files), Ok(base));
}

/// Every fault a builder can plant, with names that match the wrong bytes.
#[test]
fn the_check_catches_every_planted_builder_fault() {
    let mut files = MemFiles::default();
    let old = make(&job(None, row_set(40, 1), 10), &mut files);
    // Rows 10 to 19 are replaced and 40 to 44 are new.
    let mut newer = Rows::new();
    newer.extend(row_set(20, 2).into_iter().skip(10));
    newer.extend(row_set(45, 2).into_iter().skip(40));
    let job = job(Some(old), newer.clone(), 30);
    let mut good: Vec<_> = row_set(40, 1).into_iter().collect();
    for (k, v) in newer {
        match good.binary_search_by(|(g, _)| g.cmp(&k)) {
            Ok(i) => good[i].1 = v,
            Err(i) => good.insert(i, (k, v)),
        }
    }

    let mut check = |rows: &[(Vec<u8>, Vec<u8>)], sessions: &Sessions, index, term| {
        let mut w = Writer::new(Index(index), Term(term), sessions, job.block_bytes);
        for (k, v) in rows {
            w.row(&mut files, k, v).unwrap();
        }
        // Rows out of order across blocks already fail here.
        let root = w.finish(&mut files)?.id().root;
        files.sync_new(root).unwrap();
        let built_from = Some(job.clone());
        run(BaseOp::Check { root, built_from }, &mut files)
    };
    let sessions = job.sessions.as_ref();
    let built = check(&good, sessions, 30, 2).unwrap();
    assert_eq!(built.id().index, Index(30));

    let wrong = Err(BaseError::Wrong);
    for i in 0..good.len() {
        let mut missing = good.clone();
        missing.remove(i);
        assert_eq!(check(&missing, sessions, 30, 2), wrong, "missing {i}");
        let mut twice = good.clone();
        twice.insert(i, good[i].clone());
        assert_eq!(check(&twice, sessions, 30, 2), wrong, "duplicate {i}");
        if i > 0 {
            // The number of rows stays right.
            let mut instead = good.clone();
            instead[i] = good[i - 1].clone();
            assert_eq!(check(&instead, sessions, 30, 2), wrong, "instead of {i}");
        }
        let is_old = good[i].1[0] == 1;
        let mut stale = good.clone();
        stale[i].1 = vec![if is_old { 2 } else { 1 }; 10];
        assert_eq!(check(&stale, sessions, 30, 2), wrong, "stale {i}");
        assert_eq!(check(&good[..i], sessions, 30, 2), wrong, "cut at {i}");
        assert_eq!(check(&good[i + 1..], sessions, 30, 2), wrong, "from {i}");
        if i + 1 < good.len() {
            let mut reordered = good.clone();
            reordered.swap(i, i + 1);
            assert_eq!(check(&reordered, sessions, 30, 2), wrong, "reorder {i}");
        }
        let other = if is_old { 12 } else { 0 };
        let mut swapped = good.clone();
        swapped[i].1 = good[other].1.clone();
        swapped[other].1 = good[i].1.clone();
        assert_eq!(check(&swapped, sessions, 30, 2), wrong, "swap {i}");
    }
    let mut extra = good.clone();
    extra.push((b"zz".to_vec(), vec![1]));
    assert_eq!(check(&extra, sessions, 30, 2), wrong);

    let mut fewer = sessions.clone();
    fewer.pop_first();
    assert_eq!(check(&good, &fewer, 30, 2), wrong);
    let mut changed = sessions.clone();
    changed.values_mut().next().unwrap().window = 3;
    assert_eq!(check(&good, &changed, 30, 2), wrong);
    assert_eq!(check(&good, sessions, 29, 2), wrong);
    assert_eq!(check(&good, sessions, 30, 1), wrong);
}

/// One changed byte anywhere, or a file cut anywhere, is caught by both checks. In the old base it
/// is reported as damage to that one.
#[test]
fn damage_anywhere_is_caught_and_blamed_on_the_right_file() {
    let mut files = MemFiles::default();
    let old = make(&job(None, row_set(12, 1), 10), &mut files);
    let job = job(Some(old.clone()), row_set(3, 2), 30);
    let new = make(&job, &mut files);
    let (old_root, new_root) = (old.id().root, new.id().root);
    let good = files.named[&new_root].clone();
    for at in 0..good.len() {
        let mut flipped = good.clone();
        flipped[at] ^= 1;
        for bad in [flipped, good[..at].to_vec()] {
            files.named.insert(new_root, bad);
            for built_from in [None, Some(job.clone())] {
                let root = new_root;
                let got = run(BaseOp::Check { root, built_from }, &mut files);
                assert_eq!(got, Err(BaseError::Wrong), "byte {at}");
            }
        }
    }
    files.named.insert(new_root, good);
    // The head is in memory, so only the blocks can be damaged under a running node.
    for at in 0..old.data_len as usize {
        files.named.get_mut(&old_root).unwrap()[at] ^= 1;
        let (root, built_from) = (new_root, Some(job.clone()));
        let got = run(BaseOp::Check { root, built_from }, &mut files);
        assert_eq!(got, Err(BaseError::Damaged), "old byte {at}");
        let got = run(BaseOp::Build(job.clone()), &mut files);
        assert_eq!(got, Err(BaseError::Damaged), "old byte {at}");
        files.named.get_mut(&old_root).unwrap()[at] ^= 1;
    }
    files.named.remove(&old_root);
    let open = BaseOp::Open { root: old_root };
    assert_eq!(run(open, &mut files), Err(BaseError::Damaged));
}

#[test]
fn pieces_of_any_size_rebuild_the_file_and_never_carry_damage() {
    let mut files = MemFiles::default();
    let base = make(&job(None, row_set(12, 1), 10), &mut files);
    let root = base.id().root;
    let file = files.named[&root].clone();
    assert_eq!(base.file_len(), file.len() as u64);
    for len in [1, 7, 64, 100, 1000, file.len(), usize::MAX] {
        let mut copy = Vec::new();
        while copy.len() < file.len() {
            let offset = copy.len() as u64;
            let base = base.clone();
            let read = BaseOp::Read { base, offset, len };
            let Ok(BaseOut::Bytes(bytes)) = read.run(&mut files) else {
                panic!("piece at {offset}");
            };
            assert!(!bytes.is_empty() && bytes.len() <= len);
            copy.extend(bytes);
        }
        assert_eq!(copy, file, "pieces of {len}");
    }
    files.named.get_mut(&root).unwrap()[3] ^= 1;
    let read = BaseOp::Read {
        base,
        offset: 0,
        len: 1,
    };
    assert_eq!(read.run(&mut files), Err(BaseError::Damaged));
}

#[test]
fn bytes_that_are_no_head_or_block_are_refused() {
    let mut files = MemFiles::default();
    let base = make(&job(None, row_set(12, 1), 10), &mut files);
    for n in 0..base.head.len() {
        let whole_blocks = base.blocks.contains(&n);
        let head = base.head[..n].to_vec();
        assert_eq!(Base::decode(head).is_some(), whole_blocks);
    }
    assert_eq!(rows(&[0, 0, 0]), None);
    assert_eq!(rows(&[255, 255, 255, 255]), None);
    // A claimed count of sessions must not size an allocation.
    let mut claims = vec![0; 16];
    claims.extend(u32::MAX.to_le_bytes());
    assert_eq!(Base::decode(claims), None);
}
