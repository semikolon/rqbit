//! Who fetches which chunks of a piece that several peers may be working on.
//!
//! Chunks are handed out one at a time, as each peer has room for another request, so a peer gets
//! as many as its speed allows. When all have been handed out, a peer takes over what a clearly
//! slower one still owes. A peer for which there is nothing to do goes on to another piece: it is
//! never made to wait, since on a real connection a peer whose requests run out loses a whole
//! round trip each time.

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use crate::type_aliases::PeerHandle;

/// A peer takes over from another when that one needs this many times longer for what it owes than
/// the peer needs to be through with its own requests and one more.
const TAKE_OVER_IF_SLOWER: f64 = 2.;

#[derive(Debug)]
struct Worker {
    since: Instant,
    chunks: u32,
}

#[derive(Debug, Default)]
pub(super) struct Shares {
    // By chunk index in the piece: who was asked for it last.
    asked: HashMap<u32, PeerHandle>,
    workers: HashMap<PeerHandle, Worker>,
    // No chunk before this one is free.
    free_from: u32,
}

impl Shares {
    /// The next chunk `peer` should ask for, noted as asked of it. None: nothing it could speed up.
    ///
    /// `outstanding`: how many requests it has out already. `shared`: whether others may be asked
    /// for the same chunk at all.
    pub fn next(
        &mut self,
        peer: PeerHandle,
        total: u32,
        outstanding: usize,
        shared: bool,
        received: impl Fn(u32) -> bool,
    ) -> Option<u32> {
        while self.free_from < total
            && (self.asked.contains_key(&self.free_from) || received(self.free_from))
        {
            self.free_from += 1;
        }
        let chunk = self.pick(peer, total, outstanding, shared, received)?;
        self.asked.insert(chunk, peer);
        self.workers.entry(peer).or_insert_with(|| Worker {
            since: Instant::now(),
            chunks: 0,
        });
        Some(chunk)
    }

    /// What `next` would hand out, without handing it out.
    pub fn pick(
        &self,
        peer: PeerHandle,
        total: u32,
        outstanding: usize,
        shared: bool,
        received: impl Fn(u32) -> bool,
    ) -> Option<u32> {
        let free = (self.free_from..total).find(|c| !self.asked.contains_key(c) && !received(*c));
        if free.is_some() || !shared {
            return free;
        }
        let mine = self.seconds_for(peer, outstanding + 1)?;
        // What each of the others still owes: how much, and the chunk it was asked for last,
        // which will come last.
        let mut owed: HashMap<PeerHandle, (usize, u32)> = HashMap::new();
        for (chunk, by) in &self.asked {
            if *by != peer && !received(*chunk) {
                let (n, last) = owed.entry(*by).or_default();
                *n += 1;
                *last = (*last).max(*chunk);
            }
        }
        owed.into_iter()
            .map(|(by, (n, last))| (self.seconds_for(by, n).unwrap_or(f64::MAX), last))
            .filter(|(seconds, _)| *seconds > mine * TAKE_OVER_IF_SLOWER)
            .max_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal))
            .map(|(_, last)| last)
    }

    pub fn on_received(&mut self, peer: PeerHandle) {
        if let Some(w) = self.workers.get_mut(&peer) {
            w.chunks += 1;
        }
    }

    /// `peer` is gone or no longer works on this piece: what it was asked for is free again.
    pub fn forget(&mut self, peer: PeerHandle) {
        self.asked.retain(|_, by| *by != peer);
        self.workers.remove(&peer);
        self.free_from = 0;
    }

    /// How long `peer` needs for so many chunks at the speed it has shown on this piece. None:
    /// it has not sent any.
    fn seconds_for(&self, peer: PeerHandle, chunks: usize) -> Option<f64> {
        let w = self.workers.get(&peer).filter(|w| w.chunks > 0)?;
        let took = w.since.elapsed().max(Duration::from_millis(1));
        Some(took.as_secs_f64() / w.chunks as f64 * chunks as f64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn peer(n: u8) -> PeerHandle {
        PeerHandle::new([10, 0, 0, n].into(), 6881)
    }

    /// Peers that have worked for so many seconds and sent so many chunks.
    fn after(shares: &mut Shares, worked: &[(u8, u64, u32)]) {
        for (n, secs, chunks) in worked {
            let w = shares.workers.get_mut(&peer(*n)).unwrap();
            w.since = Instant::now() - Duration::from_secs(*secs);
            w.chunks = *chunks;
        }
    }

    #[test]
    fn every_chunk_is_handed_out_once_in_order() {
        let mut s = Shares::default();
        let none = |_| false;
        assert_eq!(s.next(peer(1), 4, 0, true, none), Some(0));
        assert_eq!(s.next(peer(2), 4, 0, true, none), Some(1));
        assert_eq!(s.next(peer(1), 4, 1, true, |c| c == 2), Some(3));
        assert_eq!(s.next(peer(1), 4, 2, true, |c| c == 2), None);
    }

    #[test]
    fn a_fast_peer_takes_over_from_a_slow_one_from_the_end() {
        let mut s = Shares::default();
        let here = |here: &'static [u32]| move |c| here.contains(&c);
        for c in 0..6 {
            let p = if c < 3 { peer(1) } else { peer(2) };
            assert_eq!(s.next(p, 6, 0, true, |_| false), Some(c));
        }
        // Nobody has sent anything, so nobody can promise to be faster.
        assert_eq!(s.pick(peer(2), 6, 3, true, |_| false), None);
        // Peer 2 has sent its three in a second; peer 1 one of its three in the same time.
        after(&mut s, &[(1, 1, 1), (2, 1, 3)]);
        assert_eq!(s.pick(peer(2), 6, 0, false, here(&[0, 3, 4, 5])), None);
        assert_eq!(s.next(peer(2), 6, 0, true, here(&[0, 3, 4, 5])), Some(2));
        // The one left takes peer 1 a second, three times what peer 2 needs.
        assert_eq!(s.next(peer(2), 6, 0, true, here(&[0, 3, 4, 5])), Some(1));
        assert_eq!(s.next(peer(2), 6, 0, true, here(&[0, 3, 4, 5])), None);
        // The slow one never takes anything over from the fast one.
        assert_eq!(s.next(peer(1), 6, 0, true, here(&[0, 3, 4, 5])), None);
    }

    #[test]
    fn equally_fast_peers_never_do_each_others_work() {
        let mut s = Shares::default();
        for c in 0..8 {
            s.next(peer(1 + (c % 2) as u8), 8, 0, true, |_| false);
        }
        after(&mut s, &[(1, 2, 2), (2, 2, 2)]);
        assert_eq!(s.pick(peer(1), 8, 2, true, |c| c < 4), None);
    }

    #[test]
    fn what_a_peer_leaves_behind_is_free_again() {
        let mut s = Shares::default();
        for c in 0..4 {
            s.next(peer(1 + (c % 2) as u8), 4, 0, true, |_| false);
        }
        s.forget(peer(1));
        let left: HashSet<_> =
            std::iter::from_fn(|| s.next(peer(2), 4, 0, true, |_| false)).collect();
        assert_eq!(left, HashSet::from([0, 2]));
    }
}
