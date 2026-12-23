//! A queue between threads that never holds more than a set number of bytes in each lane.

use std::collections::VecDeque;
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

pub struct Queue<T> {
    state: Mutex<State<T>>,
    changed: Condvar,
    max_cost: usize,
}

struct State<T> {
    /// Taken first and not limited. For completions, whose number the reader limits itself.
    urgent: VecDeque<T>,
    /// Has room of its own and is never held back, so what waits in `normal` cannot keep it out.
    apart: Lane<T>,
    normal: Lane<T>,
    closed: bool,
}

struct Lane<T> {
    /// With what each costs and when it came.
    items: VecDeque<(T, usize, Instant)>,
    cost: usize,
}

impl<T> Lane<T> {
    fn new() -> Self {
        Self {
            items: VecDeque::new(),
            cost: 0,
        }
    }

    /// One item always fits an empty lane, however large.
    fn has_room(&self, cost: usize, max: usize) -> bool {
        self.items.is_empty() || self.cost.saturating_add(cost) <= max
    }

    fn add(&mut self, item: T, cost: usize) {
        self.cost += cost;
        self.items.push_back((item, cost, Instant::now()));
    }

    fn oldest(&self) -> Option<Instant> {
        self.items.front().map(|(.., came)| *came)
    }

    fn take(&mut self) -> Option<T> {
        let (item, cost, _) = self.items.pop_front()?;
        self.cost -= cost;
        Some(item)
    }
}

/// Fixed cost of an item, so that many tiny ones cannot use much more memory than they count for.
const ITEM_COST: usize = 128;

impl<T> Queue<T> {
    pub fn new(max_cost: usize) -> Self {
        Self {
            state: Mutex::new(State {
                urgent: VecDeque::new(),
                apart: Lane::new(),
                normal: Lane::new(),
                closed: false,
            }),
            changed: Condvar::new(),
            max_cost,
        }
    }

    fn lock(&self) -> MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Waits for room. False if the queue is closed.
    pub fn push(&self, item: T, bytes: usize) -> bool {
        self.push_to(|state| &mut state.normal, item, bytes)
    }

    /// `push`, but what `push` added cannot use up the room for it, and `pop` never holds it back.
    pub fn push_apart(&self, item: T, bytes: usize) -> bool {
        self.push_to(|state| &mut state.apart, item, bytes)
    }

    fn push_to(&self, lane: impl Fn(&mut State<T>) -> &mut Lane<T>, item: T, bytes: usize) -> bool {
        let cost = bytes + ITEM_COST;
        let mut state = self.lock();
        while !state.closed && !lane(&mut state).has_room(cost, self.max_cost) {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        if !state.closed {
            lane(&mut state).add(item, cost);
            self.changed.notify_all();
        }
        !state.closed
    }

    /// Drops the item and returns false if there is no room or the queue is closed.
    pub fn try_push(&self, item: T, bytes: usize) -> bool {
        let cost = bytes + ITEM_COST;
        let mut state = self.lock();
        let fits = !state.closed && state.normal.has_room(cost, self.max_cost);
        if fits {
            state.normal.add(item, cost);
            self.changed.notify_all();
        }
        fits
    }

    pub fn push_urgent(&self, item: T) {
        self.lock().urgent.push_back(item);
        self.changed.notify_all();
    }

    /// Whether an item that `push_apart` added has waited since before `at`.
    pub fn apart_came_before(&self, at: Instant) -> bool {
        self.lock().apart.oldest().is_some_and(|came| came < at)
    }

    /// The item that came first, or `None` at `until` or once the queue is closed and empty. Leaves
    /// normal items alone if `hold_normal`.
    pub fn pop(&self, until: Option<Instant>, hold_normal: bool) -> Option<T> {
        let mut state = self.lock();
        loop {
            if let Some(item) = state.urgent.pop_front() {
                return Some(item);
            }
            let (apart, normal) = (state.apart.oldest(), state.normal.oldest());
            let normal_is_next =
                !hold_normal && normal.is_some_and(|n| apart.is_none_or(|a| n <= a));
            let lane = if normal_is_next {
                &mut state.normal
            } else {
                &mut state.apart
            };
            if let Some(item) = lane.take() {
                self.changed.notify_all();
                return Some(item);
            }
            if state.closed {
                return None;
            }
            let Some(until) = until else {
                state = self
                    .changed
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
                continue;
            };
            let left = until.checked_duration_since(Instant::now())?;
            let woken = self.changed.wait_timeout(state, left);
            state = woken.unwrap_or_else(PoisonError::into_inner).0;
        }
    }

    pub fn clear(&self) {
        let mut state = self.lock();
        state.apart = Lane::new();
        state.normal = Lane::new();
        self.changed.notify_all();
    }

    /// Whoever waits is woken. What is in the queue can still be taken.
    pub fn close(&self) {
        self.lock().closed = true;
        self.changed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn a_full_queue_refuses_or_waits_and_urgent_items_go_first() {
        let queue = Arc::new(Queue::new(3 * ITEM_COST));
        assert!(queue.try_push(1, ITEM_COST));
        assert!(queue.try_push(2, 0));
        assert!(!queue.try_push(3, 0));
        queue.push_urgent(9);
        let waiting = {
            let queue = Arc::clone(&queue);
            std::thread::spawn(move || queue.push(4, 0))
        };
        assert_eq!(queue.pop(None, true), Some(9));
        let soon = Instant::now() + Duration::from_millis(20);
        assert_eq!(queue.pop(Some(soon), true), None);
        assert_eq!(queue.pop(None, false), Some(1));
        assert!(waiting.join().unwrap());
        assert_eq!(queue.pop(None, false), Some(2));
        queue.close();
        assert!(!queue.push(5, 0) && !queue.try_push(5, 0));
        assert_eq!(queue.pop(None, false), Some(4));
        assert_eq!(queue.pop(None, false), None);
    }

    /// Requests that are held back, and have filled their lane, must not keep heartbeats out.
    #[test]
    fn the_lane_apart_has_room_when_the_normal_one_is_full_and_held() {
        let queue = Queue::new(ITEM_COST);
        assert!(queue.try_push(1, 0));
        assert!(!queue.try_push(2, 0));
        let before = Instant::now();
        assert!(!queue.apart_came_before(before + Duration::from_secs(1)));
        assert!(queue.push_apart(3, 0));
        assert!(!queue.apart_came_before(before));
        assert!(queue.apart_came_before(before + Duration::from_secs(1)));
        assert_eq!(queue.pop(None, true), Some(3));
        assert_eq!(queue.pop(Some(Instant::now()), true), None);
    }

    /// If messages always went first, the answers to one read round would overtake the reads behind
    /// them, and each round would confirm fewer reads.
    #[test]
    fn lanes_that_are_not_held_are_taken_in_the_order_things_came() {
        let queue = Queue::new(10 * ITEM_COST);
        assert!(queue.push(1, 0) && queue.push_apart(2, 0) && queue.push(3, 0));
        for expected in 1..=3 {
            assert_eq!(queue.pop(None, false), Some(expected));
        }
    }

    #[test]
    fn one_item_larger_than_the_queue_still_fits() {
        let queue = Queue::new(10);
        assert!(queue.try_push(1, 1_000));
        assert!(!queue.try_push(2, 0));
        queue.clear();
        assert!(queue.try_push(2, 0));
    }
}
