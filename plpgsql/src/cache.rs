//! Per-core LRU cache of compiled functions.
//!
//! A session owns one cache on its `hio` reactor, so entries are plain `Rc`
//! values with an intrusive list ordering them from most to least recently
//! used. Lookup, promotion and eviction are all `O(1)`.

use std::rc::Rc;

use hio_slab::Slab;
use ihash::{HashMap, HashMapExt};

use crate::{error::Result, ir::CompiledFunction};

/// Index sentinel for the list ends.
const NIL: u32 = u32::MAX;

/// One cached function and its list links.
struct Node {
  key: u64,
  func: Rc<CompiledFunction>,
  prev: u32,
  next: u32,
}

/// Bounded LRU cache keyed by function OID or source hash.
pub struct FnCache {
  cap: usize,
  map: HashMap<u64, u32>,
  slab: Slab<Node>,
  head: u32,
  tail: u32,
  hit_cnt: u64,
  miss_cnt: u64,
}

impl FnCache {
  /// Creates a cache holding at most `cap` compiled functions.
  pub fn new(cap: usize) -> Self {
    Self {
      cap: cap.max(1),
      map: HashMap::new(),
      slab: Slab::new(),
      head: NIL,
      tail: NIL,
      hit_cnt: 0,
      miss_cnt: 0,
    }
  }

  /// Number of resident functions.
  pub fn len(&self) -> usize {
    self.slab.len()
  }

  /// Whether the cache is empty.
  pub fn is_empty(&self) -> bool {
    self.slab.len() == 0
  }

  /// Configured capacity.
  pub fn cap(&self) -> usize {
    self.cap
  }

  /// Cache hits since construction.
  pub fn hit_cnt(&self) -> u64 {
    self.hit_cnt
  }

  /// Cache misses since construction.
  pub fn miss_cnt(&self) -> u64 {
    self.miss_cnt
  }

  /// Looks up `key` and promotes a hit to the front.
  pub fn get(&mut self, key: u64) -> Option<Rc<CompiledFunction>> {
    let Some(&idx) = self.map.get(&key) else {
      self.miss_cnt = self.miss_cnt.saturating_add(1);
      return None;
    };
    self.hit_cnt = self.hit_cnt.saturating_add(1);
    self.detach(idx);
    self.push_front(idx);
    self.slab.get(idx).map(|node| Rc::clone(&node.func))
  }

  /// Inserts or replaces `key`, evicting the least recently used entry.
  pub fn insert(&mut self, key: u64, func: Rc<CompiledFunction>) {
    if let Some(&idx) = self.map.get(&key) {
      if let Some(node) = self.slab.get_mut(idx) {
        node.func = func;
      }
      self.detach(idx);
      self.push_front(idx);
      return;
    }
    if self.slab.len() >= self.cap {
      self.evict_tail();
    }
    let idx = self.slab.insert(Node {
      key,
      func,
      prev: NIL,
      next: NIL,
    });
    self.map.insert(key, idx);
    self.push_front(idx);
  }

  /// Returns the cached function or compiles and inserts it.
  pub fn get_or_compile(
    &mut self,
    key: u64,
    compile: impl FnOnce() -> Result<CompiledFunction>,
  ) -> Result<Rc<CompiledFunction>> {
    if let Some(func) = self.get(key) {
      return Ok(func);
    }
    let func = Rc::new(compile()?);
    self.insert(key, Rc::clone(&func));
    Ok(func)
  }

  /// Removes one entry.
  pub fn remove(&mut self, key: u64) -> Option<Rc<CompiledFunction>> {
    let idx = self.map.remove(&key)?;
    self.detach(idx);
    self.slab.remove(idx).map(|node| node.func)
  }

  /// Drops every entry.
  pub fn clear(&mut self) {
    self.map.clear();
    self.slab.clear();
    self.head = NIL;
    self.tail = NIL;
  }

  fn detach(&mut self, idx: u32) {
    let Some(node) = self.slab.get(idx) else {
      return;
    };
    let (prev, next) = (node.prev, node.next);
    if prev == NIL {
      self.head = next;
    } else if let Some(prev_node) = self.slab.get_mut(prev) {
      prev_node.next = next;
    }
    if next == NIL {
      self.tail = prev;
    } else if let Some(next_node) = self.slab.get_mut(next) {
      next_node.prev = prev;
    }
  }

  fn push_front(&mut self, idx: u32) {
    let old_head = self.head;
    if let Some(node) = self.slab.get_mut(idx) {
      node.prev = NIL;
      node.next = old_head;
    }
    if old_head == NIL {
      self.tail = idx;
    } else if let Some(head_node) = self.slab.get_mut(old_head) {
      head_node.prev = idx;
    }
    self.head = idx;
  }

  fn evict_tail(&mut self) {
    let idx = self.tail;
    if idx == NIL {
      return;
    }
    let key = self.slab.get(idx).map(|node| node.key);
    self.detach(idx);
    self.slab.remove(idx);
    if let Some(key) = key {
      self.map.remove(&key);
    }
  }
}

/// Cache key for one catalog function of an org/database generation.
///
/// Function OIDs are only unique inside one database, so the org, database
/// and catalog version are mixed in; otherwise two databases of the same
/// cluster could serve each other's compiled body.
pub fn key_for_oid(org_id: u32, db_id: u32, oid: u32, ver: u32) -> u64 {
  let mut raw = [0u8; 16];
  raw[..4].copy_from_slice(&org_id.to_be_bytes());
  raw[4..8].copy_from_slice(&db_id.to_be_bytes());
  raw[8..12].copy_from_slice(&oid.to_be_bytes());
  raw[12..].copy_from_slice(&ver.to_be_bytes());
  ihash::hash64(&raw)
}

/// Cache key derived from source text, for `DO` blocks and ad-hoc bodies.
///
/// The body hash is scoped like [`key_for_oid`], so identical bodies in two
/// databases never share an entry.
pub fn key_for_source(org_id: u32, db_id: u32, src: &str) -> u64 {
  let mut raw = [0u8; 16];
  raw[..4].copy_from_slice(&org_id.to_be_bytes());
  raw[4..8].copy_from_slice(&db_id.to_be_bytes());
  raw[8..].copy_from_slice(&ihash::hash64(src.as_bytes()).to_be_bytes());
  ihash::hash64(&raw)
}
