//! Decoded-node cache hit rate vs. backend batching for the flat HAMT reader.
//!
//! The process-wide `NodeCache` stores verified decoded nodes, so a hit avoids
//! both the storage read and the decode. A miss still has to be fetched, and
//! until now every miss was one `NodeStore::get_raw` point read. This bench
//! measures the structural effect of fetching misses through
//! `NodeStore::get_many_raw` instead:
//!
//! - build one room's HAMT in memory (4096 entries by default);
//! - warm a cache to discover the reachable node set;
//! - seed fresh caches with 0%, 50%, 90%, and 100% of those nodes;
//! - run `materialize_state_hamt` (full reachable tree) and
//!   `lookup_state_hamts` (selective keys) against a point-read store and a
//!   batching store.
//!
//! The store is an in-memory map, so `elapsed` measures cache lookup plus
//! decode, not packfile I/O. `point_calls` / `get_many_calls` / `batch_keys`
//! are the real result: they are the backend round-trips each policy would
//! issue against mtxdb. Multiply them by a measured per-call cost to compare
//! real backends.
//!
//! Run with: `cargo bench --bench hamt_lookup_cache`
//!
//! Environment:
//! - `SYNAPSE_HAMT_BENCH_ENTRIES` (default 4096)
//! - `SYNAPSE_HAMT_BENCH_LOOKUP_KEYS` (default 32)
//! - `SYNAPSE_HAMT_BENCH_ITERS` (default 40)

#![allow(
    clippy::arithmetic_side_effects,
    clippy::cast_precision_loss,
    clippy::items_after_statements,
    clippy::print_stdout
)]

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use synapse::database::hamt_store::{
    lookup_state_hamts, materialize_state_hamt, new_node_cache, node_key, NodeCache, NodeStore,
};
use synapse::state_hamt::{build_root_handle, room_hamt_prefix_raw, room_structural_key_raw};

const ROOM_ID: &str = "!bench-hamt-lookup:example.com";

#[derive(Clone, Copy)]
enum Fetch {
    Point,
    Batched,
}

struct CountingStore {
    map: HashMap<Vec<u8>, Vec<u8>>,
    fetch: Fetch,
    point_calls: Cell<u64>,
    get_many_calls: Cell<u64>,
    batch_keys: Cell<u64>,
}

impl CountingStore {
    fn new(map: HashMap<Vec<u8>, Vec<u8>>, fetch: Fetch) -> Self {
        Self {
            map,
            fetch,
            point_calls: Cell::new(0),
            get_many_calls: Cell::new(0),
            batch_keys: Cell::new(0),
        }
    }

    fn reset(&self) {
        self.point_calls.set(0);
        self.get_many_calls.set(0);
        self.batch_keys.set(0);
    }
}

impl NodeStore for CountingStore {
    fn get_raw(&self, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
        self.point_calls.set(self.point_calls.get() + 1);
        Ok(self.map.get(key).cloned())
    }

    fn get_many_raw(&self, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>, String> {
        match self.fetch {
            Fetch::Point => {
                self.point_calls
                    .set(self.point_calls.get() + keys.len() as u64);
                Ok(keys.iter().map(|key| self.map.get(*key).cloned()).collect())
            }
            Fetch::Batched => {
                self.get_many_calls.set(self.get_many_calls.get() + 1);
                self.batch_keys
                    .set(self.batch_keys.get() + keys.len() as u64);
                Ok(keys.iter().map(|key| self.map.get(*key).cloned()).collect())
            }
        }
    }
}

type CacheEntries = Vec<(Vec<u8>, Arc<rezzy::hamt::HamtNode<String, String>>)>;

fn cache_entries(cache: &NodeCache) -> CacheEntries {
    cache
        .lock()
        .expect("node cache lock")
        .iter()
        .map(|(key, node)| (key.clone(), Arc::clone(node)))
        .collect()
}

fn seed_cache(entries: &CacheEntries, percent: usize) -> NodeCache {
    let cache = new_node_cache();
    let wanted = entries.len().saturating_mul(percent) / 100;
    // `LruCache::iter` yields MRU to LRU, and the warm BFS inserted the root
    // first and the deepest leaves last. Iterating in reverse therefore seeds
    // top-down (root, then interior levels), which is what real room traffic
    // keeps hot; taking the MRU end would cache only the leaves and leave the
    // root and depth-1 nodes cold.
    {
        let mut cache = cache.lock().expect("node cache lock");
        for (key, node) in entries.iter().rev().take(wanted) {
            cache.put(key.clone(), Arc::clone(node));
        }
    }
    cache
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

struct Reading {
    point_calls: u64,
    get_many_calls: u64,
    batch_keys: u64,
    elapsed_ns: f64,
}

/// Run `iters` times, each from a freshly seeded cache, so the reported hit
/// rate is the one the run actually saw. Seeding happens outside the timed
/// region; counters and latency are divided by `iters`.
fn measure(
    seed: &CacheEntries,
    hit: usize,
    store: &CountingStore,
    run: impl Fn(&NodeCache) -> usize,
    iters: usize,
) -> (Reading, usize) {
    let mut entries = 0;
    let mut total = std::time::Duration::ZERO;
    let mut point_calls = 0_u64;
    let mut get_many_calls = 0_u64;
    let mut batch_keys = 0_u64;
    for _ in 0..iters {
        let cache = seed_cache(seed, hit);
        store.reset();
        let start = Instant::now();
        entries = run(&cache);
        total += start.elapsed();
        point_calls += store.point_calls.get();
        get_many_calls += store.get_many_calls.get();
        batch_keys += store.batch_keys.get();
    }
    let iters = iters as u64;
    (
        Reading {
            point_calls: point_calls / iters,
            get_many_calls: get_many_calls / iters,
            batch_keys: batch_keys / iters,
            elapsed_ns: total.as_secs_f64() * 1_000_000_000.0 / iters as f64,
        },
        entries,
    )
}

fn print_row(workload: &str, fetch: Fetch, hit: usize, reading: &Reading, entries: usize) {
    let fetch = match fetch {
        Fetch::Point => "point",
        Fetch::Batched => "batch",
    };
    println!(
        "  {workload:<12} {fetch:<5} hit={hit:>3}%  point_calls={:<6} get_many_calls={:<5} \
         batch_keys={:<6} entries={:<5} elapsed={:>9.1} us",
        reading.point_calls,
        reading.get_many_calls,
        reading.batch_keys,
        entries,
        reading.elapsed_ns / 1_000.0,
    );
}

fn main() {
    let record_count = env_usize("SYNAPSE_HAMT_BENCH_ENTRIES", 4_096).max(1);
    let lookup_key_count = env_usize("SYNAPSE_HAMT_BENCH_LOOKUP_KEYS", 32).max(1);
    let iters = env_usize("SYNAPSE_HAMT_BENCH_ITERS", 40).max(1);

    let entries = (0..record_count)
        .map(|index| {
            (
                "m.room.member".to_owned(),
                format!("@user{index}:example.com"),
                format!("$event{index}"),
            )
        })
        .collect::<Vec<_>>();
    let ((root_hash_bytes, _), nodes) =
        build_root_handle(ROOM_ID, entries.clone()).expect("build HAMT root");
    let root_hash: [u8; 32] = root_hash_bytes
        .as_slice()
        .try_into()
        .expect("root hash is 32 bytes");
    let room_prefix = room_hamt_prefix_raw(ROOM_ID, false).expect("room prefix");
    let structural_key = room_structural_key_raw(ROOM_ID);
    let map = nodes
        .into_iter()
        .map(|(hash, bytes)| {
            let hash: [u8; 32] = hash.try_into().expect("node hash is 32 bytes");
            (node_key(&room_prefix, &hash), bytes)
        })
        .collect::<HashMap<_, _>>();
    let stored_nodes = map.len();

    let queries = (0..lookup_key_count)
        .map(|index| {
            let position = index.saturating_mul(record_count) / lookup_key_count;
            (
                "m.room.member".to_owned(),
                format!("@user{position}:example.com"),
            )
        })
        .collect::<Vec<_>>();

    // Discover the reachable node set for each workload by running it once with
    // a cold cache and taking the nodes that run populated.
    let materialize_warm = new_node_cache();
    let materialize_entries = materialize_state_hamt(
        &CountingStore::new(map.clone(), Fetch::Batched),
        &materialize_warm,
        &room_prefix,
        root_hash,
        &structural_key,
    )
    .expect("warm materialize")
    .len();
    let materialize_nodes = cache_entries(&materialize_warm);

    let lookup_warm = new_node_cache();
    let lookup_entries = lookup_state_hamts(
        &CountingStore::new(map.clone(), Fetch::Batched),
        &lookup_warm,
        vec![(
            room_prefix,
            root_hash,
            structural_key.clone(),
            queries.clone(),
        )],
    )
    .expect("warm lookup")[0]
        .len();
    let lookup_nodes = cache_entries(&lookup_warm);

    println!(
        "HAMT lookup cache sweep (records={record_count}, stored_nodes={stored_nodes}, \
         materialize_nodes={}, lookup_nodes={}, iters={iters})",
        materialize_nodes.len(),
        lookup_nodes.len()
    );

    for (fetch, workload) in [
        (Fetch::Point, "materialize"),
        (Fetch::Batched, "materialize"),
        (Fetch::Point, "lookup"),
        (Fetch::Batched, "lookup"),
    ] {
        for hit in [0_usize, 50, 90, 100] {
            let store = CountingStore::new(map.clone(), fetch);
            let (reading, entries) = match workload {
                "materialize" => measure(
                    &materialize_nodes,
                    hit,
                    &store,
                    |cache| {
                        materialize_state_hamt(
                            &store,
                            cache,
                            &room_prefix,
                            root_hash,
                            &structural_key,
                        )
                        .expect("materialize")
                        .len()
                    },
                    iters,
                ),
                _ => measure(
                    &lookup_nodes,
                    hit,
                    &store,
                    |cache| {
                        lookup_state_hamts(
                            &store,
                            cache,
                            vec![(
                                room_prefix,
                                root_hash,
                                structural_key.clone(),
                                queries.clone(),
                            )],
                        )
                        .expect("lookup")[0]
                            .len()
                    },
                    iters,
                ),
            };
            print_row(workload, fetch, hit, &reading, entries);
            let expected = if workload == "materialize" {
                materialize_entries
            } else {
                lookup_entries
            };
            assert_eq!(entries, expected);
        }
    }
}
