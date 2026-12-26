/*
 * This file is licensed under the Affero General Public License (AGPL) version 3.
 *
 * Copyright (C) 2026 Element Creations Ltd.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * See the GNU Affero General Public License for more details:
 * <https://www.gnu.org/licenses/agpl-3.0.html>.
 */

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use mtxdb::DigestAlgorithm;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyModule, PyModuleMethods};
use rezzy::{
    hamt::{HamtNode, NodeRef, PersistedInternalNode, RootHandle, StateGroupId, StructuralHash},
    incremental::LtHash,
};

type RootHandleParts = ([u8; 32], [u8; 32]);
type PersistedNodeBytes = (StructuralHash, Vec<u8>);
type BuiltRoot = (RootHandleParts, Vec<PersistedNodeBytes>);
type PyRootHandleParts = (Vec<u8>, Vec<u8>);
type PyPersistedNodeBytes = (Vec<u8>, Vec<u8>);
type PyBuiltRoot = (PyRootHandleParts, Vec<PyPersistedNodeBytes>);
type PyBuiltRootWithLattice = (Vec<u8>, Vec<u8>, Vec<u8>, Vec<PyPersistedNodeBytes>);
type PyStateUpdate = (String, String, Option<String>);
type PyAppliedStateUpdate = (Vec<u8>, Vec<u8>, Vec<u8>, Vec<PyPersistedNodeBytes>);
type PyApplyOutcome = (Option<PyAppliedStateUpdate>, Vec<Vec<u8>>);
type PyStateEntry = (String, String, String);
type MaterializationNodes = HashMap<StructuralHash, Arc<HamtNode<String, String>>>;
type PyReachabilityAudit = (Vec<Vec<u8>>, Vec<Vec<u8>>);
type PyStateLookup = (Vec<PyStateEntry>, Vec<Vec<u8>>);

const PACKED_ENTRIES_FORMAT: u8 = 1;

trait StateEntrySink {
    fn push(&mut self, event_type: &str, state_key: &str, event_id: &str) -> Result<(), String>;
}

struct TupleEntrySink {
    entries: Vec<PyStateEntry>,
}

impl StateEntrySink for TupleEntrySink {
    fn push(&mut self, event_type: &str, state_key: &str, event_id: &str) -> Result<(), String> {
        self.entries.push((
            event_type.to_owned(),
            state_key.to_owned(),
            event_id.to_owned(),
        ));
        Ok(())
    }
}

struct PackedEntrySink {
    bytes: Vec<u8>,
    count: u32,
}

impl PackedEntrySink {
    fn new() -> Self {
        Self {
            bytes: vec![PACKED_ENTRIES_FORMAT, 0, 0, 0, 0],
            count: 0,
        }
    }

    fn finish(mut self) -> Result<Vec<u8>, String> {
        self.bytes[1..5].copy_from_slice(&self.count.to_le_bytes());
        Ok(self.bytes)
    }
}

impl StateEntrySink for PackedEntrySink {
    fn push(&mut self, event_type: &str, state_key: &str, event_id: &str) -> Result<(), String> {
        for field in [event_type, state_key, event_id] {
            let length = u32::try_from(field.len())
                .map_err(|_| "state entry field is too long".to_owned())?;
            self.bytes.extend_from_slice(&length.to_le_bytes());
            self.bytes.extend_from_slice(field.as_bytes());
        }
        self.count = self
            .count
            .checked_add(1)
            .ok_or_else(|| "too many state entries".to_owned())?;
        Ok(())
    }
}

#[must_use]
/// Return the canonical rezzy structural namespace for a room.
///
/// Rezzy's HAMT API takes this namespace as caller-provided bytes. For the
/// Matrix state HAMT it is the canonical room ID itself, not a digest of it.
pub fn room_structural_key_raw(room_id: &str) -> Vec<u8> {
    room_id.as_bytes().to_vec()
}

/// Derive a fixed-width, room-scoped prefix used to lay out this room's HAMT
/// nodes contiguously in the embedded engine's flat sorted keyspace (see
/// `database/core.rs`'s `node_key`).
///
/// For MSC4291-style room versions the room ID *is* `!` + base64url(hash(create
/// event)) -- already a uniformly-distributed digest -- so we decode it directly
/// rather than hashing it again. For pre-MSC4291 versions the room ID is an
/// opaque, low-entropy string (`!<random localpart>:<server_name>`), so we
/// hash it with BLAKE3 and truncate the digest. `mtxdb::state_hamt::room_hamt_prefix`
/// is the same derivation, and the offline migration writes stores with it.
///
/// Callers must pass the real `room_version.msc4291_room_ids_as_hashes` flag
/// (the official per-room-version marker) rather than comparing version
/// numbers, since which versions get hash-based room IDs is not simply "v12
/// and above" (e.g. experimental/Hydra versions).
pub fn room_hamt_prefix_raw(
    room_id: &str,
    msc4291_room_ids_as_hashes: bool,
) -> Result<[u8; 8], String> {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};

    const PREFIX_LEN: usize = 8;
    let mut prefix = [0u8; PREFIX_LEN];

    if msc4291_room_ids_as_hashes {
        // MSC4291 room IDs are `!` + base64url(hash) with no `:server_name`
        // suffix, but guard against one anyway (e.g. a future format change)
        // by decoding only the part before any colon.
        let body = room_id
            .strip_prefix('!')
            .unwrap_or(room_id)
            .split(':')
            .next()
            .unwrap_or("");
        let decoded = URL_SAFE_NO_PAD
            .decode(body)
            .map_err(|e| format!("Failed to decode MSC4291 room id as base64url: {e}"))?;
        if decoded.len() < PREFIX_LEN {
            return Err(format!(
                "Decoded MSC4291 room id hash is only {} bytes, expected at least {}",
                decoded.len(),
                PREFIX_LEN
            ));
        }
        prefix.copy_from_slice(&decoded[..PREFIX_LEN]);
    } else {
        let digest = DigestAlgorithm::Blake3.digest(room_id.as_bytes());
        prefix.copy_from_slice(&digest[..PREFIX_LEN]);
    }

    Ok(prefix)
}

fn root_handle_parts(root_handle: &RootHandle) -> RootHandleParts {
    (root_handle.structural_hash, root_handle.state_group_id)
}

fn collect_persisted_nodes(
    node: Arc<HamtNode<String, String>>,
    seen: &mut HashSet<StructuralHash>,
    nodes: &mut Vec<PersistedNodeBytes>,
) {
    if !seen.insert(node.structural_hash) {
        return;
    }

    for child in &node.children {
        if let NodeRef::Resolved(child_node) = child {
            collect_persisted_nodes(child_node.clone(), seen, nodes);
        }
    }

    let persisted: PersistedInternalNode<String, String> = node.as_ref().into();
    nodes.push((node.structural_hash, persisted.encode_v1()));
}

pub(crate) fn build_root_handle_and_nodes(
    room_id: &str,
    entries: Vec<(String, String, String)>,
) -> Result<BuiltRoot, String> {
    let (root_handle, lattice, nodes) = build_root_handle_nodes_and_lattice(room_id, entries)?;
    let _ = lattice;
    Ok((root_handle_parts(&root_handle), nodes))
}

/// Reject duplicate `(event_type, state_key)` entries before building a root.
/// `rezzy::hamt::build_hamt` resolves duplicate keys with "last value wins",
/// while the `LtHash` lattice folds in every entry, so accepting duplicates
/// would make `state_group_id` diverge from the materialized tree.
fn ensure_unique_state_keys(entries: &[(String, String, String)]) -> Result<(), String> {
    let mut seen: HashSet<(&str, &str)> = HashSet::with_capacity(entries.len());
    for (event_type, state_key, _) in entries {
        if !seen.insert((event_type, state_key)) {
            return Err(format!(
                "duplicate state key in state HAMT entries: ({event_type:?}, {state_key:?})"
            ));
        }
    }
    Ok(())
}

/// Same as [`build_root_handle_and_nodes`], but also returns the full,
/// retained `LtHash` lattice — not just its collapsed `state_group_id`
/// digest — so a caller can later apply incremental updates against this
/// root via [`apply_flat_state_updates_impl`] without recomputing the
/// lattice from scratch. See docs/development-gg/persistent-typed-hamt-architecture.md.
fn build_root_handle_nodes_and_lattice(
    room_id: &str,
    entries: Vec<(String, String, String)>,
) -> Result<(RootHandle, LtHash, Vec<PersistedNodeBytes>), String> {
    ensure_unique_state_keys(&entries)?;
    let structural_key = room_structural_key_raw(room_id);
    let mut lattice = LtHash::default();
    for (event_type, state_key, event_id) in &entries {
        lattice.insert(event_type, state_key, event_id);
    }
    let entries = entries
        .into_iter()
        .map(|(event_type, state_key, event_id)| {
            (
                serde_json::to_string(&(event_type, state_key))
                    .expect("state key serialization should not fail"),
                event_id,
            )
        });
    let (root_handle, root_node) =
        rezzy::hamt::build_hamt_root_handle(&structural_key, &lattice, entries);

    let mut seen = HashSet::new();
    let mut nodes = Vec::new();
    collect_persisted_nodes(root_node, &mut seen, &mut nodes);

    Ok((root_handle, lattice, nodes))
}

/// Encodes an `LtHash` lattice as 2048 little-endian bytes (1024 u16 lanes).
/// This is our own persistence format for the *retained* lattice — distinct
/// from `LtHash::digest()`, which collapses it to the 32-byte
/// `state_group_id`. The retained bytes are what a caller must pass back
/// into [`apply_flat_state_updates_impl`] to apply further incremental
/// updates; the digest alone cannot be "un-collapsed".
fn lattice_to_bytes(lattice: &LtHash) -> Vec<u8> {
    lattice.to_bytes()
}

fn lattice_from_bytes(bytes: &[u8]) -> Result<LtHash, String> {
    LtHash::from_bytes(bytes).ok_or_else(|| {
        format!(
            "LtHash lattice must be exactly 2048 bytes, got {}",
            bytes.len()
        )
    })
}

/// Like [`collect_persisted_nodes`], but skips any subtree whose structural
/// hash is already in `known` — i.e. already durable, from the caller's
/// perspective — without even recursing into its children. Because node
/// identity is content-addressed, an unchanged subtree keeps its old hash,
/// so this is exactly the set of nodes an incremental update actually needs
/// to write: the O(changed-path) node set, not the whole reachable tree.
fn collect_new_persisted_nodes(
    node: Arc<HamtNode<String, String>>,
    known: &HashSet<StructuralHash>,
    seen: &mut HashSet<StructuralHash>,
    nodes: &mut Vec<PersistedNodeBytes>,
) {
    if known.contains(&node.structural_hash) {
        return;
    }
    if !seen.insert(node.structural_hash) {
        return;
    }

    for child in &node.children {
        if let NodeRef::Resolved(child_node) = child {
            collect_new_persisted_nodes(child_node.clone(), known, seen, nodes);
        }
    }

    let persisted: PersistedInternalNode<String, String> = node.as_ref().into();
    nodes.push((node.structural_hash, persisted.encode_v1()));
}

fn structural_hash_from_slice(hash_bytes: &[u8]) -> Result<StructuralHash, String> {
    hash_bytes
        .try_into()
        .map_err(|_| "structural hash must be 32 bytes".to_owned())
}

/// The result of applying one or more single-key changes to an existing
/// flat HAMT root, without rebuilding or even fully materializing the tree.
///
/// This is the "load-bearing piece" from
/// docs/development-gg/persistent-typed-hamt-architecture.md: a normal state
/// PDU changes one `(event_type, state_key)` entry, and applying it here
/// costs O(log₃₂ S) path-copied nodes, not O(S) full-map reconstruction.
struct AppliedStateUpdate {
    structural_hash: StructuralHash,
    state_group_id: StateGroupId,
    lattice_bytes: Vec<u8>,
    /// Only the newly created nodes — i.e. excluding anything already
    /// present in the `nodes` the caller supplied. See
    /// [`collect_new_persisted_nodes`].
    new_nodes: Vec<PersistedNodeBytes>,
}

/// Outcome of [`apply_flat_state_updates_impl`]: either the update fully
/// applied, or it hit one or more resolver misses along the way — the
/// caller didn't supply enough already-fetched path nodes. A miss is not an
/// error: it mirrors the existing `lookup_state_entries` contract (see
/// `lookup_from_node_map`) so callers can reuse the same "fetch the missing
/// hashes, retry" loop already used for reads
/// (`_lookup_state_hamt_from_postgres_txn` et al.), discovering one more
/// tree level's worth of missing hashes per retry. Nothing is partially
/// applied either way, since nothing is written to `root` until every
/// update in the batch has resolved successfully.
enum ApplyOutcome {
    Applied(AppliedStateUpdate),
    Missing(HashSet<StructuralHash>),
}

/// Applies a batch of single-key changes to an existing flat HAMT root.
///
/// `root_node_bytes` is the current root node. `nodes` are any additional
/// already-persisted nodes the caller has fetched along the path(s) to the
/// keys being changed — callers are expected to fetch only what's needed for
/// the specific keys in `updates`, not the whole tree.
///
/// `lattice_bytes` is the *retained* 2048-byte `LtHash` for the current
/// root (see [`lattice_to_bytes`]) — not its collapsed `state_group_id` — so
/// the new lattice can be derived homomorphically (subtract the displaced
/// value, add the new one) rather than recomputed from a full entry scan.
///
/// `updates` is `(event_type, state_key, new_event_id)`, where
/// `new_event_id: None` means "remove this key".
fn apply_flat_state_updates_impl(
    room_id: &str,
    root_node_bytes: &[u8],
    nodes: Vec<(Vec<u8>, Vec<u8>)>,
    lattice_bytes: &[u8],
    updates: Vec<(String, String, Option<String>)>,
) -> Result<ApplyOutcome, String> {
    let structural_key = room_structural_key_raw(room_id);
    let mut lattice = lattice_from_bytes(lattice_bytes)?;

    let root_node = decode_persisted_node_with_key(root_node_bytes, &structural_key)?;
    let mut node_map: HashMap<StructuralHash, Arc<HamtNode<String, String>>> = HashMap::new();
    node_map.insert(root_node.structural_hash, root_node.clone());
    for (hash_bytes, node_bytes) in nodes {
        let hash = structural_hash_from_slice(&hash_bytes)?;
        let node = decode_persisted_node_verified(&node_bytes, &structural_key, hash)?;
        node_map.insert(hash, node);
    }
    // Everything supplied by the caller is, by definition, already durable —
    // this is the boundary collect_new_persisted_nodes uses to know what NOT
    // to re-persist.
    let known: HashSet<StructuralHash> = node_map.keys().copied().collect();

    let mut root = root_node;
    for (event_type, state_key, new_event_id) in updates {
        let key = serde_json::to_string(&(&event_type, &state_key))
            .map_err(|e| format!("Failed to encode HAMT state key: {e}"))?;
        let mut resolver =
            |hash: &StructuralHash| -> Result<Arc<HamtNode<String, String>>, StructuralHash> {
                node_map.get(hash).cloned().ok_or(*hash)
            };

        macro_rules! handle_mutate_err {
            ($result:expr) => {
                match $result {
                    Ok(pair) => pair,
                    Err(rezzy::hamt::HamtMutateError::Resolve(missing_hash)) => {
                        return Ok(ApplyOutcome::Missing(HashSet::from([missing_hash])));
                    }
                    Err(rezzy::hamt::HamtMutateError::CorruptNode(reason)) => {
                        return Err(format!("HAMT corrupt node: {reason}"));
                    }
                    Err(rezzy::hamt::HamtMutateError::MaxDepthExceeded { depth }) => {
                        return Err(format!("HAMT maximum depth exceeded at depth {depth}"));
                    }
                }
            };
        }

        match new_event_id {
            Some(new_id) => {
                let (new_root, old_value) = handle_mutate_err!(rezzy::hamt::insert(
                    &root,
                    &structural_key,
                    key,
                    new_id.clone(),
                    &mut resolver
                ));
                match old_value {
                    Some(old) => lattice.replace(&event_type, &state_key, &old, &new_id),
                    None => lattice.insert(&event_type, &state_key, &new_id),
                }
                root = new_root;
            }
            None => {
                let (new_root, old_value) = handle_mutate_err!(rezzy::hamt::remove(
                    &root,
                    &structural_key,
                    key.as_str(),
                    &mut resolver
                ));
                if let Some(old) = old_value {
                    lattice.remove(&event_type, &state_key, &old);
                }
                root = new_root;
            }
        }
        // Register the freshly minted root so later updates in this same
        // batch can resolve through it without re-fetching anything.
        node_map.insert(root.structural_hash, root.clone());
    }

    let mut seen = HashSet::new();
    let mut new_nodes = Vec::new();
    collect_new_persisted_nodes(root.clone(), &known, &mut seen, &mut new_nodes);

    Ok(ApplyOutcome::Applied(AppliedStateUpdate {
        structural_hash: root.structural_hash,
        state_group_id: rezzy::hamt::state_group_id_from_lthash(&lattice),
        lattice_bytes: lattice_to_bytes(&lattice),
        new_nodes,
    }))
}

/// Decode a persisted HAMT node **without verifying** its structural hash
/// against its content, trusting `structural_hash` as given by the caller.
///
/// Only safe to use where the caller cannot possibly supply a mismatched
/// hash/bytes pair from an untrusted source, or where the room's
/// `structural_key` genuinely isn't available (e.g. the embedded-engine
/// materialize/audit paths, which are deliberately keyless -- see their doc
/// comments). Wherever
/// `structural_key` is available, use [`decode_persisted_node_verified`]
/// instead, which actually recomputes the hash from the decoded content and
/// rejects a mismatch.
pub(crate) fn decode_persisted_node_unverified(
    node_bytes: &[u8],
    structural_hash: StructuralHash,
) -> Result<Arc<HamtNode<String, String>>, String> {
    let persisted = PersistedInternalNode::<String, String>::decode_v1_unverified(node_bytes)
        .map_err(|e| format!("Failed to decode persisted HAMT node: {e}"))?;
    let children: Vec<NodeRef<String, String>> = persisted
        .child_hashes
        .into_iter()
        .map(NodeRef::Lazy)
        .collect();
    Ok(Arc::new(HamtNode {
        datamap: persisted.datamap,
        nodemap: persisted.nodemap,
        leaves: persisted.leaves,
        children,
        structural_hash,
    }))
}

/// Decode a persisted HAMT node and verify that `expected_hash` is actually
/// the structural hash of its decoded content under `structural_key` --
/// unlike [`decode_persisted_node_unverified`], a corrupted or substituted
/// `node_bytes`/`expected_hash` pair is rejected rather than silently
/// trusted.
pub(crate) fn decode_persisted_node_verified(
    node_bytes: &[u8],
    structural_key: &[u8],
    expected_hash: StructuralHash,
) -> Result<Arc<HamtNode<String, String>>, String> {
    let node = PersistedInternalNode::<String, String>::decode_v1_verified(
        node_bytes,
        structural_key,
        expected_hash,
    )
    .map_err(|e| format!("Failed to decode persisted HAMT node: {e}"))?;
    Ok(Arc::new(node))
}

/// Decode just enough of a persisted node to read its children's hashes,
/// without reconstructing the full node. Used to drive BFS traversal.
pub(crate) fn node_child_hashes_raw(node_bytes: &[u8]) -> Result<Vec<StructuralHash>, String> {
    let node = PersistedInternalNode::<String, String>::decode_v1_unverified(node_bytes)
        .map_err(|e| format!("Failed to decode persisted HAMT node: {e}"))?;
    Ok(node.child_hashes)
}

/// Decode a persisted HAMT node, computing its structural hash from `structural_key`.
///
/// Use this when the node's hash is not known in advance (e.g. root nodes that
/// were stored only as bytes, without an accompanying hash). When the hash is
/// already known, prefer [`decode_persisted_node_verified`] which additionally
/// checks the result against it.
fn decode_persisted_node_with_key(
    node_bytes: &[u8],
    structural_key: &[u8],
) -> Result<Arc<HamtNode<String, String>>, String> {
    let persisted = PersistedInternalNode::<String, String>::decode_v1_unverified(node_bytes)
        .map_err(|e| format!("Failed to decode persisted HAMT node: {e}"))?;
    let children: Vec<NodeRef<String, String>> = persisted
        .child_hashes
        .into_iter()
        .map(NodeRef::Lazy)
        .collect();
    let structural_hash = HamtNode::<String, String>::compute_structural_hash(
        structural_key,
        persisted.datamap,
        persisted.nodemap,
        &persisted.leaves,
        &children,
    );
    Ok(Arc::new(HamtNode {
        datamap: persisted.datamap,
        nodemap: persisted.nodemap,
        leaves: persisted.leaves,
        children,
        structural_hash,
    }))
}

/// Walk a fully-resolved HAMT (every reachable node present in `node_map`)
/// starting at `root_hash`, emitting `(event_type, state_key, event_id)`
/// triples for every entry.
pub(crate) fn materialize_from_node_map(
    root_hash: &StructuralHash,
    node_map: &HashMap<StructuralHash, Arc<HamtNode<String, String>>>,
) -> Result<Vec<(String, String, String)>, String> {
    let root_node = node_map
        .get(root_hash)
        .cloned()
        .ok_or_else(|| format!("Missing persisted HAMT root node: {root_hash:02x?}"))?;

    let mut entries = Vec::new();
    let mut resolver = |hash: &StructuralHash| -> Result<Arc<HamtNode<String, String>>, String> {
        node_map
            .get(hash)
            .cloned()
            .ok_or_else(|| format!("Missing persisted HAMT node: {hash:02x?}"))
    };

    root_node
        .visit_entries(&mut resolver, &mut |key, value| {
            let (event_type, state_key): (String, String) = serde_json::from_str(key)
                .map_err(|e| format!("Failed to decode HAMT state key: {e}"))?;
            entries.push((event_type, state_key, value.clone()));
            Ok::<(), String>(())
        })
        .map_err(|e| e.to_string())?;

    Ok(entries)
}

/// Materialize directly into the packed wire representation, avoiding the
/// intermediate vector of owned Rust strings used by the compatibility API.
fn pack_materialized_from_node_map(
    root_hash: &StructuralHash,
    node_map: &HashMap<StructuralHash, Arc<HamtNode<String, String>>>,
) -> Result<Vec<u8>, String> {
    let root_node = node_map
        .get(root_hash)
        .cloned()
        .ok_or_else(|| format!("Missing persisted HAMT root node: {root_hash:02x?}"))?;
    let mut output = vec![PACKED_ENTRIES_FORMAT, 0, 0, 0, 0];
    let mut count = 0u32;
    let mut resolver = |hash: &StructuralHash| {
        node_map
            .get(hash)
            .cloned()
            .ok_or_else(|| format!("Missing persisted HAMT node: {hash:02x?}"))
    };
    root_node
        .visit_entries(&mut resolver, &mut |key, value| {
            let (event_type, state_key): (String, String) = serde_json::from_str(key)
                .map_err(|e| format!("Failed to decode HAMT state key: {e}"))?;
            for field in [&event_type, &state_key, value] {
                let length = u32::try_from(field.len())
                    .map_err(|_| "state entry field is too long".to_owned())?;
                output.extend_from_slice(&length.to_le_bytes());
                output.extend_from_slice(field.as_bytes());
            }
            count = count
                .checked_add(1)
                .ok_or_else(|| "too many state entries".to_owned())?;
            Ok::<(), String>(())
        })
        .map_err(|e| e.to_string())?;
    output[1..5].copy_from_slice(&count.to_le_bytes());
    Ok(output)
}

#[allow(dead_code)]
pub(crate) fn lookup_from_node_map(
    root_hash: &StructuralHash,
    structural_key: &[u8],
    keys: &[(String, String)],
    node_map: &HashMap<StructuralHash, Arc<HamtNode<String, String>>>,
) -> Result<(Vec<PyStateEntry>, HashSet<StructuralHash>), String> {
    let mut sink = TupleEntrySink {
        entries: Vec::new(),
    };
    let missing = lookup_from_node_map_into(root_hash, structural_key, keys, node_map, &mut sink)?;
    Ok((sink.entries, missing))
}

fn lookup_from_node_map_into<S: StateEntrySink>(
    root_hash: &StructuralHash,
    structural_key: &[u8],
    keys: &[(String, String)],
    node_map: &HashMap<StructuralHash, Arc<HamtNode<String, String>>>,
    sink: &mut S,
) -> Result<HashSet<StructuralHash>, String> {
    let encoded_keys = keys
        .iter()
        .map(|(event_type, state_key)| {
            serde_json::to_string(&(event_type, state_key))
                .map_err(|e| format!("Failed to encode HAMT state key: {e}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    lookup_from_node_map_preencoded_into(
        root_hash,
        structural_key,
        keys,
        &encoded_keys,
        node_map,
        sink,
    )
}

/// Equivalent to [`lookup_from_node_map`], except callers retrying a lookup
/// while fetching missing nodes can serialize the query keys only once.
pub(crate) fn lookup_from_node_map_preencoded(
    root_hash: &StructuralHash,
    structural_key: &[u8],
    keys: &[(String, String)],
    encoded_keys: &[String],
    node_map: &HashMap<StructuralHash, Arc<HamtNode<String, String>>>,
) -> Result<(Vec<PyStateEntry>, HashSet<StructuralHash>), String> {
    let mut sink = TupleEntrySink {
        entries: Vec::new(),
    };
    let missing = lookup_from_node_map_preencoded_into(
        root_hash,
        structural_key,
        keys,
        encoded_keys,
        node_map,
        &mut sink,
    )?;
    Ok((sink.entries, missing))
}

fn lookup_from_node_map_preencoded_into<S: StateEntrySink>(
    root_hash: &StructuralHash,
    structural_key: &[u8],
    keys: &[(String, String)],
    encoded_keys: &[String],
    node_map: &HashMap<StructuralHash, Arc<HamtNode<String, String>>>,
    sink: &mut S,
) -> Result<HashSet<StructuralHash>, String> {
    debug_assert_eq!(keys.len(), encoded_keys.len());
    let root_node = node_map
        .get(root_hash)
        .cloned()
        .ok_or_else(|| format!("Missing persisted HAMT root node: {root_hash:02x?}"))?;
    let mut missing = HashSet::new();

    for ((event_type, state_key), key) in keys.iter().zip(encoded_keys) {
        let mut resolver = |hash: &StructuralHash| {
            node_map.get(hash).cloned().ok_or_else(|| {
                missing.insert(*hash);
            })
        };
        if let Ok(Some(event_id)) = root_node.search(structural_key, key, &mut resolver) {
            sink.push(event_type, state_key, &event_id)?;
        }
    }

    Ok(missing)
}

fn structural_hash_from_bytes(hash_bytes: Vec<u8>) -> Result<StructuralHash, PyErr> {
    hash_bytes
        .try_into()
        .map_err(|_| pyo3::exceptions::PyValueError::new_err("structural hash must be 32 bytes"))
}

#[pyfunction]
#[pyo3(text_signature = "(room_id, /)")]
pub fn room_structural_key(room_id: &str) -> PyResult<Vec<u8>> {
    Ok(room_structural_key_raw(room_id))
}

/// See `room_hamt_prefix_raw` for the derivation. `msc4291_room_ids_as_hashes`
/// must come from the caller's real `RoomVersion.msc4291_room_ids_as_hashes`.
#[pyfunction]
#[pyo3(text_signature = "(room_id, msc4291_room_ids_as_hashes, /)")]
pub fn room_hamt_prefix(room_id: &str, msc4291_room_ids_as_hashes: bool) -> PyResult<Vec<u8>> {
    room_hamt_prefix_raw(room_id, msc4291_room_ids_as_hashes)
        .map(|prefix| prefix.to_vec())
        .map_err(pyo3::exceptions::PyValueError::new_err)
}

#[pyfunction]
#[pyo3(text_signature = "(room_id, entries, /)")]
pub fn build_root_handle(
    room_id: &str,
    entries: Vec<(String, String, String)>,
) -> PyResult<PyBuiltRoot> {
    let (root_handle_parts, nodes) = build_root_handle_and_nodes(room_id, entries)
        .map_err(pyo3::exceptions::PyRuntimeError::new_err)?;

    Ok((
        (root_handle_parts.0.to_vec(), root_handle_parts.1.to_vec()),
        nodes
            .into_iter()
            .map(|(hash, bytes)| (hash.to_vec(), bytes))
            .collect(),
    ))
}

#[pyfunction]
#[pyo3(text_signature = "(room_id, entries, /)")]
pub fn build_root_handle_with_lattice(
    room_id: &str,
    entries: Vec<(String, String, String)>,
) -> PyResult<PyBuiltRootWithLattice> {
    let (root_handle, lattice, nodes) = build_root_handle_nodes_and_lattice(room_id, entries)
        .map_err(pyo3::exceptions::PyRuntimeError::new_err)?;

    Ok((
        root_handle.structural_hash.to_vec(),
        root_handle.state_group_id.to_vec(),
        lattice_to_bytes(&lattice),
        nodes
            .into_iter()
            .map(|(hash, bytes)| (hash.to_vec(), bytes))
            .collect(),
    ))
}

#[pyfunction]
#[pyo3(text_signature = "(room_id, root_node_bytes, nodes, lattice_bytes, updates, /)")]
pub fn apply_flat_state_updates(
    room_id: &str,
    root_node_bytes: Vec<u8>,
    nodes: Vec<(Vec<u8>, Vec<u8>)>,
    lattice_bytes: Vec<u8>,
    updates: Vec<PyStateUpdate>,
) -> PyResult<PyApplyOutcome> {
    let outcome =
        apply_flat_state_updates_impl(room_id, &root_node_bytes, nodes, &lattice_bytes, updates)
            .map_err(pyo3::exceptions::PyRuntimeError::new_err)?;

    Ok(match outcome {
        ApplyOutcome::Applied(applied) => (
            Some((
                applied.structural_hash.to_vec(),
                applied.state_group_id.to_vec(),
                applied.lattice_bytes,
                applied
                    .new_nodes
                    .into_iter()
                    .map(|(hash, bytes)| (hash.to_vec(), bytes))
                    .collect(),
            )),
            Vec::new(),
        ),
        ApplyOutcome::Missing(missing) => (
            None,
            missing.into_iter().map(|hash| hash.to_vec()).collect(),
        ),
    })
}

/// Materialize a state group's entries from already-fetched node bytes.
///
/// Unlike [`lookup_state_entries`], this takes no `room_id`
/// and so cannot recompute (and therefore cannot verify) nodes' structural
/// hashes against their content -- it trusts that `nodes` genuinely came from
/// this room's Postgres `state_hamt_nodes` table, keyed by `structural_hash`.
#[pyfunction]
#[pyo3(text_signature = "(root_node_bytes, nodes, /)")]
pub fn materialize_state_entries(
    root_node_bytes: Vec<u8>,
    nodes: Vec<(Vec<u8>, Vec<u8>)>,
) -> PyResult<Vec<PyStateEntry>> {
    let (root_hash, node_map) = parse_materialization_nodes(&root_node_bytes, nodes)?;

    materialize_from_node_map(&root_hash, &node_map)
        .map_err(pyo3::exceptions::PyRuntimeError::new_err)
}

fn parse_materialization_nodes(
    root_node_bytes: &[u8],
    nodes: Vec<(Vec<u8>, Vec<u8>)>,
) -> PyResult<(StructuralHash, MaterializationNodes)> {
    let mut root_hash = None;
    let mut node_map = HashMap::new();
    for (hash_bytes, node_bytes) in nodes {
        let hash = structural_hash_from_bytes(hash_bytes)?;
        if node_bytes == root_node_bytes {
            root_hash = Some(hash);
        }
        let node = decode_persisted_node_unverified(&node_bytes, hash)
            .map_err(pyo3::exceptions::PyRuntimeError::new_err)?;
        node_map.insert(hash, node);
    }
    let root_hash = root_hash.ok_or_else(|| {
        pyo3::exceptions::PyValueError::new_err("root_node_bytes not found in nodes list")
    })?;
    Ok((root_hash, node_map))
}

/// Materialize entries into a compact versioned byte buffer. The buffer is
/// `[version:u8][count:u32][len:u32][utf8]...`, with three fields per entry:
/// event type, state key, and event ID.
#[pyfunction]
#[pyo3(text_signature = "(root_node_bytes, nodes, /)")]
pub fn materialize_state_entries_packed(
    root_node_bytes: Vec<u8>,
    nodes: Vec<(Vec<u8>, Vec<u8>)>,
) -> PyResult<Py<PyBytes>> {
    let (root_hash, node_map) = parse_materialization_nodes(&root_node_bytes, nodes)?;
    let packed = pack_materialized_from_node_map(&root_hash, &node_map)
        .map_err(pyo3::exceptions::PyRuntimeError::new_err)?;
    Python::attach(|py| Ok(PyBytes::new(py, &packed).unbind()))
}

/// Look up a set of `(event_type, state_key)` entries in a room's HAMT,
/// given a pool of already-fetched `(hash, node_bytes)` pairs.
///
/// `nodes` may contain entries irrelevant to this room -- callers resolving
/// several state groups in one batch (e.g.
/// `_lookup_state_hamt_from_postgres_many_txn`) share one fetched-node pool
/// across every group's call, including nodes belonging to entirely
/// different rooms that were never meant to be dereferenced by *this* room's
/// tree. So nodes are decoded unverified up front, and only verified after
/// the lookup, scoped to whatever actually turned out to be reachable from
/// `root_hash` -- which structurally can never include another room's nodes
/// (their hashes never appear as a child of this room's nodes). A
/// verification failure there is the real thing this function exists to
/// catch: corrupted/substituted bytes for a node this room's own tree
/// actually depends on.
fn lookup_state_entries_impl<S: StateEntrySink>(
    structural_key: &[u8],
    root_node_bytes: &[u8],
    nodes: Vec<(StructuralHash, Vec<u8>)>,
    keys: &[(String, String)],
    sink: &mut S,
) -> Result<Vec<StructuralHash>, String> {
    let root_node = decode_persisted_node_with_key(root_node_bytes, structural_key)?;
    let root_hash = root_node.structural_hash;
    let mut node_map = HashMap::from([(root_hash, root_node)]);
    let mut raw_bytes: HashMap<StructuralHash, Vec<u8>> = HashMap::new();
    for (hash, node_bytes) in nodes {
        let node = decode_persisted_node_unverified(&node_bytes, hash)?;
        raw_bytes.insert(hash, node_bytes);
        node_map.insert(hash, node);
    }

    let missing = lookup_from_node_map_into(&root_hash, structural_key, keys, &node_map, sink)?;
    // Verify only nodes actually reachable from this root: the fetched batch can
    // legitimately contain nodes for other rooms.
    let mut seen = HashSet::from([root_hash]);
    let mut stack = vec![root_hash];
    while let Some(hash) = stack.pop() {
        if let Some(bytes) = raw_bytes.get(&hash) {
            decode_persisted_node_verified(bytes, structural_key, hash)?;
        }
        if let Some(node) = node_map.get(&hash) {
            for child in &node.children {
                let child_hash = child.structural_hash();
                if seen.insert(child_hash) {
                    stack.push(child_hash);
                }
            }
        }
    }
    Ok(missing.into_iter().collect())
}

#[pyfunction]
#[pyo3(text_signature = "(room_id, root_node_bytes, nodes, keys, /)")]
pub fn lookup_state_entries(
    room_id: &str,
    root_node_bytes: Vec<u8>,
    nodes: Vec<(Vec<u8>, Vec<u8>)>,
    keys: Vec<(String, String)>,
) -> PyResult<PyStateLookup> {
    let structural_key = room_structural_key_raw(room_id);
    let nodes = nodes
        .into_iter()
        .map(|(hash_bytes, node_bytes)| {
            structural_hash_from_bytes(hash_bytes).map(|hash| (hash, node_bytes))
        })
        .collect::<PyResult<Vec<_>>>()?;
    let mut sink = TupleEntrySink {
        entries: Vec::new(),
    };
    let missing =
        lookup_state_entries_impl(&structural_key, &root_node_bytes, nodes, &keys, &mut sink)
            .map_err(pyo3::exceptions::PyRuntimeError::new_err)?;
    Ok((
        sink.entries,
        missing.into_iter().map(|hash| hash.to_vec()).collect(),
    ))
}

/// Lookup state entries and return the same compact representation as
/// [`materialize_state_entries_packed`], followed by missing node hashes.
#[pyfunction]
#[pyo3(text_signature = "(room_id, root_node_bytes, nodes, keys, /)")]
pub fn lookup_state_entries_packed(
    room_id: &str,
    root_node_bytes: Vec<u8>,
    nodes: Vec<(Vec<u8>, Vec<u8>)>,
    keys: Vec<(String, String)>,
) -> PyResult<(Py<PyBytes>, Vec<Vec<u8>>)> {
    let structural_key = room_structural_key_raw(room_id);
    let nodes = nodes
        .into_iter()
        .map(|(hash_bytes, node_bytes)| {
            structural_hash_from_bytes(hash_bytes).map(|hash| (hash, node_bytes))
        })
        .collect::<PyResult<Vec<_>>>()?;
    let mut sink = PackedEntrySink::new();
    let missing =
        lookup_state_entries_impl(&structural_key, &root_node_bytes, nodes, &keys, &mut sink)
            .map_err(pyo3::exceptions::PyRuntimeError::new_err)?;
    let packed = sink
        .finish()
        .map_err(pyo3::exceptions::PyRuntimeError::new_err)?;
    Python::attach(|py| {
        Ok((
            PyBytes::new(py, &packed).unbind(),
            missing.into_iter().map(|hash| hash.to_vec()).collect(),
        ))
    })
}

#[pyfunction]
#[pyo3(text_signature = "(node_bytes, /)")]
pub fn node_child_hashes(node_bytes: Vec<u8>) -> PyResult<Vec<Vec<u8>>> {
    let hashes =
        node_child_hashes_raw(&node_bytes).map_err(pyo3::exceptions::PyRuntimeError::new_err)?;
    Ok(hashes.into_iter().map(|hash| hash.to_vec()).collect())
}

/// Audits reachability across a batch of nodes spanning potentially many
/// rooms at once, so (like [`materialize_state_entries`]) it has no
/// `room_id` and cannot verify nodes' structural hashes
/// against their content.
#[pyfunction]
#[pyo3(text_signature = "(roots, universe, nodes, /)")]
pub fn reachability_audit(
    roots: Vec<Vec<u8>>,
    universe: Vec<Vec<u8>>,
    nodes: Vec<(Vec<u8>, Vec<u8>)>,
) -> PyResult<PyReachabilityAudit> {
    let mut node_map: HashMap<StructuralHash, Arc<HamtNode<String, String>>> = HashMap::new();

    for (hash_bytes, node_bytes) in nodes {
        let hash = structural_hash_from_bytes(hash_bytes)?;
        let node = decode_persisted_node_unverified(&node_bytes, hash)
            .map_err(pyo3::exceptions::PyRuntimeError::new_err)?;
        node_map.insert(hash, node);
    }

    let roots = roots
        .into_iter()
        .map(structural_hash_from_bytes)
        .map(|hash| {
            hash.and_then(|hash| {
                node_map.get(&hash).cloned().ok_or_else(|| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!(
                        "Missing HAMT root node: {hash:02x?}"
                    ))
                })
            })
        })
        .collect::<PyResult<Vec<_>>>()?;
    let universe = universe
        .into_iter()
        .map(structural_hash_from_bytes)
        .collect::<PyResult<Vec<_>>>()?;

    let mut resolver = |hash: &StructuralHash| -> Result<Arc<HamtNode<String, String>>, String> {
        node_map
            .get(hash)
            .cloned()
            .ok_or_else(|| format!("Missing persisted HAMT node: {hash:02x?}"))
    };

    let audit = rezzy::hamt::bitmap_node_reachability_audit(roots, universe, &mut resolver)
        .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(format!("{e:?}")))?;
    let reachable = audit
        .reachable
        .iter()
        .map(|idx| {
            audit.universe.hash_at(idx).ok_or_else(|| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "HAMT bitmap audit returned out-of-range reachable index: {idx}"
                ))
            })
        })
        .map(|hash| hash.map(|hash| hash.to_vec()))
        .collect::<PyResult<Vec<_>>>()?;
    let unreachable = audit
        .unreachable
        .iter()
        .map(|idx| {
            audit.universe.hash_at(idx).ok_or_else(|| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "HAMT bitmap audit returned out-of-range unreachable index: {idx}"
                ))
            })
        })
        .map(|hash| hash.map(|hash| hash.to_vec()))
        .collect::<PyResult<Vec<_>>>()?;

    Ok((reachable, unreachable))
}

#[pyfunction]
#[pyo3(text_signature = "(roots, universe, nodes, /)")]
pub fn unreachable_node_hashes(
    roots: Vec<Vec<u8>>,
    universe: Vec<Vec<u8>>,
    nodes: Vec<(Vec<u8>, Vec<u8>)>,
) -> PyResult<Vec<Vec<u8>>> {
    reachability_audit(roots, universe, nodes).map(|(_, unreachable)| unreachable)
}

pub fn register_module(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    let child_module = PyModule::new(py, "state_hamt")?;
    child_module.add_function(wrap_pyfunction!(room_structural_key, &child_module)?)?;
    child_module.add_function(wrap_pyfunction!(room_hamt_prefix, &child_module)?)?;
    child_module.add_function(wrap_pyfunction!(build_root_handle, &child_module)?)?;
    child_module.add_function(wrap_pyfunction!(
        build_root_handle_with_lattice,
        &child_module
    )?)?;
    child_module.add_function(wrap_pyfunction!(apply_flat_state_updates, &child_module)?)?;
    child_module.add_function(wrap_pyfunction!(materialize_state_entries, &child_module)?)?;
    child_module.add_function(wrap_pyfunction!(
        materialize_state_entries_packed,
        &child_module
    )?)?;
    child_module.add_function(wrap_pyfunction!(lookup_state_entries, &child_module)?)?;
    child_module.add_function(wrap_pyfunction!(
        lookup_state_entries_packed,
        &child_module
    )?)?;
    child_module.add_function(wrap_pyfunction!(node_child_hashes, &child_module)?)?;
    child_module.add_function(wrap_pyfunction!(reachability_audit, &child_module)?)?;
    child_module.add_function(wrap_pyfunction!(unreachable_node_hashes, &child_module)?)?;
    m.add_submodule(&child_module)?;

    py.import("sys")?
        .getattr("modules")?
        .set_item("synapse.synapse_rust.state_hamt", &child_module)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn expect_applied(outcome: Result<ApplyOutcome, String>, msg: &str) -> AppliedStateUpdate {
        match outcome.expect(msg) {
            ApplyOutcome::Applied(applied) => applied,
            ApplyOutcome::Missing(missing) => panic!("unexpected missing nodes: {missing:02x?}"),
        }
    }

    #[test]
    fn apply_flat_state_updates_reports_missing_node_for_retry() {
        // A caller that supplied only the root (no path nodes) must get back
        // a retryable Missing outcome, not a hard error -- this is what lets
        // Python reuse the existing lookup_state_entries-style retry loop
        // (see _lookup_state_hamt_from_postgres_txn) instead of a bespoke
        // error-handling path.
        let room_id = "!room:test.example";
        let entries: Vec<(String, String, String)> = (0..200)
            .map(|i| {
                (
                    "m.room.member".to_owned(),
                    format!("@user-{i}:test.example"),
                    format!("${i}"),
                )
            })
            .collect();
        let (root_handle, lattice, nodes) = build_root_handle_nodes_and_lattice(room_id, entries)
            .expect("initial root should build");
        let root_bytes = nodes
            .iter()
            .find(|(hash, _)| *hash == root_handle.structural_hash)
            .map(|(_, bytes)| bytes.clone())
            .expect("root node must be among the built nodes");

        let outcome = apply_flat_state_updates_impl(
            room_id,
            &root_bytes,
            Vec::new(), // deliberately withhold every non-root node
            &lattice_to_bytes(&lattice),
            vec![(
                "m.room.member".to_owned(),
                "@user-150:test.example".to_owned(),
                Some("$replaced".to_owned()),
            )],
        )
        .expect("should not be a hard error");

        match outcome {
            ApplyOutcome::Missing(missing) => assert!(
                !missing.is_empty(),
                "expected at least one missing hash to retry with"
            ),
            ApplyOutcome::Applied(_) => {
                panic!("expected a Missing outcome when path nodes were withheld")
            }
        }
    }

    #[test]
    fn apply_flat_state_updates_matches_full_rebuild_with_few_new_nodes() {
        // The load-bearing property: a one-key change against an existing
        // root must (a) converge on exactly what a full rebuild of the
        // resulting state would produce, and (b) write only a small,
        // depth-bounded number of new nodes — not O(S). This is what
        // separates the incremental update path from the "materialize full
        // state, rebuild everything" cost this whole design exists to avoid.
        let room_id = "!room:test.example";
        let mut entries: Vec<(String, String, String)> = (0..300)
            .map(|i| {
                (
                    "m.room.member".to_owned(),
                    format!("@user-{i}:test.example"),
                    format!("$original-{i}"),
                )
            })
            .collect();
        entries.push((
            "m.room.create".to_owned(),
            String::new(),
            "$create".to_owned(),
        ));

        let (root_handle, lattice, nodes) =
            build_root_handle_nodes_and_lattice(room_id, entries.clone())
                .expect("initial root should build");
        let total_node_count = nodes.len();
        let root_bytes = nodes
            .iter()
            .find(|(hash, _)| *hash == root_handle.structural_hash)
            .map(|(_, bytes)| bytes.clone())
            .expect("root node must be among the built nodes");

        // --- Replace one existing key ---
        let changed_key = "@user-150:test.example".to_owned();
        let applied = expect_applied(
            apply_flat_state_updates_impl(
                room_id,
                &root_bytes,
                nodes.iter().map(|(h, b)| (h.to_vec(), b.clone())).collect(),
                &lattice_to_bytes(&lattice),
                vec![(
                    "m.room.member".to_owned(),
                    changed_key.clone(),
                    Some("$replaced-150".to_owned()),
                )],
            ),
            "incremental replace should apply",
        );

        assert!(
            applied.new_nodes.len() < 10,
            "expected a small, depth-bounded number of new nodes for one \
             changed key out of {}, got {}",
            entries.len(),
            applied.new_nodes.len()
        );
        assert!(
            applied.new_nodes.len() < total_node_count,
            "incremental update must not rewrite the whole tree"
        );

        let mut rebuilt_entries = entries.clone();
        let idx = rebuilt_entries
            .iter()
            .position(|(_, sk, _)| sk == &changed_key)
            .expect("changed key must exist in original entries");
        rebuilt_entries[idx].2 = "$replaced-150".to_owned();
        let (rebuilt_parts, _) = build_root_handle_and_nodes(room_id, rebuilt_entries.clone())
            .expect("full rebuild should build");

        assert_eq!(
            applied.structural_hash, rebuilt_parts.0,
            "incrementally updated root must have the same structural_hash as a full rebuild \
             of the resulting state (canonical CHAMP shape)"
        );
        assert_eq!(
            applied.state_group_id, rebuilt_parts.1,
            "incrementally updated root must have the same cross-server state_group_id as a \
             full rebuild of the resulting state"
        );

        // --- Insert a brand-new key on top of the already-updated root ---
        let applied_root_bytes = applied
            .new_nodes
            .iter()
            .find(|(hash, _)| *hash == applied.structural_hash)
            .map(|(_, bytes)| bytes.clone())
            .expect("updated root must be among the newly persisted nodes");
        let mut combined_nodes = nodes;
        combined_nodes.extend(applied.new_nodes.clone());

        let applied2 = expect_applied(
            apply_flat_state_updates_impl(
                room_id,
                &applied_root_bytes,
                combined_nodes
                    .iter()
                    .map(|(h, b)| (h.to_vec(), b.clone()))
                    .collect(),
                &applied.lattice_bytes,
                vec![(
                    "m.room.member".to_owned(),
                    "@user-999:test.example".to_owned(),
                    Some("$new-999".to_owned()),
                )],
            ),
            "incremental insert should apply",
        );

        assert!(
            applied2.new_nodes.len() < 10,
            "expected a small, depth-bounded number of new nodes for one new key, got {}",
            applied2.new_nodes.len()
        );

        let mut rebuilt_entries2 = rebuilt_entries;
        rebuilt_entries2.push((
            "m.room.member".to_owned(),
            "@user-999:test.example".to_owned(),
            "$new-999".to_owned(),
        ));
        let (rebuilt_parts2, _) = build_root_handle_and_nodes(room_id, rebuilt_entries2)
            .expect("second full rebuild should build");

        assert_eq!(applied2.structural_hash, rebuilt_parts2.0);
        assert_eq!(applied2.state_group_id, rebuilt_parts2.1);
    }

    #[test]
    fn apply_flat_state_updates_remove_matches_full_rebuild() {
        let room_id = "!room:test.example";
        let entries: Vec<(String, String, String)> = (0..50)
            .map(|i| {
                (
                    "m.room.member".to_owned(),
                    format!("@user-{i}:test.example"),
                    format!("${i}"),
                )
            })
            .collect();

        let (root_handle, lattice, nodes) =
            build_root_handle_nodes_and_lattice(room_id, entries.clone())
                .expect("initial root should build");
        let root_bytes = nodes
            .iter()
            .find(|(hash, _)| *hash == root_handle.structural_hash)
            .map(|(_, bytes)| bytes.clone())
            .expect("root node must be among the built nodes");

        let removed_key = "@user-7:test.example".to_owned();
        let applied = expect_applied(
            apply_flat_state_updates_impl(
                room_id,
                &root_bytes,
                nodes.iter().map(|(h, b)| (h.to_vec(), b.clone())).collect(),
                &lattice_to_bytes(&lattice),
                vec![("m.room.member".to_owned(), removed_key.clone(), None)],
            ),
            "incremental remove should apply",
        );

        let rebuilt_entries: Vec<_> = entries
            .into_iter()
            .filter(|(_, sk, _)| sk != &removed_key)
            .collect();
        let (rebuilt_parts, _) = build_root_handle_and_nodes(room_id, rebuilt_entries)
            .expect("full rebuild after removal should build");

        assert_eq!(applied.structural_hash, rebuilt_parts.0);
        assert_eq!(applied.state_group_id, rebuilt_parts.1);
    }

    #[test]
    fn lattice_bytes_roundtrip() {
        let mut lattice = LtHash::default();
        lattice.insert("m.room.create", "", "$abc");
        lattice.insert("m.room.member", "@a:test", "$def");

        let bytes = lattice_to_bytes(&lattice);
        assert_eq!(bytes.len(), 2048);
        let decoded = lattice_from_bytes(&bytes).expect("lattice should decode");
        assert_eq!(lattice.digest(), decoded.digest());
    }

    #[test]
    fn structural_key_is_deterministic() {
        let room_id = "!room:test.example";

        let key1 = room_structural_key_raw(room_id);
        let key2 = room_structural_key_raw(room_id);
        let other_key = room_structural_key_raw("!other:test.example");

        assert_eq!(key1, key2);
        assert_ne!(key1, other_key);
        assert_eq!(key1, room_id.as_bytes());
    }

    #[test]
    fn room_hamt_prefix_is_deterministic_and_room_scoped() {
        let room_id = "!AbCdEfGhIjKlMnOpQr:test.example";
        let other_room_id = "!ZyXwVuTsRqPoNmLkJi:test.example";

        let prefix1 = room_hamt_prefix_raw(room_id, false).unwrap();
        let prefix2 = room_hamt_prefix_raw(room_id, false).unwrap();
        let other_prefix = room_hamt_prefix_raw(other_room_id, false).unwrap();

        assert_eq!(prefix1, prefix2);
        assert_ne!(prefix1, other_prefix);
        assert_eq!(prefix1.len(), 8);
        // The mtxdb CLI converts and reads stores under the same prefix.
        assert_eq!(
            hex::encode(room_hamt_prefix_raw("!room:test.example", false).unwrap()),
            "2fb55c933b8a960a"
        );
    }

    #[test]
    fn room_hamt_prefix_decodes_msc4291_room_ids_without_rehashing() {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        // A 32-byte "create event reference hash", as msc4291 room IDs encode.
        let create_event_hash = [42u8; 32];
        let room_id = format!("!{}", URL_SAFE_NO_PAD.encode(create_event_hash));

        let prefix = room_hamt_prefix_raw(&room_id, true).unwrap();

        // The prefix should be exactly the leading 8 bytes of the decoded
        // hash -- i.e. derived directly from the room ID, not re-hashed
        // through the (server-secret-salted) v1-v11 path.
        assert_eq!(prefix, create_event_hash[..8]);
    }

    #[test]
    fn room_hamt_prefix_rejects_invalid_msc4291_room_id() {
        assert!(room_hamt_prefix_raw("!not-valid-base64!!!", true).is_err());
    }

    #[test]
    fn build_root_handle_returns_root_and_persisted_nodes() {
        let room_id = "!room:test.example";
        let entries = vec![
            (
                "m.room.member".to_owned(),
                "@alice:test.example".to_owned(),
                "$1".to_owned(),
            ),
            ("m.room.name".to_owned(), "".to_owned(), "$2".to_owned()),
            ("m.room.topic".to_owned(), "".to_owned(), "$3".to_owned()),
        ];

        let ((structural_hash, state_group_id), nodes) =
            build_root_handle_and_nodes(room_id, entries).expect("HAMT root should build");

        assert_eq!(structural_hash.len(), 32);
        assert_eq!(state_group_id.len(), 32);
        assert!(!nodes.is_empty());
        assert!(nodes
            .iter()
            .all(|(hash, bytes)| hash.len() == 32 && !bytes.is_empty()));
    }

    #[test]
    fn duplicate_state_keys_are_rejected() {
        let entries: Vec<(String, String, String)> = ["$1", "$2"]
            .map(|id| ("m.room.name".to_owned(), String::new(), id.to_owned()))
            .into();
        assert!(build_root_handle_and_nodes("!r:test", entries).is_err());
    }

    #[test]
    fn materialize_state_entries_roundtrips_root() {
        let room_id = "!room:test.example";
        let entries = vec![
            (
                "m.room.member".to_owned(),
                "@alice:test.example".to_owned(),
                "$1".to_owned(),
            ),
            ("m.room.name".to_owned(), "".to_owned(), "$2".to_owned()),
        ];

        let ((root_hash, _), nodes) =
            build_root_handle_and_nodes(room_id, entries).expect("HAMT root should build");

        let root_bytes = nodes
            .iter()
            .find(|(hash, _)| hash == &root_hash)
            .map(|(_, bytes)| bytes.clone())
            .expect("root node should exist");

        let recovered = materialize_state_entries(
            root_bytes,
            nodes
                .into_iter()
                .map(|(hash, bytes)| (hash.to_vec(), bytes))
                .collect(),
        )
        .expect("HAMT materialization should work");

        assert!(!recovered.is_empty());
        assert!(recovered
            .iter()
            .any(|(etype, state_key, event_id)| etype == "m.room.member"
                && state_key == "@alice:test.example"
                && event_id == "$1"));
        assert!(recovered.iter().any(|(_, _, event_id)| event_id == "$2"));
        assert_eq!(root_hash.len(), 32);
    }

    #[test]
    fn lookup_state_entries_fetches_only_requested_paths() {
        let room_id = "!room:test.example";
        let entries = (0..1_000)
            .map(|i| {
                (
                    "m.room.member".to_owned(),
                    format!("@user-{i}:test.example"),
                    format!("${i}"),
                )
            })
            .collect::<Vec<_>>();
        let ((root_hash, _), nodes) =
            build_root_handle_and_nodes(room_id, entries).expect("HAMT root should build");
        let all_nodes = nodes
            .into_iter()
            .map(|(hash, bytes)| {
                decode_persisted_node_unverified(&bytes, hash)
                    .map(|node| (hash, node))
                    .expect("node should decode")
            })
            .collect::<HashMap<_, _>>();
        let root_only = HashMap::from([(
            root_hash,
            all_nodes
                .get(&root_hash)
                .cloned()
                .expect("root should exist"),
        )]);
        let keys = vec![
            (
                "m.room.member".to_owned(),
                "@user-42:test.example".to_owned(),
            ),
            (
                "m.room.member".to_owned(),
                "@missing:test.example".to_owned(),
            ),
        ];
        let structural_key = room_structural_key_raw(room_id);

        let (partial, missing) =
            lookup_from_node_map(&root_hash, &structural_key, &keys, &root_only)
                .expect("partial lookup should identify missing nodes");
        assert!(partial.is_empty());
        assert!(!missing.is_empty());
        assert!(missing.len() < all_nodes.len());

        let (found, missing) = lookup_from_node_map(&root_hash, &structural_key, &keys, &all_nodes)
            .expect("complete lookup should work");
        assert!(missing.is_empty());
        assert_eq!(
            found,
            vec![(
                "m.room.member".to_owned(),
                "@user-42:test.example".to_owned(),
                "$42".to_owned()
            )]
        );
    }

    #[test]
    fn lookup_state_entries_rejects_substituted_reachable_flat_node() {
        let room_id = "!room:test.example";
        let entries = (0..1_000)
            .map(|i| {
                (
                    "m.room.member".to_owned(),
                    format!("@user-{i}:test.example"),
                    format!("${i}"),
                )
            })
            .collect::<Vec<_>>();
        let ((root_hash, _), mut nodes) = build_root_handle_and_nodes(room_id, entries).unwrap();
        let root_bytes = nodes
            .iter()
            .find(|(hash, _)| *hash == root_hash)
            .map(|(_, bytes)| bytes.clone())
            .unwrap();
        let child_hash = node_child_hashes_raw(&root_bytes)
            .unwrap()
            .into_iter()
            .next()
            .expect("large flat root should have a child");

        // The substituted bytes are valid node bytes, but do not match the
        // structural hash under which they were supplied.
        nodes
            .iter_mut()
            .find(|(hash, _)| *hash == child_hash)
            .expect("child should be persisted")
            .1 = root_bytes.clone();

        let structural_key = room_structural_key_raw(room_id);
        assert!(lookup_state_entries_impl(
            &structural_key,
            &root_bytes,
            nodes,
            &[],
            &mut TupleEntrySink {
                entries: Vec::new()
            },
        )
        .is_err());
    }

    #[test]
    fn lookup_state_entries_impl_tolerates_another_rooms_nodes_in_the_batch() {
        // Regression test for a real production bug: callers resolving
        // several state groups in one round (e.g.
        // `_lookup_state_hamt_from_postgres_many_txn`) share one fetched-node
        // pool across every group's `lookup_state_entries` call, so it can
        // legitimately contain nodes belonging to a different room. Eagerly
        // verifying every supplied node against *this* room's key used to
        // reject the lookup outright over a hash mismatch that was never a
        // real problem -- reproduced against real sytest/Complement failures
        // (cross-room backfill pagination, room-upgrade search) once
        // `lookup_state_entries` started verifying node hashes for real.
        let room_id = "!room:test.example";
        let other_room_id = "!other:test.example";

        let entries = vec![("m.room.name".to_owned(), "".to_owned(), "$name".to_owned())];
        let ((root_hash, _), nodes) =
            build_root_handle_and_nodes(room_id, entries).expect("HAMT root should build");
        let root_node_bytes = nodes
            .iter()
            .find(|(hash, _)| *hash == root_hash)
            .map(|(_, bytes)| bytes.clone())
            .expect("root node bytes should be present");

        let other_entries = vec![(
            "m.room.name".to_owned(),
            "".to_owned(),
            "$other-name".to_owned(),
        )];
        let ((_other_root_hash, _), other_nodes) =
            build_root_handle_and_nodes(other_room_id, other_entries)
                .expect("HAMT root should build");

        // Simulate the shared multi-room fetch pool: this room's own nodes,
        // plus another room's, exactly as `_lookup_state_hamt_from_postgres_many_txn`
        // would hand them to `lookup_state_entries`.
        let combined_nodes: Vec<(StructuralHash, Vec<u8>)> =
            nodes.into_iter().chain(other_nodes).collect();

        let structural_key = room_structural_key_raw(room_id);
        let keys = vec![("m.room.name".to_owned(), "".to_owned())];

        let mut sink = TupleEntrySink {
            entries: Vec::new(),
        };
        let missing = lookup_state_entries_impl(
            &structural_key,
            &root_node_bytes,
            combined_nodes,
            &keys,
            &mut sink,
        )
        .expect("lookup must not fail just because the batch also carries another room's nodes");
        assert!(missing.is_empty());
        assert_eq!(
            sink.entries,
            vec![("m.room.name".to_owned(), "".to_owned(), "$name".to_owned())]
        );
    }

    #[test]
    fn unreachable_node_hashes_reports_orphan_root() {
        let room_id = "!room:test.example";
        let live_entries = vec![("m.room.name".to_owned(), "".to_owned(), "$live".to_owned())];
        let orphan_entries = vec![(
            "m.room.topic".to_owned(),
            "".to_owned(),
            "$orphan".to_owned(),
        )];

        let ((_, _), live_nodes) = build_root_handle_and_nodes(room_id, live_entries)
            .expect("live HAMT root should build");
        let ((_, _), orphan_nodes) = build_root_handle_and_nodes(room_id, orphan_entries)
            .expect("orphan HAMT root should build");

        let (live_root_hash, _live_root_bytes) = live_nodes
            .last()
            .cloned()
            .expect("live root node should exist");
        let (orphan_root_hash, _) = orphan_nodes
            .last()
            .cloned()
            .expect("orphan root node should exist");
        let all_nodes: Vec<_> = live_nodes
            .into_iter()
            .chain(orphan_nodes)
            .map(|(hash, bytes)| (hash.to_vec(), bytes))
            .collect();
        let universe: Vec<_> = all_nodes.iter().map(|(hash, _)| hash.clone()).collect();

        let (reachable, unreachable) =
            reachability_audit(vec![live_root_hash.to_vec()], universe, all_nodes)
                .expect("reachability audit should succeed");

        assert!(reachable.contains(&live_root_hash.to_vec()));
        assert!(!reachable.contains(&orphan_root_hash.to_vec()));
        assert!(unreachable.contains(&orphan_root_hash.to_vec()));
        assert!(!unreachable.contains(&live_root_hash.to_vec()));
    }

    #[test]
    fn multi_room_selective_lookup_divergent_shapes() {
        let room_id_1 = "!room1:test.example";
        let room_id_2 = "!room2:test.example";
        let key_1 = room_structural_key_raw(room_id_1);
        let key_2 = room_structural_key_raw(room_id_2);

        // Room 1: 50 member events (deep tree) + room name
        let mut entries_1 = vec![("m.room.name".to_owned(), "".to_owned(), "$name1".to_owned())];
        for i in 0..50 {
            entries_1.push((
                "m.room.member".to_owned(),
                format!("@user{i}:test.example"),
                format!("$event_1_{i}"),
            ));
        }

        // Room 2: different types (topic, join_rules, power_levels)
        let entries_2 = vec![
            (
                "m.room.topic".to_owned(),
                "".to_owned(),
                "$topic2".to_owned(),
            ),
            (
                "m.room.join_rules".to_owned(),
                "".to_owned(),
                "$rules2".to_owned(),
            ),
            (
                "m.room.power_levels".to_owned(),
                "".to_owned(),
                "$power2".to_owned(),
            ),
        ];

        let ((root_hash_1, _), nodes_1) =
            build_root_handle_and_nodes(room_id_1, entries_1).unwrap();
        let ((root_hash_2, _), nodes_2) =
            build_root_handle_and_nodes(room_id_2, entries_2).unwrap();

        // Shared multi-room node map (simulating the shared node cache/fetcher)
        let mut combined_nodes: HashMap<StructuralHash, Arc<HamtNode<String, String>>> =
            HashMap::new();
        for (h, node_bytes) in nodes_1.into_iter().chain(nodes_2) {
            let node = decode_persisted_node_unverified(&node_bytes, h).unwrap();
            combined_nodes.insert(h, node);
        }

        // 1. Look up m.room.member @user25:test.example in Room 1
        let query_1 = vec![(
            "m.room.member".to_owned(),
            "@user25:test.example".to_owned(),
        )];
        let (found_1, missing_1) =
            lookup_from_node_map(&root_hash_1, &key_1, &query_1, &combined_nodes).unwrap();
        assert!(missing_1.is_empty());
        assert_eq!(
            found_1,
            vec![(
                "m.room.member".to_owned(),
                "@user25:test.example".to_owned(),
                "$event_1_25".to_owned()
            )]
        );

        // 2. Look up m.room.topic and m.room.power_levels in Room 2
        let query_2 = vec![
            ("m.room.topic".to_owned(), "".to_owned()),
            ("m.room.power_levels".to_owned(), "".to_owned()),
        ];
        let (found_2, missing_2) =
            lookup_from_node_map(&root_hash_2, &key_2, &query_2, &combined_nodes).unwrap();
        assert!(missing_2.is_empty());
        assert_eq!(found_2.len(), 2);
        assert!(found_2.contains(&(
            "m.room.topic".to_owned(),
            "".to_owned(),
            "$topic2".to_owned()
        )));
        assert!(found_2.contains(&(
            "m.room.power_levels".to_owned(),
            "".to_owned(),
            "$power2".to_owned()
        )));

        // 3. Verify cross-room isolation: Querying room 2 for room 1's key returns empty
        let (found_isolated, missing_isolated) =
            lookup_from_node_map(&root_hash_2, &key_2, &query_1, &combined_nodes).unwrap();
        assert!(missing_isolated.is_empty());
        assert!(found_isolated.is_empty());
    }
}
