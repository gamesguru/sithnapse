use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::Duration;

use mtxdb::csr_adjacency::{sync_all_tails, CsrAdjacency};
use mtxdb::edge_log::EdgeLog;
use mtxdb::short_id::{GraphReader, ReadOnlyGraph};
use mtxdb::storage::{DigestAlgorithm, StorageError};
use mtxdb::{
    derive_collection_id, derive_group_full_id, derive_member_collection_id_from_group,
    CollectionMetadata, DatabaseLayout, FrameIdPolicy, GroupCommitConfig, NodeData, NodeId,
    PackfileStorage, PayloadPolicy, ReadPlanPolicy, RecordIdentityRule, ShardType, StorageEngine,
    MEMBER_NAMESPACE_INTL,
};
use mtxdb::{Database, DatabaseTransaction};
use once_cell::sync::OnceCell;
use pyo3::{create_exception, exceptions::PyException, prelude::*, PyTypeInfo};

use super::embedded_timeline;

create_exception!(
    synapse.synapse_rust.mtxdb_engine,
    StaleReadError,
    PyException,
    "An mtxdb transaction read a collection version that changed before commit"
);

/// First 16 bytes of BLAKE3 over a domain-separated storage key.
fn blake3_node_id(input: &[u8]) -> NodeId {
    mtxdb::event_record_id(input)
}

fn parse_pool_tag(pool_tag: u8) -> PyResult<ShardType> {
    match pool_tag {
        0 => Ok(ShardType::EventDag),
        1 => Ok(ShardType::State),
        2 => Ok(ShardType::ServerInfo),
        _ => Err(pyo3::exceptions::PyValueError::new_err(format!(
            "invalid mtxdb pool tag {pool_tag}; expected 0 (event DAG), 1 (state), or 2 (server info)"
        ))),
    }
}

#[cfg(test)]
mod pool_tag_tests {
    use super::{parse_pool_tag, ShardType};

    #[test]
    fn pool_tags_are_contiguous_and_one_per_pool() {
        assert_eq!(parse_pool_tag(0).unwrap(), ShardType::EventDag);
        assert_eq!(parse_pool_tag(1).unwrap(), ShardType::State);
        assert_eq!(parse_pool_tag(2).unwrap(), ShardType::ServerInfo);
        assert!(parse_pool_tag(3).is_err());
    }
}

fn parse_collection_id(collection_id: Vec<u8>) -> PyResult<[u8; 16]> {
    collection_id.try_into().map_err(|bytes: Vec<u8>| {
        pyo3::exceptions::PyValueError::new_err(format!(
            "collection_id must be exactly 16 bytes, got {}",
            bytes.len()
        ))
    })
}

fn parse_node_ids(node_ids: Vec<Vec<u8>>) -> PyResult<Vec<NodeId>> {
    node_ids
        .into_iter()
        .map(|node_id| {
            let len = node_id.len();
            node_id.try_into().map_err(|_: Vec<u8>| {
                pyo3::exceptions::PyValueError::new_err(format!(
                    "each node_id must be exactly 16 bytes, got {len}"
                ))
            })
        })
        .collect()
}

fn stale_read_error(pool: ShardType, collection_id: [u8; 16], expected: u64, actual: u64) -> PyErr {
    StaleReadError::new_err((
        format!(
            "stale read on {} collection {:02x?}: expected {}, actual {}",
            pool.as_str(),
            collection_id,
            expected,
            actual
        ),
        pool.as_str(),
        collection_id.to_vec(),
        expected,
        actual,
    ))
}

fn map_versioned_storage_error(error: StorageError) -> PyErr {
    match error {
        StorageError::StaleRead {
            pool,
            collection_id,
            expected,
            actual,
        } => stale_read_error(pool, collection_id, expected, actual),
        StorageError::WouldBlock(message) => pyo3::exceptions::PyBlockingIOError::new_err(message),
        StorageError::Io(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
            pyo3::exceptions::PyBlockingIOError::new_err(error.to_string())
        }
        StorageError::Unsupported(message) => pyo3::exceptions::PyRuntimeError::new_err(message),
        other => pyo3::exceptions::PyRuntimeError::new_err(other.to_string()),
    }
}

use crate::database::hamt_store::{NodeStore, ROOM_PREFIX_LEN};

struct MtxdbPools {
    state: Arc<PackfileStorage>,
    event_dag: Arc<PackfileStorage>,
    server_info: Arc<PackfileStorage>,
    shared_database: Option<Arc<Database>>,
    read_graph: Option<Arc<ReadOnlyGraph>>,
}

/// Base directory for the state_group -> room_prefix room-index file (see
/// `room_index` module below), set by `open_client` and cleared by
/// `close_client`.
static ROOM_INDEX_DIR: Mutex<Option<std::path::PathBuf>> = Mutex::new(None);

/// The open store. `None` until `open_client`/`open_client_read_only` opens
/// it, and again after `close_client` drops it. A plain `OnceCell` is not
/// enough: tests open one root per homeserver (state-group ids restart at 1
/// in each fresh SQL database, and keys are unsalted), so they must be able
/// to close and reopen between cases.
static DBS: Mutex<Option<Arc<MtxdbPools>>> = Mutex::new(None);
/// Whether this process opened mtxdb writable (`open_client`) or
/// read-only (`open_client_read_only`). Checked by every mutating
/// pyfunction via `assert_writable()` before touching any fd -- a
/// read-only-opened handle fails a write at the OS level, but not until
/// flush time, by which point the failed write is already buffered and a
/// subsequent failed rollback can permanently poison the shard for every
/// process sharing it. Gating once here, at the single choke point every
/// mutating call passes through, means no future write door can reopen
/// that hole the way a per-Python-callsite guard could.
static WRITE_MODE: Mutex<Option<bool>> = Mutex::new(None);
/// Serializes the semantic collision check with the corresponding root write
/// within this process. Cross-process writers are serialized by the mtxdb
/// writer handle, while this closes the read/check/write window between local
/// Python workers sharing the process.
static STATE_HAMT_ROOT_WRITE_LOCK: OnceCell<Mutex<()>> = OnceCell::new();
/// Serializes no-WAL updates to the EventDag event-locator values. In that
/// mode Synapse has one writer process; this closes the read/modify/write
/// window between its local workers.
pub(crate) static EVENT_LOCATOR_WRITE_LOCK: Mutex<()> = Mutex::new(());
/// The pid that actually opened `DBS`, recorded alongside it. `DBS` is a
/// process-global slot; under a fork()-based worker launcher a
/// child that inherits an already-`Some` `DBS` from its parent's address
/// space must not silently reuse those fds as if it had opened them
/// itself -- see `check_pid_guard`.
static OPENER_PID: Mutex<Option<u32>> = Mutex::new(None);

/// Root directory `DBS` was opened from. The process-global slot is reused by
/// successive homeservers in one process, so a second open with a different
/// path must be rejected rather than silently serving the first root's data
/// (state-group ids and event ids are keyed without a namespace).
static OPENED_ROOT: Mutex<Option<std::path::PathBuf>> = Mutex::new(None);

/// Raises if this process opened mtxdb read-only (or never opened it),
/// before any mutating pyfunction touches a fd. See `WRITE_MODE`'s doc
/// comment for why this must be the single choke point, not a per-caller
/// guard.
/// True when this process opened the store read-only.
pub(crate) fn opened_read_only() -> bool {
    matches!(WRITE_MODE.lock().map(|mode| *mode), Ok(Some(false)))
}

pub(crate) fn assert_writable() -> PyResult<()> {
    let write_mode = *WRITE_MODE
        .lock()
        .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("WRITE_MODE lock poisoned"))?;
    match write_mode {
        Some(true) => Ok(()),
        Some(false) => Err(pyo3::exceptions::PyRuntimeError::new_err(
            "mtxdb opened read-only in this process; refusing to write \
             (this is a routing bug -- writes must only be attempted on \
             the process that opened mtxdb via open_client)",
        )),
        None => Err(pyo3::exceptions::PyRuntimeError::new_err(
            "mtxdb not opened in this process",
        )),
    }
}

/// Returns `Ok(true)` if `DBS` is already open *in this process* and the
/// caller (`open_client`/`open_client_read_only`) should short-circuit
/// as a no-op, exactly as the old `DBS.get().is_some()` check did.
///
/// Returns `Err` instead of `Ok(true)` when `DBS` is `Some` but was
/// opened by a *different* pid -- i.e. this process inherited it via
/// `fork()` rather than opening it itself. Silently reusing inherited
/// fds here is exactly the fork-inheritance hazard: two processes
/// sharing one fd with independently-diverging in-memory bookkeeping
/// (buffered writes, file_len tracking) is how a flush lands on invalid
/// file state. There is no live incident this closes (the launcher in
/// use opens mtxdb strictly post-fork, per the topology audit), but a
/// future pre-fork opener would otherwise reintroduce it silently.
fn check_pid_guard() -> PyResult<bool> {
    let is_open = DBS
        .lock()
        .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("DBS lock poisoned"))?
        .is_some();
    if !is_open {
        return Ok(false);
    }
    let current = std::process::id();
    let opener = *OPENER_PID
        .lock()
        .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("OPENER_PID lock poisoned"))?;
    match opener {
        Some(opener) if opener == current => Ok(true),
        opener => Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
            "mtxdb DBS state was inherited from another process (opener \
             pid {opener:?}, current pid {current}); refusing to reuse \
             fds across a fork boundary"
        ))),
    }
}

/// Like [`check_pid_guard`], but also verifies that an already-open store was
/// opened from `path`. Returns `Ok(true)` when the caller should short-circuit
/// because this process already has exactly this root open; an `Err` when it is
/// a different root, so a new homeserver cannot silently read and write the
/// previous homeserver's store.
fn check_already_open(path: &str) -> PyResult<bool> {
    if !check_pid_guard()? {
        return Ok(false);
    }
    let requested = std::path::PathBuf::from(path);
    let opened = OPENED_ROOT
        .lock()
        .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("OPENED_ROOT lock poisoned"))?;
    match opened.as_ref() {
        Some(opened) if *opened == requested => Ok(true),
        Some(opened) => Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
            "mtxdb is already open at {}; refusing to open {} in the same \
             process. Call close_client() first (each homeserver needs its \
             own root).",
            opened.display(),
            requested.display()
        ))),
        // Already open but the path was never recorded (only possible for a
        // store opened before this guard existed): preserve the old no-op.
        None => Ok(true),
    }
}

/// Serialize all read-modify-write cycles through the embedded engine.
/// The mtxdb `StorageEngine` trait has no atomic increment or transaction API,
/// so we hold this across get→put_many for counters and auth-chain manifests.
/// Only one SQL transaction runs at a time via the DB pool, so contention is
/// negligible.
pub(crate) static RMW_LOCK: Mutex<()> = Mutex::new(());

#[cfg(test)]
struct RepointTestHook {
    event_id: String,
    staged: std::sync::mpsc::Sender<()>,
    resume: std::sync::mpsc::Receiver<()>,
}

#[cfg(test)]
static REPOINT_TEST_HOOK: Mutex<Option<RepointTestHook>> = Mutex::new(None);

/// Semantic counters for state-group refcount RMWs. These deliberately live
/// beside the Synapse wrapper rather than in generic mtxdb runtime stats:
/// only this layer knows that a missing counter means initialization.
static REFCOUNT_INITS: AtomicU64 = AtomicU64::new(0);
static REFCOUNT_EXISTING: AtomicU64 = AtomicU64::new(0);

/// Transactions that have been started but not yet committed or aborted.
/// `close_client` refuses to detach the store while one is open: the
/// transaction's own `Arc<Database>` is not visible in the pools reference
/// count, and dropping the pools underneath it would leave an overlay that
/// can still publish into a store whose caches and directory registration are
/// gone.
static ACTIVE_TRANSACTIONS: AtomicUsize = AtomicUsize::new(0);

/// Whether a deferred adjacency append has left a tail unsynced since the last
/// explicit flush. Lets production syncs skip `sync_all_tails` entirely when
/// every append took the durable path.
static ADJACENCY_TAIL_DIRTY: AtomicBool = AtomicBool::new(false);

/// Number of times the deferred adjacency tails were actually flushed (dirty
/// tails synced), whichever path asked: an explicit sync, a close, or the
/// coalescer's timer.
static ADJACENCY_TAIL_FLUSHES: AtomicU64 = AtomicU64::new(0);

/// Serialises adjacency tail flushes so a caller never returns while another
/// caller's flush of the same tails is still running.
static ADJACENCY_FLUSH: Mutex<()> = Mutex::new(());

pub(crate) fn mark_adjacency_tail_dirty() {
    ADJACENCY_TAIL_DIRTY.store(true, Ordering::SeqCst);
}

fn pools() -> PyResult<Arc<MtxdbPools>> {
    DBS.lock()
        .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("DBS lock poisoned"))?
        .as_ref()
        .map(Arc::clone)
        .ok_or_else(|| pyo3::exceptions::PyRuntimeError::new_err("mtxdb not opened"))
}

pub(crate) fn state_db() -> PyResult<Arc<PackfileStorage>> {
    Ok(Arc::clone(&pools()?.state))
}

/// The writer's shared-WAL database, if this process opened one.
pub(crate) fn shared_database() -> PyResult<Option<Arc<Database>>> {
    Ok(pools()?.shared_database.as_ref().map(Arc::clone))
}

pub(crate) fn event_dag_db() -> PyResult<Arc<PackfileStorage>> {
    Ok(Arc::clone(&pools()?.event_dag))
}

pub(crate) fn server_info_db() -> PyResult<Arc<PackfileStorage>> {
    Ok(Arc::clone(&pools()?.server_info))
}

fn room_index_dir() -> PyResult<std::path::PathBuf> {
    ROOM_INDEX_DIR
        .lock()
        .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("ROOM_INDEX_DIR lock poisoned"))?
        .clone()
        .ok_or_else(|| pyo3::exceptions::PyRuntimeError::new_err("mtxdb not opened"))
}

/// Read view for adjacency lookups: the writer's `Database`, or the read-only
/// view a worker opened.
pub(crate) enum CsrReader {
    Writer(Arc<Database>),
    ReadOnly(Arc<ReadOnlyGraph>),
}

impl GraphReader for CsrReader {
    fn layout(&self) -> &DatabaseLayout {
        match self {
            Self::Writer(db) => GraphReader::layout(&**db),
            Self::ReadOnly(graph) => GraphReader::layout(&**graph),
        }
    }

    fn read_nodes(
        &self,
        pool: ShardType,
        collection: &[u8; 16],
        ids: &[NodeId],
    ) -> Result<Vec<Option<NodeData>>, StorageError> {
        match self {
            Self::Writer(db) => GraphReader::read_nodes(&**db, pool, collection, ids),
            Self::ReadOnly(graph) => GraphReader::read_nodes(&**graph, pool, collection, ids),
        }
    }
}

pub(crate) fn csr_reader() -> PyResult<CsrReader> {
    let pools = pools()?;
    if let Some(db) = pools.shared_database.as_ref() {
        return Ok(CsrReader::Writer(Arc::clone(db)));
    }
    pools
        .read_graph
        .as_ref()
        .map(|graph| CsrReader::ReadOnly(Arc::clone(graph)))
        .ok_or_else(|| {
            pyo3::exceptions::PyRuntimeError::new_err("mtxdb adjacency reader unavailable")
        })
}

/// The writer's `Database`, for adjacency writes.
pub(crate) fn csr_writer() -> PyResult<Arc<Database>> {
    assert_writable()?;
    pools()?
        .shared_database
        .as_ref()
        .map(Arc::clone)
        .ok_or_else(|| {
            pyo3::exceptions::PyRuntimeError::new_err("mtxdb adjacency writer unavailable")
        })
}

const RETRYABLE_READ_ERROR_PREFIX: &str = "__MTXDB_RETRYABLE_READ__: ";

/// Journal/checkpoint contention: either mtxdb's dedicated `WouldBlock`
/// variant (e.g. read-committed reload failed or checkpoint coverage
/// advanced) or an I/O `WouldBlock`. Corruption is never contention.
pub(crate) fn is_retryable_contention(error: &StorageError) -> bool {
    matches!(error, StorageError::WouldBlock(_))
        || matches!(
            error,
            StorageError::Io(io_error) if io_error.kind() == std::io::ErrorKind::WouldBlock
        )
}

/// Preserve journal contention as a retryable Python I/O error. Other storage
/// failures remain runtime errors so corruption is never retried as contention.
pub(crate) fn map_read_storage_error(error: StorageError) -> PyErr {
    let retryable = is_retryable_contention(&error);
    let message = format!("mtxdb get_read_committed error: {error}");
    if retryable {
        pyo3::exceptions::PyBlockingIOError::new_err(message)
    } else {
        pyo3::exceptions::PyRuntimeError::new_err(message)
    }
}

/// The generic HAMT NodeStore API carries string errors. Prefix transient
/// journal contention so its Python boundary can restore the retryable type.
fn storage_error_to_hamt_string(error: StorageError) -> String {
    if is_retryable_contention(&error) {
        format!("{RETRYABLE_READ_ERROR_PREFIX}{error}")
    } else {
        error.to_string()
    }
}

fn map_hamt_read_error(error: String) -> PyErr {
    if let Some(message) = error.strip_prefix(RETRYABLE_READ_ERROR_PREFIX) {
        pyo3::exceptions::PyBlockingIOError::new_err(message.to_owned())
    } else {
        pyo3::exceptions::PyRuntimeError::new_err(error)
    }
}

fn shard_type_for_key(key: &[u8]) -> ShardType {
    if key.starts_with(b"event_json:") || key.starts_with(b"prev_event_edges:") {
        ShardType::EventDag
    } else {
        ShardType::State
    }
}

fn db_for_shard_type(shard_type: ShardType) -> PyResult<Arc<PackfileStorage>> {
    match shard_type {
        ShardType::State => state_db(),
        ShardType::EventDag => event_dag_db(),
        ShardType::ServerInfo => server_info_db(),
    }
}

// -----------------------------------------------------------------------------
// HAMT Node Mapping
// -----------------------------------------------------------------------------

/// Extracts the room prefix and structural hash from a full node key.
fn parse_node_key(key: &[u8]) -> Option<([u8; ROOM_PREFIX_LEN], [u8; 32])> {
    if !key.starts_with(b"hamt:node:") {
        return None;
    }
    if key.len() != 91 {
        return None;
    }

    let room_prefix_hex = &key[10..26];
    let mut room_prefix = [0u8; ROOM_PREFIX_LEN];
    if hex::decode_to_slice(room_prefix_hex, &mut room_prefix).is_err() {
        return None;
    }

    let hash_hex = &key[27..91];
    let mut hash = [0u8; 32];
    if hex::decode_to_slice(hash_hex, &mut hash).is_err() {
        return None;
    }

    Some((room_prefix, hash))
}

/// Derive a HAMT root's `NodeId` within its room's own State collection --
/// a fixed `b"hamt:root:"` tag plus the namespace (still needed here: a
/// room's own collection is otherwise keyed only by the bare `state_group`
/// int, and different trial-test namespaces sharing one physical mtxdb
/// store can otherwise collide on the same state_group id -- see
/// tests/utils.py's default_config) plus the state_group, hashed and
/// truncated the same way kv_node_id/chain_node_id already derive node
/// ids from non-hash-shaped keys. Distinct from any real structural-hash
/// node id in that collection with overwhelming probability, the same
/// margin already relied on for kv_node_id's own use.
/// Operational root *pointer*: the room's integer state-group key addressed to
/// the canonical `StateGroupId`, not to the encoded root itself.
///
/// The encoded root (an `MTHR` record whose 2 KiB state-group lattice dominates
/// the value) is stored exactly once per `StateGroupId`, under
/// [`state_group_root_node_id`]. This record is the cheap 32-byte hop that lets
/// several state groups -- including state groups in other rooms that resolved
/// to identical state -- share that single copy, and it is what
/// `get_state_hamt_roots_for_room` follows to find the root.
fn root_node_id(state_group: i64) -> [u8; 16] {
    let mut buf = Vec::with_capacity(b"hamt:root:".len() + 8);
    buf.extend_from_slice(b"hamt:root:");
    buf.extend_from_slice(&state_group.to_be_bytes());
    blake3_node_id(&buf)
}

/// Semantic root index key, addressing the room's canonical LtHash-derived state
/// identity to the single encoded root stored for it.
fn state_group_root_node_id(state_group_id: &[u8; 32]) -> [u8; 16] {
    let mut buf = Vec::with_capacity(b"hamt:root-id:v1:".len() + 32);
    buf.extend_from_slice(b"hamt:root-id:v1:");
    buf.extend_from_slice(state_group_id);
    blake3_node_id(&buf)
}

fn state_group_refcount_node_id(state_group_id: &[u8; 32]) -> [u8; 16] {
    let mut buf = Vec::with_capacity(b"hamt:root-refcount:v1:".len() + 32);
    buf.extend_from_slice(b"hamt:root-refcount:v1:");
    buf.extend_from_slice(state_group_id);
    blake3_node_id(&buf)
}

/// Decode the canonical LtHash digest from an encoded `MTHR\x01` root.
/// The lattice is the final 2048 bytes of the root record.
fn root_record_parts(value: &[u8]) -> Result<(Vec<u8>, String, &[u8]), String> {
    if value.len() < 7 || &value[..4] != b"MTHR" || value[4] != 1 {
        return Err("invalid or unsupported HAMT root record".to_owned());
    }
    let prefix_len = u16::from_be_bytes([value[5], value[6]]) as usize;
    let room_len_offset = 7usize
        .checked_add(prefix_len)
        .ok_or_else(|| "HAMT root prefix length overflow".to_owned())?;
    let room_len_end = room_len_offset
        .checked_add(2)
        .ok_or_else(|| "HAMT root room length overflow".to_owned())?;
    let room_len_bytes = value
        .get(room_len_offset..room_len_end)
        .ok_or_else(|| "truncated HAMT root record".to_owned())?;
    let room_len = u16::from_be_bytes([room_len_bytes[0], room_len_bytes[1]]) as usize;
    let lattice_start = room_len_end
        .checked_add(room_len)
        .and_then(|offset| offset.checked_add(32))
        .ok_or_else(|| "HAMT root length overflow".to_owned())?;
    let lattice_end = lattice_start
        .checked_add(2048)
        .ok_or_else(|| "HAMT root lattice length overflow".to_owned())?;
    if value.len() != lattice_end {
        return Err("HAMT root record must contain exactly one 2048-byte lattice".to_owned());
    }
    let room_prefix = value[7..room_len_offset].to_vec();
    let room_id = std::str::from_utf8(&value[room_len_end..room_len_end + room_len])
        .map_err(|_| "HAMT root record contains invalid UTF-8 room ID".to_owned())?
        .to_owned();
    Ok((room_prefix, room_id, &value[lattice_start..lattice_end]))
}

fn state_group_id_from_root_value(value: &[u8]) -> Result<[u8; 32], String> {
    let (_, _, lattice_bytes) = root_record_parts(value)?;
    let mut lattice = [0u16; 1024];
    for (index, chunk) in lattice_bytes.as_chunks::<2>().0.iter().enumerate() {
        lattice[index] = u16::from_le_bytes(*chunk);
    }
    Ok(rezzy::hamt::state_group_id_from_lthash(
        &rezzy::incremental::LtHash::from_lanes(lattice),
    ))
}

fn state_group_id_from_root_value_for_room(
    value: &[u8],
    expected_room_prefix: &[u8],
) -> Result<[u8; 32], String> {
    let (room_prefix, room_id, _) = root_record_parts(value)?;
    if room_prefix != expected_room_prefix {
        return Err("HAMT root record room prefix does not match its collection".to_owned());
    }
    // Production callers pass the fixed-width derived room prefix, which is
    // not reversible to the Matrix room ID. When a full room ID is supplied
    // (as in legacy/tests), it is still possible to validate both fields.
    if expected_room_prefix.len() != ROOM_PREFIX_LEN
        && state_hamt_room_id(&room_id) != room_id_from_prefix(expected_room_prefix)
    {
        return Err("HAMT root record room ID does not match its collection".to_owned());
    }
    state_group_id_from_root_value(value)
}

fn deduplicate_root_node_pairs(
    pairs: Vec<(NodeId, NodeData)>,
) -> Result<Vec<(NodeId, NodeData)>, &'static str> {
    let mut unique_pairs: HashMap<NodeId, NodeData> = HashMap::new();
    for (node_id, value) in pairs {
        if let Some(previous) = unique_pairs.get(&node_id) {
            if previous.bytes.as_ref() != value.bytes.as_ref() {
                return Err("duplicate derived HAMT node ID with different values in one batch");
            }
        } else {
            unique_pairs.insert(node_id, value);
        }
    }
    Ok(unique_pairs.into_iter().collect())
}

// -----------------------------------------------------------------------------
// Collection Group & Member Identity Derivations
// -----------------------------------------------------------------------------
// Ownership & Contract Division:
// - `mtxdb` owns derivation, wire encoding, and validation (recomputing the
//   128-bit member collection key from group canonical ID and member namespace,
//   and detecting 128-bit truncation collisions when an existing collection's
//   stored full identity/namespace disagrees with requested metadata).
// - `sithnapse` supplies the Matrix-specific canonical ID (`!room:server`),
//   member namespace (`STAT`, `EVNT`, `PREV`, `AUTH`), role, and schema.
//
// Metadata & Hierarchy Distinctions:
// - Physical pool:      State (incl. edges) / Events (known from layout handle)
// - Member namespace:   STAT / EVNT / PREV / AUTH
// - Group canonical ID: !room:server
// - Group full logical: derived 256-bit BLAKE3 digest
// - Member collection:  derived 128-bit routing key (the collection key itself;
//                       not stored as a redundant metadata field)

/// Domain separation prefix for collection group full logical ID derivation.
pub const GROUP_DOMAIN_PREFIX: &[u8] = b"mtxdb/group/v1";

/// Domain separation prefix for member collection ID derivation.
pub const MEMBER_DOMAIN_PREFIX: &[u8] = b"mtxdb/member/v1";

/// Derive the full 256-bit logical identity for a collection group / entity (e.g. `!room:server`):
/// `BLAKE3-256("mtxdb/group/v1" || group_canonical_id)`
#[must_use]
pub fn group_full_logical_id(group_canonical_id: &[u8]) -> [u8; 32] {
    derive_group_full_id(group_canonical_id)
}

/// Derive the 128-bit physical collection ID for a member collection within its pool:
/// `BLAKE3-256("mtxdb/member/v1" || member_namespace || group_full_logical_id)[0..16]`
#[must_use]
pub fn member_collection_id(tag: [u8; 4], group_full_logical_id: &[u8; 32]) -> [u8; 16] {
    derive_member_collection_id_from_group(tag, *group_full_logical_id)
        .expect("member namespace is one of the mtxdb-defined namespaces")
}

/// Derive the State HAMT room collection ID from its room entity canonical ID (`!room:server`).
#[must_use]
pub(crate) fn state_hamt_room_id(room_id: &str) -> [u8; 16] {
    let group_digest = group_full_logical_id(room_id.as_bytes());
    member_collection_id(*b"STAT", &group_digest)
}

fn room_id_from_prefix(room_prefix: &[u8]) -> [u8; 16] {
    if !room_prefix.is_empty() && room_prefix[0] == b'!' {
        if let Ok(room_id) = std::str::from_utf8(room_prefix) {
            return state_hamt_room_id(room_id);
        }
    }

    let mut hasher = DigestAlgorithm::Blake3.hasher();
    hasher.update(MEMBER_DOMAIN_PREFIX);
    hasher.update(b"STAT");
    hasher.update(room_prefix);
    let digest = hasher.finalize();
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest[..16]);
    out
}

/// Store HAMT root records in their room's own State collection, rather
/// than the single global flat-KV collection every other caller shares
/// (`kv_room_id()`). A root write/read is naturally room-scoped -- every
/// caller either already has `room_prefix` in hand or can derive it
/// cheaply (`state_hamt.room_hamt_prefix`) -- and mtxdb clones a
/// collection's entire index on every write, so parking every room's
/// roots in one shared collection meant a single root write's clone cost
/// scaled with the *server's total* accumulated root count instead of one
/// room's, growing without bound as a trial run persists more rooms. This
/// mirrors `put_state_hamt_nodes`'s existing per-room routing exactly.
#[pyfunction]
pub fn put_state_hamt_roots(
    py: Python<'_>,
    room_prefix: Vec<u8>,
    roots: Vec<(i64, Vec<u8>)>,
) -> PyResult<()> {
    assert_writable()?;
    let room_id = room_id_from_prefix(&room_prefix);
    let mut operational_values: HashMap<i64, ([u8; 32], Vec<u8>)> = HashMap::new();
    let mut semantic_values: HashMap<[u8; 32], Vec<u8>> = HashMap::new();
    for (state_group, value) in roots {
        let state_group_id = state_group_id_from_root_value_for_room(&value, &room_prefix)
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        if let Some((previous_id, previous_value)) = operational_values.get(&state_group) {
            if *previous_id != state_group_id || *previous_value != value {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "duplicate state_group with different StateGroupId or root value in one batch",
                ));
            }
            continue;
        }
        operational_values.insert(state_group, (state_group_id, value.clone()));
        if let Some(previous) = semantic_values.insert(state_group_id, value.clone()) {
            if previous != value {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "duplicate StateGroupId with different root values in one batch",
                ));
            }
        }
    }
    let validated_roots: Vec<(i64, Vec<u8>, [u8; 32])> = operational_values
        .into_iter()
        .map(|(state_group, (state_group_id, value))| (state_group, value, state_group_id))
        .collect();
    let semantic_ids: Vec<[u8; 32]> = semantic_values.keys().copied().collect();

    py.detach(|| {
        let _write_guard = STATE_HAMT_ROOT_WRITE_LOCK
            .get_or_init(|| Mutex::new(()))
            .lock()
            .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("root write lock poisoned"))?;
        let engine = state_db()?;

        // What each state group already points at, so re-persisting an unchanged
        // root writes nothing at all.
        let pointer_node_ids: Vec<NodeId> = validated_roots
            .iter()
            .map(|(state_group, _, _)| root_node_id(*state_group))
            .collect();
        let existing_pointers = engine
            .get_read_committed(&room_id, &pointer_node_ids)
            .map_err(map_read_storage_error)?;

        let semantic_node_ids: Vec<NodeId> = semantic_ids
            .iter()
            .map(state_group_root_node_id)
            .collect();
        let existing_semantics = engine
            .get_read_committed(&room_id, &semantic_node_ids)
            .map_err(map_read_storage_error)?;

        let mut semantic_present: HashMap<[u8; 32], bool> = HashMap::new();
        for (existing, expected_id) in existing_semantics.iter().zip(semantic_ids.iter()) {
            let present = existing.as_ref().is_some_and(|data| !data.bytes.is_empty());
            semantic_present.insert(*expected_id, present);
            if let Some(data) = existing.as_ref().filter(|data| !data.bytes.is_empty()) {
                let actual_id = state_group_id_from_root_value_for_room(&data.bytes, &room_prefix)
                    .map_err(pyo3::exceptions::PyValueError::new_err)?;
                if actual_id != *expected_id {
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "StateGroupId index collision detected",
                    ));
                }
            }
        }

        let refcount_node_ids: Vec<NodeId> = semantic_ids
            .iter()
            .map(state_group_refcount_node_id)
            .collect();
        let refcounts = engine
            .get_read_committed(&room_id, &refcount_node_ids)
            .map_err(map_read_storage_error)?;
        let mut refcounts_by_id: HashMap<[u8; 32], Option<u64>> = semantic_ids
            .iter()
            .copied()
            .zip(refcounts)
            .map(|(id, value)| {
                let count = value
                    .filter(|data| !data.bytes.is_empty())
                    .map(|data| {
                        let bytes: [u8; 8] = data.bytes.as_ref().try_into().map_err(|_| {
                            pyo3::exceptions::PyValueError::new_err(
                                "corrupt StateGroupId reference count",
                            )
                        })?;
                        Ok::<u64, PyErr>(u64::from_be_bytes(bytes))
                    })
                    .transpose()?;
                Ok::<([u8; 32], Option<u64>), PyErr>((id, count))
            })
            .collect::<PyResult<_>>()?;

        let mut pairs: Vec<(NodeId, NodeData)> = Vec::with_capacity(validated_roots.len() * 2);
        // Only counts bumped below are written back; the rest were read for
        // validation and are unchanged.
        let mut changed_counts: HashSet<[u8; 32]> = HashSet::new();
        for ((state_group, value, state_group_id), existing) in
            validated_roots.iter().zip(existing_pointers.iter())
        {
            let already_points_here = existing
                .as_ref()
                .filter(|data| !data.bytes.is_empty())
                .is_some_and(|data| data.bytes.as_ref() == state_group_id.as_slice());
            if already_points_here {
                // This state group already resolves to this StateGroupId, so the
                // single canonical copy is already stored. Re-writing the
                // pointer and the 2 KiB root would be pure redundancy.
                continue;
            }
            if let Some(data) = existing.as_ref().filter(|data| !data.bytes.is_empty()) {
                if data.bytes.as_ref() != state_group_id.as_slice() {
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "state_group pointer collision detected",
                    ));
                }
            }

            changed_counts.insert(*state_group_id);
            let count = refcounts_by_id.entry(*state_group_id).or_default();
            match count {
                Some(count) => {
                    *count = count.checked_add(1).ok_or_else(|| {
                        pyo3::exceptions::PyOverflowError::new_err(
                            "StateGroupId reference count overflow",
                        )
                    })?;
                }
                None if semantic_present.get(state_group_id).copied().unwrap_or(false) => {
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "cannot add pointer for a semantic root with an uninitialized reference count",
                    ));
                }
                None => *count = Some(1),
            }

            // The encoded root is written only when it is not already stored
            // under this StateGroupId; several state groups resolving to the
            // same state share this one copy.
            if !semantic_present.get(state_group_id).copied().unwrap_or(false) {
                pairs.push((
                    state_group_root_node_id(state_group_id),
                    NodeData::new(bytes::Bytes::from(value.clone())),
                ));
            }
            pairs.push((
                root_node_id(*state_group),
                NodeData::from_slice(state_group_id),
            ));
        }

        for (state_group_id, count) in refcounts_by_id.into_iter().filter_map(|(id, count)| {
            count
                .filter(|_| changed_counts.contains(&id))
                .map(|count| (id, count))
        }) {
            pairs.push((
                state_group_refcount_node_id(&state_group_id),
                NodeData::from_slice(&count.to_be_bytes()),
            ));
        }

        let pairs =
            deduplicate_root_node_pairs(pairs).map_err(pyo3::exceptions::PyValueError::new_err)?;
        if pairs.is_empty() {
            return Ok(());
        }
        let committed = engine.put_many(&room_id, &pairs).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb put error: {e}"))
        })?;
        if committed != pairs.len() {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                "mtxdb put_many committed {} of {} entries",
                committed,
                pairs.len()
            )));
        }
        Ok(())
    })
}

/// Tombstone HAMT root records in their room's own State collection --
/// the delete counterpart of `put_state_hamt_roots`, needed by
/// `purge_unreferenced_state_groups` and the root-deletion-queue drain.
/// mtxdb-core's `StorageEngine` trait exposes no per-key delete (only
/// `delete_collection`, a whole-collection range delete, which would drop
/// every other state_group's root in the room too) -- but `batch_delete`
/// on the old global collection was never anything more than `put_many`
/// with an empty `NodeData` value, the same "empty means absent" tombstone
/// convention `get_state_hamt_roots_for_room` and `batch_get` already
/// check for. Reuse that convention here instead of adding a new
/// mtxdb-core primitive. The corresponding room_index entry is left in
/// place: a tombstoned root reads back as a miss regardless, and
/// `state_group` ids are never reused (see the `room_index` module doc),
/// so the stale mapping is never looked up in a way that matters.
#[pyfunction]
pub fn delete_state_hamt_roots_for_room(
    py: Python<'_>,
    room_prefix: Vec<u8>,
    state_groups: Vec<i64>,
) -> PyResult<()> {
    assert_writable()?;
    let mut seen_state_groups = HashSet::with_capacity(state_groups.len());
    let state_groups: Vec<i64> = state_groups
        .into_iter()
        .filter(|state_group| seen_state_groups.insert(*state_group))
        .collect();
    let room_id = room_id_from_prefix(&room_prefix);
    py.detach(|| {
        let _write_guard = STATE_HAMT_ROOT_WRITE_LOCK
            .get_or_init(|| Mutex::new(()))
            .lock()
            .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("root write lock poisoned"))?;
        let engine = state_db()?;
        let pointer_ids: Vec<NodeId> = state_groups
            .iter()
            .map(|&state_group| root_node_id(state_group))
            .collect();
        let pointers = engine
            .get_read_committed(&room_id, &pointer_ids)
            .map_err(map_read_storage_error)?;

        let mut pairs: Vec<(NodeId, NodeData)> = Vec::with_capacity(state_groups.len());
        let mut resolved: Vec<(i64, Option<[u8; 32]>)> = Vec::with_capacity(state_groups.len());
        for (state_group, pointer) in state_groups.iter().zip(pointers.iter()) {
            let state_group_id = pointer
                .as_ref()
                .filter(|data| !data.bytes.is_empty())
                .map(|data| {
                    data.bytes.as_ref().try_into().map_err(|_| {
                        pyo3::exceptions::PyValueError::new_err(
                            "corrupt state_group pointer: expected 32-byte StateGroupId",
                        )
                    })
                })
                .transpose()?;
            resolved.push((*state_group, state_group_id));
            pairs.push((
                root_node_id(*state_group),
                NodeData::new(bytes::Bytes::new()),
            ));
        }

        let semantic_ids: Vec<[u8; 32]> = resolved
            .iter()
            .filter_map(|(_, id)| *id)
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let refcount_node_ids: Vec<NodeId> = semantic_ids
            .iter()
            .map(state_group_refcount_node_id)
            .collect();
        let refcounts = engine
            .get_read_committed(&room_id, &refcount_node_ids)
            .map_err(map_read_storage_error)?;
        let refcounts: HashMap<[u8; 32], Option<u64>> = semantic_ids
            .iter()
            .copied()
            .zip(refcounts)
            .map(|(id, value)| {
                let count = value
                    .filter(|data| !data.bytes.is_empty())
                    .map(|data| {
                        let bytes: [u8; 8] = data.bytes.as_ref().try_into().map_err(|_| {
                            pyo3::exceptions::PyValueError::new_err(
                                "corrupt StateGroupId reference count",
                            )
                        })?;
                        Ok::<u64, PyErr>(u64::from_be_bytes(bytes))
                    })
                    .transpose()?;
                Ok::<([u8; 32], Option<u64>), PyErr>((id, count))
            })
            .collect::<PyResult<_>>()?;
        let mut decrements: HashMap<[u8; 32], u64> = HashMap::new();
        for (_, state_group_id) in resolved {
            if let Some(state_group_id) = state_group_id {
                let decrement = decrements.entry(state_group_id).or_default();
                *decrement = decrement.checked_add(1).ok_or_else(|| {
                    pyo3::exceptions::PyOverflowError::new_err(
                        "StateGroupId reference count overflow",
                    )
                })?;
            }
        }
        for (state_group_id, decrement) in decrements {
            match refcounts.get(&state_group_id).copied().flatten() {
                Some(count) if count < decrement => {
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "StateGroupId reference count is smaller than deletion batch",
                    ));
                }
                Some(count) if count > decrement => {
                    pairs.push((
                        state_group_refcount_node_id(&state_group_id),
                        NodeData::from_slice(&(count - decrement).to_be_bytes()),
                    ));
                }
                Some(_) => {
                    pairs.push((
                        state_group_refcount_node_id(&state_group_id),
                        NodeData::new(bytes::Bytes::new()),
                    ));
                    pairs.push((
                        state_group_root_node_id(&state_group_id),
                        NodeData::new(bytes::Bytes::new()),
                    ));
                }
                None => {
                    // Every pointer written by `put_state_hamt_roots` creates a
                    // reference count in the same batch, so a live pointer
                    // without one means the index is inconsistent. Freeing the
                    // shared root here could strand another state group that
                    // still points at it, so refuse instead.
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "cannot delete a state_group whose StateGroupId has no reference count",
                    ));
                }
            }
        }
        let committed = engine.put_many(&room_id, &pairs).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb delete error: {e}"))
        })?;
        if committed != pairs.len() {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                "mtxdb put_many committed {} of {} entries",
                committed,
                pairs.len()
            )));
        }
        Ok(())
    })
}

/// Point/batch-read HAMT root records from their room's own State
/// collection -- the read counterpart of `put_state_hamt_roots`. Returns
/// the raw encoded root value (as written by `_encode_state_hamt_root`)
/// for each `state_group`, or `None` on a miss; decoding stays in Python
/// (`_decode_state_hamt_root`) rather than duplicating that format here.
#[pyfunction]
pub fn get_state_hamt_roots_for_room(
    py: Python<'_>,
    room_prefix: Vec<u8>,
    state_groups: Vec<i64>,
) -> PyResult<Vec<Option<Vec<u8>>>> {
    let room_id = room_id_from_prefix(&room_prefix);
    py.detach(|| {
        let engine = state_db()?;
        // Read-only workers hold an open-time collection index; refresh on a
        // miss so a state group root the writer appended after this worker
        // opened is visible (same pattern as `auth_chain_edges_get`).
        follow_root_pointers(&engine, &room_id, &state_groups)
    })
}

/// Resolve `state_group` keys to their encoded roots by following the 32-byte
/// operational pointer to the single canonical copy stored per `StateGroupId`.
///
/// Returns one entry per requested state group, in order, with `None` for a
/// miss. A `StateGroupId` shared by several state groups is fetched once and the
/// one copy is handed to each of them.
fn follow_root_pointers(
    engine: &PackfileStorage,
    room_id: &[u8; 16],
    state_groups: &[i64],
) -> std::result::Result<Vec<Option<Vec<u8>>>, PyErr> {
    let pointer_ids: Vec<NodeId> = state_groups.iter().map(|&sg| root_node_id(sg)).collect();
    let pointers = engine
        .get_read_committed(room_id, &pointer_ids)
        .map_err(map_read_storage_error)?;

    let mut resolved: Vec<Option<[u8; 32]>> = Vec::with_capacity(state_groups.len());
    let mut wanted: Vec<[u8; 32]> = Vec::with_capacity(state_groups.len());
    let mut wanted_set: HashSet<[u8; 32]> = HashSet::with_capacity(state_groups.len());
    for pointer in pointers {
        let state_group_id = pointer
            .as_ref()
            .filter(|data| !data.bytes.is_empty())
            .map(|data| {
                data.bytes.as_ref().try_into().map_err(|_| {
                    pyo3::exceptions::PyValueError::new_err(
                        "corrupt state_group pointer: expected 32-byte StateGroupId",
                    )
                })
            })
            .transpose()?;
        if let Some(id) = state_group_id {
            if wanted_set.insert(id) {
                wanted.push(id);
            }
        }
        resolved.push(state_group_id);
    }

    let semantic_ids: Vec<NodeId> = wanted.iter().map(state_group_root_node_id).collect();
    let values = engine
        .get_read_committed(room_id, &semantic_ids)
        .map_err(map_read_storage_error)?;
    let by_id: HashMap<[u8; 32], Option<Vec<u8>>> = wanted
        .iter()
        .copied()
        .zip(values)
        .map(|(id, value)| {
            let value = value
                .filter(|data| !data.bytes.is_empty())
                .map(|data| data.bytes.to_vec());
            (id, value)
        })
        .collect();

    Ok(resolved
        .into_iter()
        .map(|id| id.and_then(|id| by_id.get(&id).cloned().flatten()))
        .collect())
}

/// Read a root by its room-scoped canonical LtHash-derived StateGroupId.
#[pyfunction]
pub fn get_state_hamt_roots_by_state_group_id(
    py: Python<'_>,
    room_prefix: Vec<u8>,
    state_group_ids: Vec<Vec<u8>>,
) -> PyResult<Vec<Option<Vec<u8>>>> {
    let room_id = room_id_from_prefix(&room_prefix);
    let parsed_ids: Vec<[u8; 32]> = state_group_ids
        .into_iter()
        .map(|id| {
            let id: [u8; 32] = id.try_into().map_err(|_| {
                pyo3::exceptions::PyValueError::new_err("state_group_id must be 32 bytes")
            })?;
            Ok(id)
        })
        .collect::<PyResult<_>>()?;
    let node_ids: Vec<NodeId> = parsed_ids.iter().map(state_group_root_node_id).collect();
    py.detach(|| {
        let engine = state_db()?;
        let results = engine
            .get_read_committed(&room_id, &node_ids)
            .map_err(map_read_storage_error)?;
        results
            .into_iter()
            .zip(parsed_ids.iter())
            .map(|(res, expected_id)| {
                let Some(data) = res else {
                    return Ok(None);
                };
                if data.bytes.is_empty() {
                    return Ok(None);
                }
                let actual_id = state_group_id_from_root_value_for_room(&data.bytes, &room_prefix)
                    .map_err(pyo3::exceptions::PyValueError::new_err)?;
                if actual_id != *expected_id {
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "StateGroupId index collision or corrupt root record",
                    ));
                }
                Ok(Some(data.bytes.to_vec()))
            })
            .collect()
    })
}

/// Decode the root format written by Python's `_encode_state_hamt_root`.
///
/// Keeping this beside the bulk reader lets that reader cross the Python/Rust
/// boundary only once: it returns just the fields its caller needs rather than
/// raw records for Python to unpack one at a time.
fn decode_state_hamt_root(value: &[u8]) -> PyResult<(Vec<u8>, Vec<u8>, String)> {
    if value.len() < 9 || value.get(..4) != Some(b"MTHR") || value[4] != 1 {
        return Err(pyo3::exceptions::PyRuntimeError::new_err(
            "invalid or unsupported HAMT root record version",
        ));
    }

    let prefix_len = u16::from_be_bytes([value[5], value[6]]) as usize;
    let room_id_len_offset = 7 + prefix_len;
    if value.len() < room_id_len_offset + 2 {
        return Err(pyo3::exceptions::PyRuntimeError::new_err(
            "truncated HAMT root record",
        ));
    }

    let room_id_len =
        u16::from_be_bytes([value[room_id_len_offset], value[room_id_len_offset + 1]]) as usize;
    let room_id_start = room_id_len_offset + 2;
    let root_start = room_id_start + room_id_len;
    if value.len() < root_start + 32 {
        return Err(pyo3::exceptions::PyRuntimeError::new_err(
            "truncated HAMT root record",
        ));
    }

    let room_id = std::str::from_utf8(&value[room_id_start..root_start])
        .map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!(
                "invalid UTF-8 room ID in HAMT root record: {e}"
            ))
        })?
        .to_owned();
    Ok((
        value[7..room_id_len_offset].to_vec(),
        value[root_start..root_start + 32].to_vec(),
        room_id,
    ))
}

/// Resolve each state group's room, fetch its HAMT root, and decode the
/// published root record in one Python/Rust FFI call. The output is aligned
/// with `state_groups`; `None` represents either a missing room-index entry or
/// a missing/tombstoned root record.
#[pyfunction]
#[allow(clippy::type_complexity)]
pub fn get_state_hamt_roots_bulk(
    py: Python<'_>,
    state_groups: Vec<i64>,
) -> PyResult<Vec<Option<(Vec<u8>, Vec<u8>, String)>>> {
    py.detach(|| {
        let room_prefixes = room_index::get_many(&state_groups)?;

        let mut groups_by_room: HashMap<Vec<u8>, Vec<(usize, i64)>> = HashMap::new();
        for (index, (&state_group, room_prefix)) in
            state_groups.iter().zip(room_prefixes).enumerate()
        {
            if let Some(room_prefix) = room_prefix {
                groups_by_room
                    .entry(room_prefix)
                    .or_default()
                    .push((index, state_group));
            }
        }

        let mut roots = vec![None; state_groups.len()];
        let engine = state_db()?;
        for (room_prefix, room_groups) in groups_by_room {
            let room_id = room_id_from_prefix(&room_prefix);
            // Refresh on a miss so roots for state groups the writer appended
            // after this worker opened are resolved instead of reported absent.
            // The bulk fast path must preserve the same cross-process
            // read-visibility contract as the explicit refresh helper below:
            // a stale collection index is a cache miss, not proof that the
            // SQL state group has no embedded root.
            let mut wanted: Vec<i64> = room_groups
                .iter()
                .map(|(_, state_group)| *state_group)
                .collect();
            let mut found = follow_root_pointers(&engine, &room_id, &wanted)?;

            if found.iter().any(Option::is_none) {
                engine.refresh_collection(&room_id).map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!(
                        "mtxdb refresh_collection error: {e}"
                    ))
                })?;
                wanted = room_groups
                    .iter()
                    .map(|(_, state_group)| *state_group)
                    .collect();
                found = follow_root_pointers(&engine, &room_id, &wanted)?;
            }

            for ((index, _), record) in room_groups.into_iter().zip(found) {
                if let Some(record) = record.filter(|record| !record.is_empty()) {
                    roots[index] = Some(decode_state_hamt_root(record.as_slice())?);
                }
            }
        }

        Ok(roots)
    })
}

/// Force a re-scan of the mtxdb collections backing `state_groups`, picking
/// up root/node writes another worker made after this process last loaded
/// (or never loaded) those rooms' collections.
///
/// Every collection's `PackfileStorage` index is private, in-process memory
/// (see `StorageEngine::refresh_collection`'s doc comment) -- a worker never
/// sees another worker's writes to a room it has already touched, and never
/// sees a room at all if it's never touched it, until this is called.
/// `room_index` itself needs no such call (`get_many`'s `pread` is always
/// current -- see its own module doc), so this only has to resolve
/// `state_groups` to their rooms via that index, then refresh each distinct
/// room's collection once. Groups with no room_index entry at all are
/// skipped: there is nothing to refresh for a group this deployment has
/// never (yet) migrated, and the caller's existing SQL-fallback/backfill
/// logic already covers that case.
///
/// Intended as a narrow, explicit retry for `_get_state_groups_from_groups_txn`
/// (bg_updates.py) to run once, on the specific groups a first read reported
/// missing, before concluding a group is genuinely corrupt -- not a blanket
/// per-read refresh, which would erase the whole point of the in-process
/// index by re-paying its scan cost on every access.
#[pyfunction]
pub fn refresh_state_hamt_collections_for_groups(
    py: Python<'_>,
    state_groups: Vec<i64>,
) -> PyResult<()> {
    py.detach(|| {
        let room_prefixes = room_index::get_many(&state_groups)?;
        let mut seen_rooms: HashSet<Vec<u8>> = HashSet::new();
        let engine = state_db()?;
        for room_prefix in room_prefixes.into_iter().flatten() {
            if seen_rooms.insert(room_prefix.clone()) {
                let room_id = room_id_from_prefix(&room_prefix);
                engine.refresh_collection(&room_id).map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!(
                        "mtxdb refresh_collection error: {e}"
                    ))
                })?;
            }
        }
        Ok(())
    })
}

/// A room-index file is an append-only log shared by namespaces assigned to
/// the same shard. Each record stores a namespace digest, state-group id,
/// and room prefix. `get_many` scans backward in chunks so the newest record
/// wins and recent lookups can stop once all requested groups are found; an
/// in-process bounded LRU avoids repeat scans for recently seen mappings.
/// Legacy per-namespace files remain read-compatible. Writes mark their
/// shard dirty so `sync()` only syncs shards that received records.
///
/// This index lets `_fetch_hamt_roots_for_embedded_txn` resolve a bare
/// `state_group` id to its room's mtxdb collection without querying SQL or
/// cloning a shared PackfileStorage collection. A missing mapping during
/// migration can use the caller's SQL fallback. After migration, a missing
/// mapping is treated as data corruption by the caller, so the index format
/// and its backfill/update paths must remain consistent.
mod room_index {
    use std::collections::{HashMap, HashSet};
    use std::fs::{File, OpenOptions};
    use std::io::Write;
    use std::num::NonZeroUsize;
    use std::os::unix::fs::FileExt;
    use std::sync::{Arc, Mutex};

    use lru::LruCache;
    use pyo3::PyResult;

    use super::ROOM_PREFIX_LEN;

    const INDEX_MAGIC: [u8; 4] = *b"MTRI";
    const SHARD_COUNT: u8 = 64;
    const HANDLE_CACHE_CAPACITY: usize = SHARD_COUNT as usize;
    const RECORD_LEN: usize = 4 + 8 + ROOM_PREFIX_LEN;

    // A real `room_prefix` is always exactly `ROOM_PREFIX_LEN` (8) bytes --
    // `room_hamt_prefix_raw` truncates to that length unconditionally in
    // both its branches (MSC4291 hash-derived and legacy). This used to be
    // hardcoded to 16, silently zero-padding every stored value; `get_many`
    // returned that padding along with the real prefix, and every reader
    // (`lookup_state_hamts` et al.) enforces the true 8-byte length, so a
    // padded value failed downstream with "room_prefix must be 8 bytes".
    // Keep recent mappings in-process after a successful write or read. This
    // is an optimization only: the append-only shard log remains authoritative,
    // so a worker that has not seen another worker's write simply falls back
    // to `pread`. Bounded retention keeps a long-running monolith from
    // turning the index into an unbounded second copy of all state groups.
    const PREFIX_CACHE_CAPACITY: usize = 100_000;

    static PREFIX_CACHE: Mutex<Option<LruCache<i64, [u8; ROOM_PREFIX_LEN]>>> = Mutex::new(None);

    /// Handles are cached by fixed shard and access mode only.
    /// A read-only lookup must never poison the writable handle used by `put`.
    /// This bounds the process to at most two descriptors per shard. Reset by
    /// `reset()` on close, so these never outlive the root they were opened
    /// from.
    #[allow(clippy::type_complexity)]
    static HANDLES: Mutex<Option<LruCache<(u8, bool), std::sync::Arc<File>>>> = Mutex::new(None);

    /// Shards `put` has written to since the last `sync()`. `sync()` used to
    /// unconditionally `sync_data()` every cached handle, so a workload that
    /// touched many short-lived shards paid an `fsync_data()` on all of them,
    /// not just the ones actually written -- a roughly-constant per-call tax
    /// that scaled with cache occupancy, not with actual write volume.
    /// Mirrors the dirty-only fsync `PackfileStorage::sync()` (mtxdb-core)
    /// already does for the physical pools.
    static DIRTY: Mutex<Option<HashSet<u8>>> = Mutex::new(None);

    /// Drop every in-process room-index cache: cached shard file handles,
    /// decoded prefix mappings, and dirty-shard tracking. Called from
    /// `close_client` so a later open of a different root can neither append
    /// to nor answer from the previous root's index files. Without this, a
    /// reopened store silently reuses the old handles/cache even though
    /// `ROOM_INDEX_DIR` now points somewhere else.
    pub(crate) fn reset() -> PyResult<()> {
        *HANDLES.lock().map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("lock poison: {e}"))
        })? = None;
        *PREFIX_CACHE.lock().map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("lock poison: {e}"))
        })? = None;
        *DIRTY.lock().map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("lock poison: {e}"))
        })? = None;
        Ok(())
    }

    /// Shard for a state group. State-group ids are the only index key now
    /// that the namespace salt is gone, so the id itself picks the shard.
    fn shard_for(state_group: i64) -> u8 {
        (state_group as u64 % u64::from(SHARD_COUNT)) as u8
    }

    fn index_path(shard: u8, create: bool) -> PyResult<std::path::PathBuf> {
        let dir = super::room_index_dir()?;
        if create {
            std::fs::create_dir_all(&dir).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "failed to create room_index dir: {e}"
                ))
            })?;
        }
        Ok(dir.join(format!("index-{shard:02x}.bin")))
    }

    /// Refuse an index written with the old 16-byte-prefix record width.
    /// Those files stride 28 bytes instead of `RECORD_LEN`, so the second
    /// record's magic would not sit at offset `RECORD_LEN`; reading or
    /// appending to them would return garbage prefixes or mix widths.
    /// Only probe once a second *complete* record exists: a partial
    /// trailing fragment after complete records is a torn write that the
    /// scanner ignores, not layout evidence.
    fn check_record_layout(file: &File, path: &std::path::Path) -> PyResult<()> {
        let length = file.metadata().map(|m| m.len()).unwrap_or(0);
        if length >= (2 * RECORD_LEN) as u64 {
            let mut magic = [0u8; INDEX_MAGIC.len()];
            if file.read_exact_at(&mut magic, RECORD_LEN as u64).is_ok() && magic != INDEX_MAGIC {
                return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "room_index file {} was written with an incompatible record \
                     layout; rebuild or migrate the index before opening this store",
                    path.display()
                )));
            }
        }
        Ok(())
    }

    fn cached_handle(shard: u8, create: bool) -> PyResult<Option<std::sync::Arc<File>>> {
        let key = (shard, create);
        let mut guard = HANDLES
            .lock()
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(format!("lock poison: {e}")))?;
        let map = guard.get_or_insert_with(|| {
            LruCache::new(NonZeroUsize::new(HANDLE_CACHE_CAPACITY).expect("nonzero capacity"))
        });
        if let Some(file) = map.get(&key) {
            return Ok(Some(Arc::clone(file)));
        }
        let path = index_path(shard, create)?;
        let opened = OpenOptions::new()
            .create(create)
            .read(true)
            .write(create)
            .append(create)
            .open(&path);
        let file = match opened {
            Ok(f) => f,
            Err(e) if !create && e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => {
                return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "failed to open room_index file: {e}"
                )))
            }
        };
        check_record_layout(&file, &path)?;
        let file = Arc::new(file);
        map.put(key, Arc::clone(&file));
        Ok(Some(file))
    }

    pub fn put(entries: &[(i64, Vec<u8>)]) -> PyResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut cache = PREFIX_CACHE
            .lock()
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(format!("lock poison: {e}")))?;
        let cache = cache.get_or_insert_with(|| {
            LruCache::new(NonZeroUsize::new(PREFIX_CACHE_CAPACITY).expect("nonzero capacity"))
        });
        for (state_group, room_prefix) in entries {
            let shard = shard_for(*state_group);
            let mut file = cached_handle(shard, true)?.expect("create=true never returns None");
            let mut record = [0u8; RECORD_LEN];
            record[..INDEX_MAGIC.len()].copy_from_slice(&INDEX_MAGIC);
            let group_start = INDEX_MAGIC.len();
            record[group_start..group_start + 8].copy_from_slice(&state_group.to_be_bytes());
            let prefix_start = group_start + 8;
            let n = std::cmp::min(room_prefix.len(), ROOM_PREFIX_LEN);
            record[prefix_start..prefix_start + n].copy_from_slice(&room_prefix[..n]);
            file.write_all(&record).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!("room_index write failed: {e}"))
            })?;
            DIRTY
                .lock()
                .map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!("lock poison: {e}"))
                })?
                .get_or_insert_with(HashSet::new)
                .insert(shard);
            let mut prefix = [0u8; ROOM_PREFIX_LEN];
            prefix[..n].copy_from_slice(&room_prefix[..n]);
            // Preserve the on-disk all-zero sentinel's miss semantics even
            // for a malformed caller-provided empty prefix.
            if prefix.iter().any(|&b| b != 0) {
                cache.put(*state_group, prefix);
            }
        }
        Ok(())
    }

    /// Records read per chunk when scanning a shard backwards.
    const SCAN_CHUNK_RECORDS: usize = 2048;

    /// Latest non-empty prefix for each wanted state group in this namespace.
    ///
    /// The shard is an append-only log shared by many namespaces, so the
    /// newest record for a group wins. Scanning from the tail therefore lets a
    /// lookup of recently written groups stop as soon as every wanted group is
    /// found, instead of reading the whole file. A group that was never
    /// written still costs a full scan, as before. A torn trailing partial
    /// record is ignored, matching a forward `chunks_exact` scan.
    fn scan_latest_prefixes(
        file: &File,
        wanted: &HashSet<i64>,
    ) -> HashMap<i64, [u8; ROOM_PREFIX_LEN]> {
        let mut found = HashMap::new();
        let Ok(length) = file.metadata().map(|m| m.len()) else {
            return found;
        };
        let Ok(mut records_left) = usize::try_from(length / RECORD_LEN as u64) else {
            return found;
        };
        // Don't allocate a full chunk for the common small-shard case. The
        // first chunk is the largest read; subsequent chunks are no larger.
        let initial_chunk_records = records_left.min(SCAN_CHUNK_RECORDS);
        let mut buf = vec![0u8; initial_chunk_records * RECORD_LEN];
        while records_left > 0 && found.len() < wanted.len() {
            let chunk_records = records_left.min(SCAN_CHUNK_RECORDS);
            let start = records_left - chunk_records;
            let bytes = &mut buf[..chunk_records * RECORD_LEN];
            if file
                .read_exact_at(bytes, (start * RECORD_LEN) as u64)
                .is_err()
            {
                break;
            }
            for record in bytes.as_chunks::<RECORD_LEN>().0.iter().rev() {
                if record[..INDEX_MAGIC.len()] != INDEX_MAGIC {
                    continue;
                }
                let group_start = INDEX_MAGIC.len();
                let group =
                    i64::from_be_bytes(record[group_start..group_start + 8].try_into().unwrap());
                if !wanted.contains(&group) || found.contains_key(&group) {
                    continue;
                }
                let prefix_start = group_start + 8;
                let mut prefix = [0u8; ROOM_PREFIX_LEN];
                prefix.copy_from_slice(&record[prefix_start..prefix_start + ROOM_PREFIX_LEN]);
                if prefix.iter().any(|&b| b != 0) {
                    found.insert(group, prefix);
                }
            }
            records_left = start;
        }
        found
    }

    pub fn get_many(state_groups: &[i64]) -> PyResult<Vec<Option<Vec<u8>>>> {
        let mut out: Vec<Option<Vec<u8>>> = vec![None; state_groups.len()];
        let mut missing = Vec::new();
        {
            let mut cache = PREFIX_CACHE.lock().map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!("lock poison: {e}"))
            })?;
            if let Some(cache) = cache.as_mut() {
                for (index, &state_group) in state_groups.iter().enumerate() {
                    if let Some(room_prefix) = cache.get(&state_group) {
                        out[index] = Some(room_prefix.to_vec());
                    } else {
                        missing.push((index, state_group));
                    }
                }
            } else {
                missing.extend(state_groups.iter().copied().enumerate());
            }
        }
        if missing.is_empty() {
            return Ok(out);
        }
        // Group the misses by shard so each index file is scanned once.
        let mut by_shard: HashMap<u8, Vec<(usize, i64)>> = HashMap::new();
        for (index, state_group) in missing {
            by_shard
                .entry(shard_for(state_group))
                .or_default()
                .push((index, state_group));
        }
        for (shard, groups) in by_shard {
            let wanted: HashSet<i64> = groups.iter().map(|&(_, group)| group).collect();
            let found = cached_handle(shard, false)?
                .map(|file| scan_latest_prefixes(&file, &wanted))
                .unwrap_or_default();
            for (index, state_group) in groups {
                if let Some(prefix) = found.get(&state_group) {
                    out[index] = Some(prefix.to_vec());
                }
            }
        }
        if out.iter().any(Option::is_some) {
            let mut cache = PREFIX_CACHE.lock().map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!("lock poison: {e}"))
            })?;
            let cache = cache.get_or_insert_with(|| {
                LruCache::new(NonZeroUsize::new(PREFIX_CACHE_CAPACITY).expect("nonzero capacity"))
            });
            for (state_group, value) in state_groups.iter().zip(out.iter()) {
                if let Some(value) = value {
                    let mut record = [0u8; ROOM_PREFIX_LEN];
                    record.copy_from_slice(value);
                    cache.put(*state_group, record);
                }
            }
        }
        Ok(out)
    }

    /// Flush the shared room-index handle to disk. Mirrors the bounded,
    /// periodic (not per-write) durability window the rest of the embedded
    /// engine uses -- see `_periodic_embedded_sync` on the Python side,
    /// which calls this via the top-level `sync()` pyfunction. Without
    /// this, room-index writes had no fsync point at all (unbounded loss
    /// window on crash, not just the same ~1s one as everything else); a
    /// miss still falls through to the SQL fallback in
    /// `_fetch_hamt_roots_for_embedded_txn`, so this narrows an existing
    /// gap rather than being the only thing standing between a crash and
    /// data loss.
    pub fn sync() -> PyResult<()> {
        let mut dirty: Vec<u8> = DIRTY
            .lock()
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(format!("lock poison: {e}")))?
            .take()
            .unwrap_or_default()
            .into_iter()
            .collect();
        if dirty.is_empty() {
            return Ok(());
        }
        // Sync in ascending shard order. The index files are `index-00`..
        // `index-3f`, but `DIRTY` is a `HashSet` (and `std`'s hasher is
        // randomly seeded per process), so iterating it directly makes a
        // rotational disk seek across the platter on every `sync_data` in an
        // unpredictable order. mtxdb-core's pack-shard sync sorts by `pack_id`
        // for exactly this reason.
        dirty.sort_unstable();
        // A dirty shard's writable handle may have been evicted from the LRU;
        // reopen it rather than skipping, and keep the shard dirty on failure
        // so a later sync retries it.
        let mut failed: Option<(usize, String)> = None;
        for (index, shard) in dirty.iter().copied().enumerate() {
            let cached = HANDLES
                .lock()
                .map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!("lock poison: {e}"))
                })?
                .as_mut()
                .and_then(|map| map.peek(&(shard, true)).map(Arc::clone));
            let result = match cached {
                Some(file) => file.sync_data().map_err(|e| e.to_string()),
                None => match cached_handle(shard, true) {
                    Ok(Some(file)) => file.sync_data().map_err(|e| e.to_string()),
                    Ok(None) => Ok(()),
                    Err(e) => Err(e.to_string()),
                },
            };
            if let Err(message) = result {
                failed = Some((index, message));
                break;
            }
        }
        if let Some((index, message)) = failed {
            if let Ok(mut dirty_set) = DIRTY.lock() {
                dirty_set
                    .get_or_insert_with(Default::default)
                    .extend(dirty[index..].iter().copied());
            }
            return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                "room_index sync failed: {message}"
            )));
        }
        Ok(())
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn shared_handle_is_reused_across_state_groups() {
            super::super::auth_chain_closure_tests::ensure_open();
            let base = 1_000_000i64;
            let prefix: Vec<u8> = b"ROOM1ABC".to_vec();
            put(&[(base, prefix.clone())]).expect("put kept");

            for group in base + 1..base + 257 {
                put(&[(group, b"ROOM2XYZ".to_vec())]).expect("put rot");
            }

            {
                let guard = HANDLES.lock().expect("no poison");
                assert!(
                    guard.as_ref().map_or(0, LruCache::len) <= HANDLE_CACHE_CAPACITY,
                    "room-index handles must remain bounded by the shard count"
                );
            }

            // Clear the in-memory prefix cache so the read below exercises
            // the shared index file.
            *PREFIX_CACHE.lock().expect("no poison") = None;

            let got = get_many(&[base]).expect("get kept");
            assert_eq!(got, vec![Some(prefix)]);
        }

        #[test]
        fn read_handle_does_not_poison_later_write() {
            super::super::auth_chain_closure_tests::ensure_open();

            put(&[(2_000_001, b"ROOM4GHI".to_vec())]).expect("initial put");
            *HANDLES.lock().expect("no poison") = None;
            *PREFIX_CACHE.lock().expect("no poison") = None;

            // This opens the shard read-only because the file already exists.
            assert_eq!(
                get_many(&[2_000_001]).expect("read"),
                vec![Some(b"ROOM4GHI".to_vec())]
            );

            // A later write must open a separate writable handle, rather than
            // reusing the read-only handle cached above. Use a distinct group
            // in the same shard (`SHARD_COUNT` apart) so the write really does
            // target the handle cached for the read.
            put(&[(2_000_001 + i64::from(SHARD_COUNT), b"ROOM5JKL".to_vec())])
                .expect("write after read");
        }

        #[test]
        fn backward_scan_returns_newest_nonzero_prefix_across_chunks() {
            use std::io::Write as _;

            super::super::auth_chain_closure_tests::ensure_open();

            // More records than one scan chunk in a single shard. Step by the
            // shard count so every group lands in the same shard instead of
            // spreading the batch evenly across all 64.
            let base = 3_000_000i64;
            let total = (SCAN_CHUNK_RECORDS as i64) * 2 + 37;
            let group_at = |index: i64| base + index * i64::from(SHARD_COUNT);
            for index in 0..total {
                put(&[(group_at(index), b"OLDPREFX".to_vec())]).expect("put");
            }
            // Newest write wins; a later all-zero record must not erase it.
            put(&[(group_at(7), b"NEWPREFX".to_vec())]).expect("overwrite");
            put(&[(group_at(8), b"KEEPPFX1".to_vec())]).expect("put");
            put(&[(group_at(8), Vec::new())]).expect("zero record");
            // A torn trailing partial record is ignored. Truncate it back
            // afterwards: shard 0 is shared with the other tests in this
            // module, and a later append would otherwise land after the
            // fragment and misalign every record that follows.
            let path = index_path(shard_for(base), false).expect("path");
            let clean_len = std::fs::metadata(&path).expect("metadata").len();
            OpenOptions::new()
                .append(true)
                .open(&path)
                .and_then(|mut f| f.write_all(b"torn"))
                .expect("append torn tail");

            *PREFIX_CACHE.lock().expect("no poison") = None;
            let got = get_many(&[
                group_at(0),
                group_at(7),
                group_at(8),
                group_at(total - 1),
                group_at(total + 5),
            ])
            .expect("get");
            assert_eq!(got[0], Some(b"OLDPREFX".to_vec()));
            assert_eq!(got[1], Some(b"NEWPREFX".to_vec()));
            assert_eq!(got[2], Some(b"KEEPPFX1".to_vec()));
            assert_eq!(got[3], Some(b"OLDPREFX".to_vec()));
            assert_eq!(got[4], None, "never-written group is a miss");

            std::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .and_then(|f| f.set_len(clean_len))
                .expect("truncate torn tail");
        }

        fn layout_check_file(bytes: &[u8]) -> PyResult<()> {
            let path = std::env::temp_dir().join(format!(
                "room-index-layout-{}-{:?}.bin",
                std::process::id(),
                std::thread::current().id()
            ));
            std::fs::write(&path, bytes).expect("write fixture");
            let file = File::open(&path).expect("open fixture");
            let result = check_record_layout(&file, &path);
            let _ = std::fs::remove_file(&path);
            result
        }

        fn record() -> Vec<u8> {
            let mut r = vec![0u8; RECORD_LEN];
            r[..INDEX_MAGIC.len()].copy_from_slice(&INDEX_MAGIC);
            r
        }

        #[test]
        fn layout_check_accepts_one_complete_record_with_a_partial_tail() {
            let mut bytes = record();
            bytes.extend_from_slice(b"torn");
            assert!(bytes.len() >= RECORD_LEN + INDEX_MAGIC.len());
            layout_check_file(&bytes).expect("partial tail is not layout evidence");
        }

        #[test]
        fn layout_check_accepts_current_records_and_rejects_old_stride() {
            let mut current = record();
            current.extend(record());
            layout_check_file(&current).expect("two current records");

            // Old 28-byte stride: the second magic is not at RECORD_LEN.
            let mut old = vec![0u8; 28];
            old[..4].copy_from_slice(&INDEX_MAGIC);
            let mut second = vec![0u8; 28];
            second[..4].copy_from_slice(&INDEX_MAGIC);
            old.extend(second);
            assert!(layout_check_file(&old).is_err());
        }

        #[test]
        fn sync_only_touches_dirty_shards_and_is_idempotent() {
            super::super::auth_chain_closure_tests::ensure_open();
            put(&[(4_000_001, b"ROOM3DEF".to_vec())]).expect("put");

            sync().expect("sync after write");
            sync().expect("sync with nothing dirty");

            *PREFIX_CACHE.lock().expect("no poison") = None;
            assert_eq!(
                get_many(&[4_000_001]).expect("get after sync"),
                vec![Some(b"ROOM3DEF".to_vec())]
            );
        }
    }
}

#[pyfunction]
pub fn put_room_index(py: Python<'_>, entries: Vec<(i64, Vec<u8>)>) -> PyResult<u64> {
    assert_writable()?;
    // `room_index::put` does blocking local I/O and takes its own handle
    // cache mutex. Release the GIL while it runs so concurrent Python threads
    // (including test-harness Postgres dispatchers) are not serialized behind
    // this write.
    //
    // Returns the nanoseconds spent inside the detached closure, so a caller
    // timing the whole call can separate the write from GIL re-acquisition.
    py.detach(|| {
        let started = std::time::Instant::now();
        room_index::put(&entries)?;
        Ok(u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX))
    })
}

#[pyfunction]
pub fn get_room_index(py: Python<'_>, state_groups: Vec<i64>) -> PyResult<Vec<Option<Vec<u8>>>> {
    py.detach(|| room_index::get_many(&state_groups))
}

pub struct MtxdbStore {
    pub engine: Arc<PackfileStorage>,
}

impl NodeStore for MtxdbStore {
    fn get_raw(&self, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
        if let Some((room_prefix, structural_hash)) = parse_node_key(key) {
            // The writer routes nodes through the canonical room/member
            // collection derived by room_id_from_prefix.  The prefix is only
            // part of the logical node key; it is not the pack collection ID.
            let room_id = room_id_from_prefix(&room_prefix);

            let mut node_id = [0u8; 16];
            node_id.copy_from_slice(&structural_hash[..16]);

            let result = self
                .engine
                .get_read_committed(&room_id, &[node_id])
                .map_err(storage_error_to_hamt_string)?
                .into_iter()
                .next()
                .flatten();
            // Treat empty-byte tombstones (from batch_delete) as absent.
            Ok(result.and_then(|data| {
                if data.bytes.is_empty() {
                    None
                } else {
                    Some(data.bytes.to_vec())
                }
            }))
        } else {
            // Hamt roots live in the state pool's flat-KV namespace.
            let room_id = kv_room_id();
            let node_id = kv_node_id(key);
            let result = self
                .engine
                .get_read_committed(&room_id, &[node_id])
                .map_err(storage_error_to_hamt_string)?
                .into_iter()
                .next()
                .flatten();
            match result {
                None => Ok(None),
                Some(data) if data.bytes.is_empty() => Ok(None),
                Some(data) => Ok(Some(data.bytes.to_vec())),
            }
        }
    }

    fn get_many_raw(&self, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>, String> {
        // One `get_read_committed` call per collection: group the requested
        // keys by the room collection each one belongs to, then restore the
        // caller's order. A cold BFS chunk therefore costs one storage read
        // per collection instead of one read per node.
        let mut groups: HashMap<[u8; 16], Vec<(usize, [u8; 16])>> = HashMap::new();
        for (index, key) in keys.iter().enumerate() {
            if let Some((room_prefix, structural_hash)) = parse_node_key(key) {
                let mut node_id = [0u8; 16];
                node_id.copy_from_slice(&structural_hash[..16]);
                groups
                    .entry(room_id_from_prefix(&room_prefix))
                    .or_default()
                    .push((index, node_id));
            } else {
                groups
                    .entry(kv_room_id())
                    .or_default()
                    .push((index, kv_node_id(key)));
            }
        }

        let mut results: Vec<Option<Vec<u8>>> = vec![None; keys.len()];
        for (room_id, entries) in groups {
            let node_ids = entries
                .iter()
                .map(|(_, node_id)| *node_id)
                .collect::<Vec<_>>();
            let fetched = self
                .engine
                .get_read_committed(&room_id, &node_ids)
                .map_err(storage_error_to_hamt_string)?;
            if fetched.len() != entries.len() {
                return Err(format!(
                    "storage returned {} records for {} HAMT keys",
                    fetched.len(),
                    entries.len()
                ));
            }
            for ((index, _), record) in entries.into_iter().zip(fetched) {
                // Treat empty-byte tombstones (from batch_delete) as absent.
                results[index] = record.and_then(|data| {
                    if data.bytes.is_empty() {
                        None
                    } else {
                        Some(data.bytes.to_vec())
                    }
                });
            }
        }
        Ok(results)
    }
}

// -----------------------------------------------------------------------------
// Auth Chain Closures (short event ids + direct auth edges)
// -----------------------------------------------------------------------------
//
// See docs/docs/auth-chain-closures-plan.md (mdb repo) for the full design.
// Every key family here lives in one mtxdb collection derived from
// the room's group identity, so `auth_chain_purge_room` can drop exactly
// one room's data with a single `delete_collection` call.

/// A room-scoped collection id for the short-id/edge closure skeleton,
/// derived as the member collection with the `AUTH` tag under the room's group identity.
pub(crate) fn auth_chain_closure_room_id(room_id: &str) -> [u8; 16] {
    let group_digest = group_full_logical_id(room_id.as_bytes());
    member_collection_id(*b"AUTH", &group_digest)
}

/// Distinct tag prefixes keep the counter, forward mapping, reverse
/// mapping, and edge-list key spaces from colliding within one room's
/// collection (all four share the same 16-byte `NodeId` space there).
fn short_id_counter_node_id() -> NodeId {
    blake3_node_id(b"authchain:counter")
}

fn short_id_forward_node_id(event_id: &str) -> NodeId {
    let mut buf = Vec::with_capacity(b"authchain:fwd:".len() + event_id.len());
    buf.extend_from_slice(b"authchain:fwd:");
    buf.extend_from_slice(event_id.as_bytes());
    blake3_node_id(&buf)
}

fn short_id_reverse_node_id(short_id: u32) -> NodeId {
    let mut buf = Vec::with_capacity(b"authchain:rev:".len() + 4);
    buf.extend_from_slice(b"authchain:rev:");
    buf.extend_from_slice(&short_id.to_be_bytes());
    blake3_node_id(&buf)
}

fn auth_chain_edge_node_id(short_id: u32) -> NodeId {
    let mut buf = Vec::with_capacity(b"authchain:edges:".len() + 4);
    buf.extend_from_slice(b"authchain:edges:");
    buf.extend_from_slice(&short_id.to_be_bytes());
    blake3_node_id(&buf)
}

/// Inbound direction of the same graph `auth_chain_edge_node_id` stores
/// outbound: for parent short id `P`, the set of child short ids that
/// directly name `P` as one of their auth events. Needed for the V2.1
/// conflicted-subgraph algorithm's forward-reachability walk (see
/// `docs/docs/auth-chain-closures-plan.md`'s V2.1 addendum) -- ancestor
/// bitmaps alone can't answer "what's reachable *from* this event",
/// only "what's reachable *to* it."
fn auth_chain_child_node_id(short_id: u32) -> NodeId {
    let mut buf = Vec::with_capacity(b"authchain:children:".len() + 4);
    buf.extend_from_slice(b"authchain:children:");
    buf.extend_from_slice(&short_id.to_be_bytes());
    blake3_node_id(&buf)
}

/// Short ids are `u32`, per room (see plan §1) -- chosen so the Python-side
/// closure cache can use 32-bit `pyroaring.BitMap` rather than `BitMap64`.
/// 0 is never assigned (the counter starts at 0 meaning "none allocated
/// yet" and is pre-incremented before use), so it stays free as a sentinel
/// if ever needed.
const AUTH_CHAIN_SHORT_ID_MAX: u64 = u32::MAX as u64;

const AUTH_CHAIN_EDGE_ENCODING_VERSION: u8 = 1;

/// `[u8 version][u32 count]` + `count` x `u32` auth short ids. `count = 0`
/// is still 5 real bytes -- mtxdb treats an empty value as absent/tombstone
/// (see `get_raw`), so a genuinely-leaf event (zero auth events) must not
/// be stored as an empty value, or it becomes indistinguishable from
/// "edge data missing, fall back to SQL."
fn encode_auth_edges(auth_short_ids: &[u32]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(5 + auth_short_ids.len() * 4);
    buf.push(AUTH_CHAIN_EDGE_ENCODING_VERSION);
    buf.extend_from_slice(&(auth_short_ids.len() as u32).to_be_bytes());
    for &id in auth_short_ids {
        buf.extend_from_slice(&id.to_be_bytes());
    }
    buf
}

fn decode_auth_edges(bytes: &[u8]) -> PyResult<Vec<u32>> {
    if bytes.len() < 5 {
        return Err(pyo3::exceptions::PyRuntimeError::new_err(
            "corrupt auth-chain edge record (too short)",
        ));
    }
    if bytes[0] != AUTH_CHAIN_EDGE_ENCODING_VERSION {
        return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
            "unsupported auth-chain edge record version: {}",
            bytes[0]
        )));
    }
    let count = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
    let expected_len = 5 + count * 4;
    if bytes.len() != expected_len {
        return Err(pyo3::exceptions::PyRuntimeError::new_err(
            "corrupt auth-chain edge record (length mismatch)",
        ));
    }
    let mut out = Vec::with_capacity(count);
    let mut offset = 5;
    for _ in 0..count {
        out.push(u32::from_be_bytes(
            bytes[offset..offset + 4].try_into().unwrap(),
        ));
        offset += 4;
    }
    Ok(out)
}

/// Stage the outbound auth edges and their derived inbound child edges in an
/// existing persistence transaction. The child records use a collection
/// version expectation so concurrent event persists cannot lose each other's
/// appends.
fn stage_auth_chain_edges(
    txn: &DatabaseTransaction<'_>,
    room_id: &str,
    rows: &[(u32, Vec<u32>)],
) -> PyResult<()> {
    let collection = auth_chain_closure_room_id(room_id);
    let mut children_by_parent: BTreeMap<u32, Vec<u32>> = BTreeMap::new();

    for (event_short_id, auth_short_ids) in rows {
        txn.put(
            ShardType::State,
            collection,
            auth_chain_edge_node_id(*event_short_id),
            &NodeData::new(bytes::Bytes::from(encode_auth_edges(auth_short_ids))),
        )
        .map_err(|error| map_transaction_io_error("stage auth-chain edges", error))?;

        for auth_short_id in auth_short_ids {
            children_by_parent
                .entry(*auth_short_id)
                .or_default()
                .push(*event_short_id);
        }
    }

    if children_by_parent.is_empty() {
        return Ok(());
    }

    let parent_ids: Vec<u32> = children_by_parent.keys().copied().collect();
    let node_ids: Vec<NodeId> = parent_ids
        .iter()
        .map(|short_id| auth_chain_child_node_id(*short_id))
        .collect();
    let (existing_records, collection_version) = txn
        .get_with_collection_version(ShardType::State, &collection, &node_ids)
        .map_err(|error| map_transaction_error("read auth-chain children", error))?;
    txn.expect_collection_version(ShardType::State, collection, collection_version)
        .map_err(|error| map_transaction_io_error("guard auth-chain children", error))?;

    for ((parent_id, mut new_children), (node_id, existing)) in children_by_parent
        .into_iter()
        .zip(node_ids.into_iter().zip(existing_records))
    {
        let mut children = match existing {
            Some(data) => decode_auth_edges(&data.bytes)?,
            None => Vec::new(),
        };
        let mut seen: HashSet<u32> = children.iter().copied().collect();
        for child in new_children.drain(..) {
            if seen.insert(child) {
                children.push(child);
            }
        }
        txn.put(
            ShardType::State,
            collection,
            node_id,
            &NodeData::new(bytes::Bytes::from(encode_auth_edges(&children))),
        )
        .map_err(|error| {
            map_transaction_io_error(&format!("stage auth-chain children of {parent_id}"), error)
        })?;
    }

    Ok(())
}

// -----------------------------------------------------------------------------
// PyO3 Bindings
// -----------------------------------------------------------------------------

/// Whether the write-ahead journal is enabled for writable opens.
///
/// Off by default. The journal changes which target receives the sync fsync
/// (the WAL segment instead of the packfile shards); it does not change when a
/// `put`'s frame reaches the packfile (eager under the default append policy)
/// or when the index checkpoint/delta is persisted. It stays opt-in because its
/// read-committed overlay only helps once the writer publishes committed
/// mutations at the transaction boundary, which is not wired yet; until then
/// the overlay would only see groups at the same sync that advances the durable
/// fingerprint.
///
/// `SYNAPSE_MTXDB_WAL` set to a truthy value (anything but 0/false/no/off/
/// empty) opts in, e.g. to exercise the overlay lane. Positive polarity: the
/// default is "off", so the name matches the variable's own meaning (unlike
/// `SYNAPSE_MTXDB_NO_SYNC`, whose safe default is "on"). When the default is
/// flipped on later it should become `SYNAPSE_MTXDB_NO_WAL`.
fn wal_enabled() -> bool {
    wal_enabled_from(std::env::var("SYNAPSE_MTXDB_WAL").ok().as_deref())
}

/// Explicitly allow a read-only worker to use a durable snapshot when the
/// database has a shared WAL. Without this override, a worker whose WAL mode
/// differs from the writer fails closed instead of silently serving stale data.
fn snapshot_workers_enabled() -> bool {
    wal_enabled_from(
        std::env::var("SYNAPSE_TEST_MTXDB_SNAPSHOT_WORKERS")
            .ok()
            .as_deref(),
    )
}

/// Optional read policy for batched event/state reads. Both policies are
/// opt-in because advice on the shared mapping may carry over to later
/// repack/compaction reads.
fn read_plan_policy_from_env() -> PyResult<Option<ReadPlanPolicy>> {
    let setting = std::env::var("SYNAPSE_MTXDB_READ_PLAN").unwrap_or_default();
    let mut policy = match setting.trim().to_ascii_lowercase().as_str() {
        "" | "off" | "disabled" => return Ok(None),
        "random" => ReadPlanPolicy::random_advice(),
        "hdd-prefetch" => ReadPlanPolicy::prefetch(),
        other => Err(pyo3::exceptions::PyValueError::new_err(format!(
            "invalid SYNAPSE_MTXDB_READ_PLAN={other:?}; expected off, random, or hdd-prefetch"
        )))?,
    };
    // set_read_plan_policy replaces the whole policy. Keep Synapse's existing
    // separate MADV_RANDOM mapping for point reads when opting into batches.
    policy.point_random_mmap = true;
    Ok(Some(policy))
}

/// Pure form of [`wal_enabled`] over an already-read value, so the parsing is
/// unit-testable without mutating the process environment.
///
/// Default-off: the journal only moves the sync fsync target, and its reader
/// overlay has no benefit until the writer publishes at the transaction
/// boundary. A positive variable keeps the name matching its polarity; when
/// the default is flipped on later it should become `SYNAPSE_MTXDB_NO_WAL`.
fn wal_enabled_from(wal: Option<&str>) -> bool {
    wal.is_some_and(|value| {
        !matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "" | "0" | "false" | "no" | "off"
        )
    })
}

#[cfg(test)]
mod wal_env_tests {
    use mtxdb::ShardType;

    use super::wal_enabled_from;

    #[test]
    fn wal_defaults_off_and_only_opts_in_on_a_truthy() {
        assert!(!wal_enabled_from(None));
        for falsey in ["", "0", "false", "no", "off", " OFF "] {
            assert!(
                !wal_enabled_from(Some(falsey)),
                "{falsey:?} must not enable WAL"
            );
        }
        for truthy in ["1", "true", "yes", "on", "enabled"] {
            assert!(wal_enabled_from(Some(truthy)), "{truthy:?} must enable WAL");
        }
    }

    #[test]
    fn wal_matrix_pool_policies_disable_state_and_server_info_compression() {
        let policies = super::synapse_pool_policies();
        assert!(!policies.for_shard(ShardType::State).compress);
        assert!(policies.for_shard(ShardType::EventDag).compress);
        assert!(!policies.for_shard(ShardType::ServerInfo).compress);
    }
}

/// The mtxdb Matrix pool policies, unmodified.
///
/// Edge records share the State pool, whose default policy already keeps
/// compression off for their small, dense payloads, so no override is needed.
fn synapse_pool_policies() -> mtxdb::PoolPolicies {
    mtxdb::matrix_pool_policies()
}

#[pyfunction]
pub fn open_client(py: Python<'_>, path: String) -> PyResult<()> {
    py.detach(|| {
        if check_already_open(&path)? {
            return Ok(());
        }
        let read_plan_policy = read_plan_policy_from_env()?;
        // State pool holds HAMT nodes, roots, and state-group sidecars --
        // dense structural hashes, not text. zstd never shrinks them (see
        // mtxdb's own compression bench), so every write there was still
        // paying the compressor's full match-finding pass for nothing.
        // Disable compression for the state and server-info pools while
        // keeping it enabled for event-DAG records. Edge records share state.
        // The current MTXDB layout gives all pools beneath a database root one
        // shared WAL and writer lock. Open the root once so each pool attaches
        // as a shared member; opening the pools individually would make the
        // second pool try to acquire the root lock a second time.
        let shared_database =
            Database::open_with_policies(std::path::PathBuf::from(&path), synapse_pool_policies())
                .map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!(
                        "failed to open shared mtxdb database: {e}"
                    ))
                })?;
        let shared_database = Arc::new(shared_database);
        // Rebuild CSR rows a crash left behind (the edge log is journaled with
        // the WAL, the tail is not) before anything can read or write.
        CsrAdjacency::recover_edge_log(&shared_database, &EdgeLog::new()).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!(
                "mtxdb edge log recovery failed: {e}"
            ))
        })?;
        let state = shared_database.pool(ShardType::State).clone();
        let event_dag = shared_database.pool(ShardType::EventDag).clone();
        let server_info = shared_database.pool(ShardType::ServerInfo).clone();
        // A single writer's in-memory index is authoritative for every key it
        // has written, so a negative lookup is a true miss: refreshing would
        // only spend a durable-fingerprint probe (and, after each checkpoint,
        // a full rescan) to rediscover nothing. Read-only workers keep the
        // default (refresh on) to observe records this writer appends. See
        // mtxdb-core's `PackfileStorage::set_refresh_on_miss`.
        //
        // Point reads are scattered by nature: one event body, one HAMT node,
        // one ordered-index entry. On rotational media the kernel's sequential
        // readahead turns a single cold ~200 KB page fault into tens of
        // megabytes of physical reads (measured ~36 MB), because the file is
        // read far ahead of the one page the caller touched. Serve point reads
        // from mtxdb's separate `MADV_RANDOM` mapping; scans and batch reads
        // keep the normal mapping, so sequential paths retain readahead.
        for store in [&state, &event_dag, &server_info] {
            store.set_refresh_on_miss(false);
            store.set_point_random_mmap(true);
        }
        if let Some(policy) = read_plan_policy {
            for store in [&state, &event_dag] {
                store.set_read_plan_policy(policy);
            }
            log::info!(
                "mtxdb batch read plan enabled: {}",
                if policy.random_advice {
                    "random"
                } else {
                    "hdd-prefetch"
                }
            );
        }
        // The journal is the read-committed overlay's source of truth for
        // read-only workers: a committed group is visible to a worker's
        // `get_read_committed` before the coalescer fsyncs it, which is the
        // cross-process read-after-write path. Every root uses one tagged
        // root-level segment; the layout marker is historical metadata.
        //
        // `Database` owns the root's tagged shared WAL.
        let min_interval_secs = std::env::var("SYNAPSE_MTXDB_CHECKPOINT_MIN_INTERVAL_SECS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(30);
        let max_bytes = std::env::var("SYNAPSE_MTXDB_CHECKPOINT_MAX_BYTES")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(32 * 1024 * 1024);
        if min_interval_secs > 0 || max_bytes > 0 {
            let interval = std::time::Duration::from_secs(min_interval_secs);
            state.set_checkpoint_rewrite_budget(interval, max_bytes);
            event_dag.set_checkpoint_rewrite_budget(interval, max_bytes);
        }
        *DBS.lock()
            .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("DBS lock poisoned"))? =
            Some(Arc::new(MtxdbPools {
                state,
                event_dag,
                server_info,
                shared_database: Some(shared_database),
                read_graph: None,
            }));
        *OPENER_PID
            .lock()
            .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("OPENER_PID lock poisoned"))? =
            Some(std::process::id());
        *OPENED_ROOT.lock().map_err(|_| {
            pyo3::exceptions::PyRuntimeError::new_err("OPENED_ROOT lock poisoned")
        })? = Some(std::path::PathBuf::from(&path));
        *WRITE_MODE
            .lock()
            .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("WRITE_MODE lock poisoned"))? =
            Some(true);
        *ROOM_INDEX_DIR.lock().map_err(|_| {
            pyo3::exceptions::PyRuntimeError::new_err("ROOM_INDEX_DIR lock poisoned")
        })? = Some(std::path::PathBuf::from(&path).join("room_index"));
        Ok(())
    })
}

/// Opens the mtxdb store read-only: no exclusive write lock is taken, so
/// this can coexist with a concurrent writer process on the same
/// directory (see `PackfileStorage::open_read_committed`'s doc comment and
/// `ShardPool::open_read_only`'s locking contract). Intended for read-only
/// worker processes in a multi-worker deployment, paired with exactly one
/// process opening the store writable via `open_client`.
///
/// A read-only-opened store's packfile index is a snapshot from open time
/// (or the last `refresh_state_hamt_collections_for_groups` call). FFI reads
/// use `get_read_committed`, which overlays complete groups from the writer's
/// journal; direct durable reads retain snapshot semantics.
///
/// Any write attempted through a read-only-opened `PackfileStorage`
/// fails at the OS level (the underlying files are opened without write
/// access) rather than corrupting anything -- this binding doesn't need
/// to add its own guard against that.
#[pyfunction]
pub fn open_client_read_only(py: Python<'_>, path: String) -> PyResult<()> {
    py.detach(|| {
        if check_already_open(&path)? {
            return Ok(());
        }
        let read_plan_policy = read_plan_policy_from_env()?;
        let layout = DatabaseLayout::open(std::path::PathBuf::from(&path)).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("failed to open mtxdb layout: {e}"))
        })?;
        if !wal_enabled()
            && layout.shared_wal_path().is_file()
            && !snapshot_workers_enabled()
        {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "mtxdb WAL mode mismatch: shared wal.bin exists but this read-only worker has SYNAPSE_MTXDB_WAL disabled; set SYNAPSE_MTXDB_WAL=1 to use read-committed mode, or explicitly opt into a stale snapshot with SYNAPSE_TEST_MTXDB_SNAPSHOT_WORKERS=1",
            ));
        }
        let open_pool = |pool, name: &str| -> PyResult<Arc<PackfileStorage>> {
            let pool_dir = layout.pool_dir(pool).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "failed to resolve mtxdb {name} pool directory: {e}"
                ))
            })?;
            let store = if wal_enabled() {
                PackfileStorage::open_read_committed_shared(
                    pool_dir.clone(),
                    layout.shared_wal_path(),
                    pool,
                )
            } else {
                // Without WAL, workers read the durable pack/index snapshot.
                // They intentionally do not observe uncheckpointed writer
                // mutations; this keeps WAL-disabled operation independent of
                // a root wal.bin file.
                PackfileStorage::open_read_only(pool_dir.clone()).map_err(StorageError::Io)
            }
            .map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "failed to open mtxdb {name} pool read-only: {e}"
                ))
            })?;
            Ok(Arc::new(store))
        };
        let state = open_pool(ShardType::State, "state")?;
        let event_dag = open_pool(ShardType::EventDag, "event-dag")?;
        // ServerInfo has no read path in Synapse yet. Opening this empty pool
        // through the shared read-journal overlay races checkpoint coverage
        // on databases whose WAL contains only edge/event mutations, making
        // otherwise unrelated workers fail startup. Keep its handle as a
        // durable snapshot until server-info reads are wired; the active
        // reader pools above retain the read-committed contract.
        let server_info = if wal_enabled() {
            let pool_dir = layout.pool_dir(ShardType::ServerInfo).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "failed to resolve mtxdb server-info pool directory: {e}"
                ))
            })?;
            Arc::new(
                PackfileStorage::open_read_only(pool_dir).map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!(
                        "failed to open mtxdb server-info pool read-only: {e}"
                    ))
                })?,
            )
        } else {
            open_pool(ShardType::ServerInfo, "server-info")?
        };
        // A read-only worker performs the same scattered point reads (event
        // bodies, HAMT nodes, ordered-index entries) as the writer. Use the
        // separate `MADV_RANDOM` point mapping so one cold page doesn't pull
        // tens of megabytes through the kernel's sequential readahead on
        // rotational media; batch and scan paths keep the normal mapping.
        for store in [&state, &event_dag, &server_info] {
            store.set_point_random_mmap(true);
        }
        if let Some(policy) = read_plan_policy {
            for store in [&state, &event_dag] {
                store.set_read_plan_policy(policy);
            }
            log::info!(
                "mtxdb read-only batch read plan enabled: {}",
                if policy.random_advice { "random" } else { "hdd-prefetch" }
            );
        }
        // Deployment proof for the SQL-read-removal gate: every read-only
        // process role must log `true` here before SQL fallback reads can be
        // removed. In snapshot mode (WAL off) no overlay is installed, so the
        // flag is structurally false and says nothing about the gate -- keep it
        // at info only in WAL mode, and demote it to debug otherwise.
        let state_signal_active = state.read_journal_publish_signal_active();
        let event_dag_signal_active = event_dag.read_journal_publish_signal_active();
        if wal_enabled() {
            log::info!(
                "mtxdb read-only worker opened: publish_signal_active state={state_signal_active} event_dag={event_dag_signal_active}",
            );
        } else {
            log::debug!(
                "mtxdb read-only worker opened (snapshot, no publish signal): state={state_signal_active} event_dag={event_dag_signal_active}",
            );
        }
        let read_only_graph = ReadOnlyGraph::new(
            layout,
            [state.clone(), event_dag.clone(), server_info.clone()],
        );
        *DBS
            .lock()
            .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("DBS lock poisoned"))? =
            Some(Arc::new(MtxdbPools {
                state,
                event_dag,
                server_info,
                shared_database: None,
                read_graph: Some(Arc::new(read_only_graph)),
            }));
        *OPENER_PID
            .lock()
            .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("OPENER_PID lock poisoned"))? =
            Some(std::process::id());
        *OPENED_ROOT
            .lock()
            .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("OPENED_ROOT lock poisoned"))? =
            Some(std::path::PathBuf::from(&path));
        *WRITE_MODE
            .lock()
            .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("WRITE_MODE lock poisoned"))? =
            Some(false);
        *ROOM_INDEX_DIR
            .lock()
            .map_err(|_| {
                pyo3::exceptions::PyRuntimeError::new_err("ROOM_INDEX_DIR lock poisoned")
            })? = Some(std::path::PathBuf::from(&path).join("room_index"));
        Ok(())
    })
}

/// Close the open store and release its file handles, WAL lock, and the
/// room-index directory registration. The next `open_client` or
/// `open_client_read_only` call may then open a different root in the same
/// process.
///
/// This exists for tests: keys are unsalted, so independent test databases
/// must not share one physical store (their state-group ids restart at 1).
/// Production never closes a store mid-process.
///
/// Fails loudly rather than detaching state: if any cloned pool handle is
/// still alive (a reader or writer in flight), the store is left open and the
/// call raises. This counts `Arc<MtxdbPools>` clones and live transactions
/// (which hold their own `Arc<Database>`); a room-index `File` clone held
/// directly by a thread is not covered -- test teardown is the only caller, so
/// that is acceptable. Syncs every pool and the room index first, so a
/// successful close implies the data is durable. Also drops the room-index
/// handle/prefix caches, which are keyed by shard only and would otherwise
/// keep pointing at the old root's files.
///
/// `durable=False` skips the syncs for a disposable root that will never be
/// reopened (test homeservers): each sync writes and fsyncs an index and
/// journal checkpoint per pool, which dominates test time on slow disks even
/// when the store was opened with `no_sync`. The default stays durable.
#[pyfunction]
#[pyo3(signature = (durable = true))]
pub fn close_client(py: Python<'_>, durable: bool) -> PyResult<()> {
    py.detach(|| {
        let mut guard = DBS
            .lock()
            .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("DBS lock poisoned"))?;
        let Some(pools) = guard.as_ref() else {
            return Ok(());
        };
        let live = Arc::strong_count(pools);
        if live != 1 {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                "mtxdb close_client: {live} live handles to the store remain; \
                 refusing to close while readers or writers are in flight"
            )));
        }
        // A Python `MtxdbTransaction` holds its own clone of the shared
        // `Database`, so the pools count above does not see it. Refuse while
        // one is still open; `ACTIVE_TRANSACTIONS` is released on
        // commit/abort (or drop for an uncertain failed commit).
        let active_transactions = ACTIVE_TRANSACTIONS.load(Ordering::SeqCst);
        if active_transactions != 0 {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                "mtxdb close_client: {active_transactions} open transaction(s) \
                 remain; refusing to close while writes are in flight"
            )));
        }
        if durable {
            for (name, store) in [
                ("state", &pools.state),
                ("event_dag", &pools.event_dag),
                ("server_info", &pools.server_info),
            ] {
                sync_one(name, store)?;
            }
            // Deferred adjacency appends are not covered by a pool sync.
            if let Some(database) = pools.shared_database.as_ref() {
                sync_adjacency_tails(database.as_ref())?;
            }
            // Flush the room index before reset() forgets its dirty shards; a
            // failure leaves the store open so close can be retried.
            room_index::sync()?;
        }
        // Dropping the last reference releases the writer lock and fds.
        *guard = None;
        drop(guard);
        *WRITE_MODE
            .lock()
            .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("WRITE_MODE lock poisoned"))? =
            None;
        *OPENER_PID
            .lock()
            .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("OPENER_PID lock poisoned"))? =
            None;
        *OPENED_ROOT.lock().map_err(|_| {
            pyo3::exceptions::PyRuntimeError::new_err("OPENED_ROOT lock poisoned")
        })? = None;
        *ROOM_INDEX_DIR.lock().map_err(|_| {
            pyo3::exceptions::PyRuntimeError::new_err("ROOM_INDEX_DIR lock poisoned")
        })? = None;
        room_index::reset()?;
        Ok(())
    })
}

#[pyfunction]
pub fn put_state_hamt_nodes(
    py: Python<'_>,
    room_prefix: Vec<u8>,
    nodes: Vec<(Vec<u8>, Vec<u8>)>,
) -> PyResult<()> {
    assert_writable()?;
    let room_id = room_id_from_prefix(&room_prefix);

    let t0 = std::time::Instant::now();
    let pairs: Vec<(NodeId, NodeData)> = nodes
        .into_iter()
        .filter_map(|(key_or_hash, bytes)| {
            let mut node_id = [0u8; 16];
            if key_or_hash.len() == 91 {
                if let Some((_, structural_hash)) = parse_node_key(&key_or_hash) {
                    node_id.copy_from_slice(&structural_hash[..16]);
                } else {
                    return None;
                }
            } else if key_or_hash.len() == 32 {
                node_id.copy_from_slice(&key_or_hash[..16]);
            } else if key_or_hash.len() == 16 {
                node_id.copy_from_slice(&key_or_hash);
            } else {
                return None;
            }
            Some((node_id, NodeData::new(bytes::Bytes::from(bytes))))
        })
        .collect();
    let convert_us = t0.elapsed().as_micros();

    let t1 = std::time::Instant::now();
    py.detach(|| {
        let engine = state_db()?;
        engine
            .put_many(&room_id, &pairs)
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb put error: {e}")))
    })?;
    let put_many_us = t1.elapsed().as_micros();

    // Log the split when >1ms total (avoids overhead on fast calls).
    if convert_us + put_many_us > 1000 {
        log::debug!(
            "put_state_hamt_nodes: {} nodes, convert={}us, put_many={}us",
            pairs.len(),
            convert_us,
            put_many_us,
        );
    }

    Ok(())
}

/// Room-scoped: for each `event_id`, returns its `u32` short id, allocating
/// one if it doesn't exist yet. See plan §0(1) for the recovery protocol
/// this implements -- the counter, forward mapping, and reverse mapping
/// are a single three-record invariant maintained here, not sequenced from
/// Python.
///
/// Crash-induced inconsistencies this tolerates (both self-healing):
///   - counter incremented, forward write never happened: the short id is
///     just never assigned to anything (ids need not be dense).
///   - forward written, reverse write never happened: repaired the next
///     time *any* caller resolves this same event id through this
///     function (see the "verify and restore reverse" branch below) --
///     not only when the forward mapping happened to be absent.
/// No ordering can produce a reverse mapping without a matching forward
/// one, which is the only inconsistency this design cannot tolerate.
#[pyfunction]
pub fn get_or_create_short_ids(room_id: String, event_ids: Vec<String>) -> PyResult<Vec<u32>> {
    assert_writable()?;
    Python::attach(|py| {
        py.detach(|| {
            let _guard = RMW_LOCK.lock().map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!("lock poison: {e}"))
            })?;
            let engine = db_for_shard_type(ShardType::State)?;
            let collection = auth_chain_closure_room_id(&room_id);

            let mut out = Vec::with_capacity(event_ids.len());
            let mut counter_value: Option<u64> = None;

            for event_id in event_ids {
                let fwd_id = short_id_forward_node_id(&event_id);
                let existing = engine.get(&collection, &fwd_id).map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb get error: {e}"))
                })?;

                if let Some(data) = existing {
                    if data.bytes.len() != 4 {
                        return Err(pyo3::exceptions::PyRuntimeError::new_err(
                            "corrupt auth-chain short-id forward record",
                        ));
                    }
                    let short_id = u32::from_be_bytes(data.bytes.as_ref().try_into().unwrap());

                    // Verify + repair the reverse mapping even though the forward
                    // mapping already exists (see docstring above).
                    let rev_id = short_id_reverse_node_id(short_id);
                    let rev_present = engine.get(&collection, &rev_id).map_err(|e| {
                        pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb get error: {e}"))
                    })?;
                    if rev_present.is_none() {
                        engine
                            .put(
                                &collection,
                                &rev_id,
                                &NodeData::new(bytes::Bytes::from(event_id.into_bytes())),
                            )
                            .map_err(|e| {
                                pyo3::exceptions::PyRuntimeError::new_err(format!(
                                    "mtxdb put error repairing reverse mapping: {e}"
                                ))
                            })?;
                    }
                    out.push(short_id);
                    continue;
                }

                let counter_id = short_id_counter_node_id();
                let current = match counter_value {
                    Some(v) => v,
                    None => match engine.get(&collection, &counter_id) {
                        Ok(Some(data)) if data.bytes.len() == 8 => {
                            u64::from_be_bytes(data.bytes.as_ref().try_into().unwrap())
                        }
                        Ok(None) => 0,
                        Ok(Some(_)) => {
                            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                                "corrupt auth-chain short-id counter record",
                            ));
                        }
                        Err(e) => {
                            return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                                "mtxdb get error reading counter: {e}"
                            )))
                        }
                    },
                };
                let next = current.checked_add(1).ok_or_else(|| {
                    pyo3::exceptions::PyRuntimeError::new_err(
                        "auth-chain short-id space exhausted for room",
                    )
                })?;
                if next > AUTH_CHAIN_SHORT_ID_MAX {
                    return Err(pyo3::exceptions::PyRuntimeError::new_err(
                        "auth-chain short-id space exhausted for room",
                    ));
                }
                let short_id = next as u32;
                counter_value = Some(next);

                engine
                    .put(
                        &collection,
                        &counter_id,
                        &NodeData::new(bytes::Bytes::copy_from_slice(&next.to_be_bytes())),
                    )
                    .map_err(|e| {
                        pyo3::exceptions::PyRuntimeError::new_err(format!(
                            "mtxdb put error updating counter: {e}"
                        ))
                    })?;

                // Forward mapping first (authoritative), then reverse -- see
                // docstring above for why this order matters for crash recovery.
                engine
                    .put(
                        &collection,
                        &fwd_id,
                        &NodeData::new(bytes::Bytes::copy_from_slice(&short_id.to_be_bytes())),
                    )
                    .map_err(|e| {
                        pyo3::exceptions::PyRuntimeError::new_err(format!(
                            "mtxdb put error writing forward mapping: {e}"
                        ))
                    })?;

                let rev_id = short_id_reverse_node_id(short_id);
                engine
                    .put(
                        &collection,
                        &rev_id,
                        &NodeData::new(bytes::Bytes::from(event_id.into_bytes())),
                    )
                    .map_err(|e| {
                        pyo3::exceptions::PyRuntimeError::new_err(format!(
                            "mtxdb put error writing reverse mapping: {e}"
                        ))
                    })?;

                out.push(short_id);
            }

            Ok(out)
        })
    })
}

/// Read existing room-scoped `event_id -> short_id` mappings without
/// allocating. This is the reader-worker path after the auth-chain backend
/// cutover; missing mappings are reported as `None` and treated as an
/// incomplete graph by the caller.
#[pyfunction]
pub fn resolve_event_ids_to_short_ids(
    py: Python<'_>,
    room_id: String,
    event_ids: Vec<String>,
) -> PyResult<Vec<Option<u32>>> {
    py.detach(|| {
        let engine = db_for_shard_type(ShardType::State)?;
        let collection = auth_chain_closure_room_id(&room_id);
        let node_ids: Vec<NodeId> = event_ids
            .iter()
            .map(|event_id| short_id_forward_node_id(event_id))
            .collect();
        let records = engine
            .get_read_committed(&collection, &node_ids)
            .map_err(map_read_storage_error)?;
        records
            .into_iter()
            .map(|record| match record {
                Some(data) if data.bytes.len() == 4 => Ok(Some(u32::from_be_bytes(
                    data.bytes.as_ref().try_into().unwrap(),
                ))),
                Some(_) => Err(pyo3::exceptions::PyRuntimeError::new_err(
                    "corrupt auth-chain short-id forward record",
                )),
                None => Ok(None),
            })
            .collect()
    })
}

/// Room-scoped batch reverse lookup: `short_id -> event_id`, `None` for an
/// unresolved/dangling short id (never an error -- see plan §4, downstream
/// consumers must filter these, matching congruent's own precedent).
#[pyfunction]
pub fn resolve_short_ids_to_event_ids(
    py: Python<'_>,
    room_id: String,
    short_ids: Vec<u32>,
) -> PyResult<Vec<Option<String>>> {
    py.detach(|| {
        let engine = db_for_shard_type(ShardType::State)?;
        let collection = auth_chain_closure_room_id(&room_id);
        let node_ids: Vec<NodeId> = short_ids
            .iter()
            .map(|&s| short_id_reverse_node_id(s))
            .collect();
        // Refresh on a miss so ids the writer appended after this worker
        // opened are resolved instead of reported absent.
        let results = engine
            .get_read_committed(&collection, &node_ids)
            .map_err(map_read_storage_error)?;
        results
            .into_iter()
            .map(|opt| match opt {
                Some(data) => String::from_utf8(data.bytes.to_vec())
                    .map(Some)
                    .map_err(|_| {
                        pyo3::exceptions::PyRuntimeError::new_err(
                            "corrupt auth-chain reverse mapping (invalid utf8)",
                        )
                    }),
                None => Ok(None),
            })
            .collect()
    })
}

/// Room-scoped batch read of direct auth-edge lists, keyed by
/// `event_short_id`. `None` means "not embedded yet, go fetch SQL"
/// (plan §2/§3's cold-import signal); `Some(vec![])` means "genuinely a
/// leaf event with zero auth events, stop here."
#[pyfunction]
pub fn auth_chain_edges_get(
    py: Python<'_>,
    room_id: String,
    short_ids: Vec<u32>,
) -> PyResult<Vec<Option<Vec<u32>>>> {
    py.detach(|| {
        let engine = db_for_shard_type(ShardType::State)?;
        let collection = auth_chain_closure_room_id(&room_id);
        let node_ids: Vec<NodeId> = short_ids
            .iter()
            .map(|&s| auth_chain_edge_node_id(s))
            .collect();
        let results = engine
            .get_read_committed(&collection, &node_ids)
            .map_err(map_read_storage_error)?;

        results
            .into_iter()
            .map(|opt| match opt {
                Some(data) => decode_auth_edges(&data.bytes).map(Some),
                None => Ok(None),
            })
            .collect()
    })
}

/// Room-scoped batch write of direct auth-edge lists. `rows`:
/// `(event_short_id, [auth_short_id, ...])`. Idempotent -- writing the same
/// key with the same value again is a no-op in effect, so a dropped/retried
/// post-commit dual-write (plan §2) is always safe to redo.
#[pyfunction]
pub fn auth_chain_edges_put(
    py: Python<'_>,
    room_id: String,
    rows: Vec<(u32, Vec<u32>)>,
) -> PyResult<()> {
    assert_writable()?;
    py.detach(|| {
        let engine = db_for_shard_type(ShardType::State)?;
        let collection = auth_chain_closure_room_id(&room_id);
        let pairs: Vec<(NodeId, NodeData)> = rows
            .into_iter()
            .map(|(short_id, auth_short_ids)| {
                let node_id = auth_chain_edge_node_id(short_id);
                let bytes = encode_auth_edges(&auth_short_ids);
                (node_id, NodeData::new(bytes::Bytes::from(bytes)))
            })
            .collect();
        let committed = engine.put_many(&collection, &pairs).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb put error: {e}"))
        })?;
        if committed != pairs.len() {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                "mtxdb put_many committed {} of {} entries",
                committed,
                pairs.len()
            )));
        }
        Ok(())
    })
}

/// Room-scoped batch read of inbound (child) edge lists, keyed by
/// `parent_short_id`. `None` means "no known children recorded yet" --
/// unlike the outbound `auth_chain_edges_get`, this is *not* a cold-import
/// signal: a parent can validly have zero known children forever (a
/// forward extremity), and children are appended incrementally as they're
/// each persisted, so "not found" here just means "none seen so far",
/// same information as `Some(vec![])` would carry. Both are treated
/// identically by callers.
#[pyfunction]
pub fn auth_chain_children_get(
    py: Python<'_>,
    room_id: String,
    short_ids: Vec<u32>,
) -> PyResult<Vec<Option<Vec<u32>>>> {
    py.detach(|| {
        let engine = db_for_shard_type(ShardType::State)?;
        let collection = auth_chain_closure_room_id(&room_id);
        let node_ids: Vec<NodeId> = short_ids
            .iter()
            .map(|&s| auth_chain_child_node_id(s))
            .collect();
        // Refresh on a miss so auth-chain children the writer appended after
        // this worker opened are visible (see `auth_chain_edges_get`).
        let results = engine
            .get_read_committed(&collection, &node_ids)
            .map_err(map_read_storage_error)?;
        results
            .into_iter()
            .map(|opt| match opt {
                Some(data) => decode_auth_edges(&data.bytes).map(Some),
                None => Ok(None),
            })
            .collect()
    })
}

/// Room-scoped, idempotent, deduplicating append of new children to each
/// listed parent's inbound edge list. `rows`: `(parent_short_id,
/// [new_child_short_id, ...])`. Unlike `auth_chain_edges_put` (one
/// full overwrite per event, written once), a parent's child list grows
/// incrementally as new children are persisted over the room's lifetime,
/// so this must read-modify-write and dedupe.
#[pyfunction]
pub fn auth_chain_children_append(room_id: String, rows: Vec<(u32, Vec<u32>)>) -> PyResult<()> {
    assert_writable()?;
    Python::attach(|py| {
        py.detach(|| {
            let _guard = RMW_LOCK.lock().map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!("lock poison: {e}"))
            })?;
            let engine = db_for_shard_type(ShardType::State)?;
            let collection = auth_chain_closure_room_id(&room_id);

            // Aggregate by parent first: the batched put below only applies at the
            // end, so two rows for the same parent in one call would otherwise each
            // read the same *un-put* state and both emit a put for the same key --
            // last-write-wins silently dropping the first row's children.
            let mut by_parent: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
            for (parent_short_id, new_children) in rows {
                if new_children.is_empty() {
                    continue;
                }
                by_parent
                    .entry(parent_short_id)
                    .or_default()
                    .extend(new_children);
            }

            let mut pairs_to_put = Vec::with_capacity(by_parent.len());
            for (parent_short_id, new_children) in by_parent {
                let node_id = auth_chain_child_node_id(parent_short_id);
                let mut children = match engine.get(&collection, &node_id) {
                    Ok(Some(data)) => decode_auth_edges(&data.bytes)?,
                    Ok(None) => Vec::new(),
                    Err(e) => {
                        return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                            "mtxdb get error reading children of {parent_short_id}: {e}"
                        )))
                    }
                };
                let mut seen: HashSet<u32> = children.iter().copied().collect();
                let mut changed = false;
                for child in new_children {
                    if seen.insert(child) {
                        children.push(child);
                        changed = true;
                    }
                }
                if changed {
                    let bytes = encode_auth_edges(&children);
                    pairs_to_put.push((node_id, NodeData::new(bytes::Bytes::from(bytes))));
                }
            }

            if !pairs_to_put.is_empty() {
                engine.put_many(&collection, &pairs_to_put).map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb put error: {e}"))
                })?;
            }
            Ok(())
        })
    })
}

/// Room-scoped full purge of the closure skeleton (counter, forward/reverse
/// short-id mappings, and edge lists) for one room -- everything written
/// under `auth_chain_closure_room_id(namespace, room_id)`. Does *not*
/// manage any cache-generation record: RAM-closure invalidation is handled
/// purely in-process on the Python side (plan §3/§4), and the caller must
/// bump that generation *before* calling this, not after.
#[pyfunction]
pub fn auth_chain_purge_room(py: Python<'_>, room_id: String) -> PyResult<()> {
    assert_writable()?;
    py.detach(|| {
        let engine = db_for_shard_type(ShardType::State)?;
        let collection = auth_chain_closure_room_id(&room_id);
        engine.delete_collection(&collection).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb delete_collection error: {e}"))
        })
    })
}

// -----------------------------------------------------------------------------
// Generic KV (Event JSON / Event-to-State-Group)
// -----------------------------------------------------------------------------

pub(crate) fn kv_room_id() -> [u8; 16] {
    derive_collection_id(Some(MEMBER_NAMESPACE_INTL), b"sys:flat-kv")
}

#[allow(dead_code)]
#[must_use]
pub(crate) fn state_group_aux_collection_id() -> [u8; 16] {
    derive_collection_id(Some(MEMBER_NAMESPACE_INTL), b"sys:matrix-state-groups")
}

fn kv_node_id(key: &[u8]) -> [u8; 16] {
    blake3_node_id(key)
}

/// The store-level format marker, stored last by the offline BLAKE3
/// migration in the State-pool flat-KV collection.
const FORMAT_MARKER_KEY: &[u8] = b"mtxdb:format";
const FORMAT_MARKER_VALUE: &[u8] = b"blake3-event-record-v1";

/// Read the embedded store's format marker, or `None` when absent.
#[pyfunction]
pub fn format_marker_get() -> PyResult<Option<Vec<u8>>> {
    let engine = state_db()?;
    let node = kv_node_id(FORMAT_MARKER_KEY);
    let collection = kv_room_id();
    let mut found = engine
        .get_read_committed(&collection, &[node])
        .map_err(map_read_storage_error)?;
    if opened_read_only()
        && found
            .first()
            .is_some_and(|record| record.as_ref().is_none_or(|data| data.bytes.is_empty()))
    {
        engine.refresh_collection(&collection).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!(
                "mtxdb refresh format marker error: {e}"
            ))
        })?;
        found = engine
            .get_read_committed(&collection, &[node])
            .map_err(map_read_storage_error)?;
    }
    Ok(found
        .into_iter()
        .next()
        .flatten()
        .filter(|data| !data.bytes.is_empty())
        .map(|data| data.bytes.to_vec()))
}

/// Write the target format marker into a fresh or empty embedded store.
#[pyfunction]
pub fn format_marker_put() -> PyResult<()> {
    assert_writable()?;
    let engine = state_db()?;
    let collection = kv_room_id();
    let node = kv_node_id(FORMAT_MARKER_KEY);
    engine
        .put_many(
            &collection,
            &[(
                node,
                NodeData::new(bytes::Bytes::from_static(FORMAT_MARKER_VALUE)),
            )],
        )
        .map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb format marker put error: {e}"))
        })?;
    sync_one("state", &engine)
}

/// Fetch flat-KV records, routing each key to its shard type internally.
#[pyfunction]
pub fn batch_get(py: Python<'_>, keys: Vec<Vec<u8>>) -> PyResult<Vec<(Vec<u8>, Vec<u8>)>> {
    py.detach(|| {
        let mut state_ids = Vec::new();
        let mut event_ids = Vec::new();
        for (position, key) in keys.iter().enumerate() {
            let entry = (position, kv_node_id(key));
            match shard_type_for_key(key) {
                ShardType::State => state_ids.push(entry),
                ShardType::EventDag => event_ids.push(entry),
                ShardType::ServerInfo => {
                    unreachable!("flat KV never routes to the server-info pool")
                }
            }
        }
        let mut values = vec![None; keys.len()];
        for (shard_type, ids) in [
            (ShardType::State, state_ids),
            (ShardType::EventDag, event_ids),
        ] {
            if ids.is_empty() {
                continue;
            }
            let node_ids: Vec<NodeId> = ids.iter().map(|(_, id)| *id).collect();
            let engine = db_for_shard_type(shard_type)?;
            let room_id = kv_room_id();
            // Read-only workers keep an in-process collection index. If the
            // writer published a mapping after this worker opened the store,
            // `get_read_committed` retries the *missing* keys once after
            // refreshing the generic-KV collection, and suppresses repeat
            // refreshes for confirmed negatives against an unchanged
            // collection (see mtxdb-core's `get_read_committed`).
            let found = engine
                .get_read_committed(&room_id, &node_ids)
                .map_err(map_read_storage_error)?;
            for ((position, _), value) in ids.into_iter().zip(found) {
                values[position] = value;
            }
        }
        Ok(keys
            .into_iter()
            .zip(values)
            .filter_map(|(key, value)| {
                value
                    .filter(|data| !data.bytes.is_empty())
                    .map(|data| (key, data.bytes.to_vec()))
            })
            .collect())
    })
}

/// Shared implementation for `batch_put`/`batch_delete`: routes each key to
/// its shard type and writes the (possibly empty, for tombstones) value.
/// Does NOT reject empty values itself -- `batch_delete` relies on writing
/// empty bytes as its deletion marker. Only the public `batch_put` entrypoint
/// enforces the empty-value ban, to stop external callers from accidentally
/// colliding with that tombstone encoding.
fn batch_put_impl(pairs: Vec<(Vec<u8>, Vec<u8>)>) -> PyResult<()> {
    let mut state_puts = Vec::new();
    let mut event_puts = Vec::new();
    for (key, value) in pairs {
        let entry = (kv_node_id(&key), NodeData::new(bytes::Bytes::from(value)));
        match shard_type_for_key(&key) {
            ShardType::State => state_puts.push(entry),
            ShardType::EventDag => event_puts.push(entry),
            ShardType::ServerInfo => {
                unreachable!("flat KV never routes to the server-info pool")
            }
        }
    }
    for (shard_type, puts) in [
        (ShardType::State, state_puts),
        (ShardType::EventDag, event_puts),
    ] {
        if !puts.is_empty() {
            db_for_shard_type(shard_type)?
                .put_many(&kv_room_id(), &puts)
                .map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb put error: {e}"))
                })?;
        }
    }
    Ok(())
}

/// Store flat-KV records, routing each key to its shard type internally.
/// Rejects empty values to avoid collision with the tombstone encoding
/// used by `batch_delete` (which writes empty bytes as a deletion marker).
#[pyfunction]
pub fn batch_put(py: Python<'_>, pairs: Vec<(Vec<u8>, Vec<u8>)>) -> PyResult<()> {
    assert_writable()?;
    py.detach(|| {
        for (_, value) in &pairs {
            if value.is_empty() {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "batch_put does not accept empty values (used as tombstones)",
                ));
            }
        }
        batch_put_impl(pairs)
    })
}

/// Tombstone flat-KV records in the shard type selected from each key.
#[pyfunction]
pub fn batch_delete(py: Python<'_>, keys: Vec<Vec<u8>>) -> PyResult<()> {
    assert_writable()?;
    py.detach(|| {
        let pairs = keys.into_iter().map(|key| (key, Vec::new())).collect();
        batch_put_impl(pairs)
    })
}

// -----------------------------------------------------------------------------
// Event JSON mirror (room-aware)
// -----------------------------------------------------------------------------

/// Number of deterministic locator collections the event_id -> room_mapping is
/// sharded across. A single global locator would accumulate every event id in
/// one index -- the exact unbounded-growth problem the old global
/// `kv_room_id()` collection had (a whole server's worth of event ids parked
/// in one collection, so every index write/rewrite/delta cost scaled with the
/// total). Bucketing keeps any one locator collection's index cost proportional
/// to 1/N of the server's event ids.
const EVENT_LOCATOR_BUCKETS: u32 = 256;

/// One `event_json_get` result row: `(event_id, record)`. `record` is the
/// opaque per-event value the Python side packs (`format_version +
/// metadata_len + metadata TLV + json body`); `None` on a miss.
type EventJsonGetRow = (String, Option<Vec<u8>>);
/// `(room_id, event_id, outlier, rejected, soft_failed)`.
type EventStatusPatch = (String, NodeId, u8, u8);

type EventStatusValue = (bool, bool, bool);

const EVENT_RECORD_METADATA_VERSION: u8 = 1;
const EVENT_META_REJECTION: u8 = 0x01;
const EVENT_META_SOFT_FAIL: u8 = 0x02;
const EVENT_META_OUTLIER: u8 = 0x04;

const EVENT_STATUS_OUTLIER: u8 = 1;
const EVENT_STATUS_REJECTED: u8 = 1 << 1;
const EVENT_STATUS_SOFT_FAILED: u8 = 1 << 2;
const EVENT_STATUS_FLAGS: u8 =
    EVENT_STATUS_OUTLIER | EVENT_STATUS_REJECTED | EVENT_STATUS_SOFT_FAILED;

struct ParsedEventRecord<'a> {
    format_version: i32,
    entries: Vec<(u8, Vec<u8>)>,
    body: &'a [u8],
}

fn parse_event_record(value: &[u8]) -> PyResult<ParsedEventRecord<'_>> {
    let invalid = |message: &str| {
        pyo3::exceptions::PyRuntimeError::new_err(format!("invalid event record: {message}"))
    };
    if value.len() < 8 {
        return Err(invalid("truncated header"));
    }
    let format_version = i32::from_be_bytes(value[0..4].try_into().unwrap());
    let metadata_len = u32::from_be_bytes(value[4..8].try_into().unwrap()) as usize;
    let metadata_end = 8usize
        .checked_add(metadata_len)
        .ok_or_else(|| invalid("metadata length overflow"))?;
    if metadata_end > value.len() {
        return Err(invalid("truncated metadata block"));
    }
    let metadata = &value[8..metadata_end];
    if metadata.first() != Some(&EVENT_RECORD_METADATA_VERSION) {
        return Err(invalid("unsupported metadata version"));
    }
    let mut entries = Vec::new();
    let mut offset = 1usize;
    while offset < metadata.len() {
        if offset + 5 > metadata.len() {
            return Err(invalid("truncated metadata entry header"));
        }
        let tag = metadata[offset];
        let len = u32::from_be_bytes(metadata[offset + 1..offset + 5].try_into().unwrap()) as usize;
        offset += 5;
        let end = offset
            .checked_add(len)
            .ok_or_else(|| invalid("metadata entry length overflow"))?;
        if end > metadata.len() {
            return Err(invalid("truncated metadata entry value"));
        }
        entries.push((tag, metadata[offset..end].to_vec()));
        offset = end;
    }
    Ok(ParsedEventRecord {
        format_version,
        entries,
        body: &value[metadata_end..],
    })
}

fn encode_event_record(
    format_version: i32,
    mut entries: Vec<(u8, Vec<u8>)>,
    body: &[u8],
) -> PyResult<Vec<u8>> {
    entries.sort_by_key(|(tag, _)| *tag);
    let mut metadata = Vec::new();
    metadata.push(EVENT_RECORD_METADATA_VERSION);
    for (tag, value) in entries {
        let len = u32::try_from(value.len()).map_err(|_| {
            pyo3::exceptions::PyRuntimeError::new_err("event metadata entry is too large")
        })?;
        metadata.push(tag);
        metadata.extend_from_slice(&len.to_be_bytes());
        metadata.extend_from_slice(&value);
    }
    let metadata_len = u32::try_from(metadata.len()).map_err(|_| {
        pyo3::exceptions::PyRuntimeError::new_err("event metadata block is too large")
    })?;
    let mut out = Vec::with_capacity(8 + metadata.len() + body.len());
    out.extend_from_slice(&format_version.to_be_bytes());
    out.extend_from_slice(&metadata_len.to_be_bytes());
    out.extend_from_slice(&metadata);
    out.extend_from_slice(body);
    Ok(out)
}

fn event_record_status(entries: &[(u8, Vec<u8>)]) -> (bool, bool, bool) {
    // Outlier is a presence tag with an empty value; rejection/soft-fail carry
    // a one-byte code. Presence of any of them means the flag is set.
    let has = |tag| entries.iter().any(|(t, _)| *t == tag);
    (
        has(EVENT_META_OUTLIER),
        has(EVENT_META_REJECTION),
        has(EVENT_META_SOFT_FAIL),
    )
}

fn patch_event_record_status(
    entries: &mut Vec<(u8, Vec<u8>)>,
    mask: u8,
    values: u8,
) -> PyResult<()> {
    if mask & !EVENT_STATUS_FLAGS != 0 || values & !mask != 0 {
        return Err(pyo3::exceptions::PyValueError::new_err(
            "invalid event status patch",
        ));
    }
    for (bit, tag) in [
        (EVENT_STATUS_OUTLIER, EVENT_META_OUTLIER),
        (EVENT_STATUS_REJECTED, EVENT_META_REJECTION),
        (EVENT_STATUS_SOFT_FAILED, EVENT_META_SOFT_FAIL),
    ] {
        if mask & bit == 0 {
            continue;
        }
        entries.retain(|(existing_tag, _)| *existing_tag != tag);
        if values & bit != 0 {
            let value = if tag == EVENT_META_OUTLIER {
                Vec::new()
            } else {
                vec![1]
            };
            entries.push((tag, value));
        }
    }
    Ok(())
}

/// One locator value is only the 16-byte room EventDag collection id. The
/// duplicate EventDag locator (version + status flags + event id) is gone;
/// status and event identity live in the event record.
fn encode_event_locator(room_collection: &[u8; 16]) -> Vec<u8> {
    room_collection.to_vec()
}

fn decode_event_locator(value: &[u8], expected_event_id: &str) -> PyResult<[u8; 16]> {
    if value.len() != 16 {
        return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
            "invalid or legacy event locator for {expected_event_id}; recreate the embedded store"
        )));
    }
    Ok(value.try_into().expect("fixed event locator width"))
}

fn resolve_state_events_rooms(
    engine: &PackfileStorage,
    event_ids: &[String],
) -> PyResult<Vec<Option<[u8; 16]>>> {
    let node_ids: Vec<NodeId> = event_ids.iter().map(|id| event_node_id(id)).collect();
    let mut by_collection: HashMap<[u8; 16], Vec<(usize, NodeId)>> = HashMap::new();
    for (position, node_id) in node_ids.iter().enumerate() {
        by_collection
            .entry(event_locator_collection_id(node_id))
            .or_default()
            .push((position, *node_id));
    }
    let mut rooms: Vec<Option<[u8; 16]>> = vec![None; event_ids.len()];
    for (collection, entries) in by_collection {
        let only_ids: Vec<NodeId> = entries.iter().map(|(_, id)| *id).collect();
        let mut found = engine
            .get_read_committed(&collection, &only_ids)
            .map_err(map_read_storage_error)?;
        if opened_read_only()
            && found
                .iter()
                .any(|record| record.as_ref().is_none_or(|data| data.bytes.is_empty()))
        {
            engine.refresh_collection(&collection).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "mtxdb refresh event locator error: {e}"
                ))
            })?;
            found = engine
                .get_read_committed(&collection, &only_ids)
                .map_err(map_read_storage_error)?;
        }
        for ((position, _), record) in entries.into_iter().zip(found) {
            let Some(data) = record.filter(|data| !data.bytes.is_empty()) else {
                continue;
            };
            rooms[position] = Some(decode_event_locator(&data.bytes, &event_ids[position])?);
        }
    }
    Ok(rooms)
}

/// Resolve each event id's room from the State-pool locator, but only when
/// the event body record actually exists in that room's EventDag collection.
pub(crate) fn event_body_rooms(event_ids: &[String]) -> PyResult<Vec<Option<[u8; 16]>>> {
    if event_ids.is_empty() {
        return Ok(Vec::new());
    }
    let state_engine = state_db()?;
    let rooms = resolve_state_events_rooms(&state_engine, event_ids)?;
    let dag_engine = event_dag_db()?;
    let mut by_collection: HashMap<[u8; 16], Vec<(usize, NodeId)>> = HashMap::new();
    for (position, room) in rooms.iter().enumerate() {
        if let Some(collection) = room {
            by_collection
                .entry(*collection)
                .or_default()
                .push((position, event_node_id(&event_ids[position])));
        }
    }
    let mut existing_rooms: Vec<Option<[u8; 16]>> = vec![None; event_ids.len()];
    for (collection, entries) in by_collection {
        let nodes: Vec<NodeId> = entries.iter().map(|(_, node)| *node).collect();
        let found = dag_engine
            .get_read_committed(&collection, &nodes)
            .map_err(map_read_storage_error)?;
        for ((position, _), record) in entries.into_iter().zip(found) {
            if record.is_some_and(|data| !data.bytes.is_empty()) {
                existing_rooms[position] = Some(collection);
            }
        }
    }
    Ok(existing_rooms)
}

/// 128-bit identity for an event inside the mirror: the first 16 bytes of
/// BLAKE3 over the complete event id, with no prefix or namespace salt. This
/// matches mtxdb's `event_record_id` and every other storage `NodeId` here
/// (see `kv_node_id`, `root_node_id`, and the auth-chain helpers).
///
/// No u64 truncation of the event id anywhere; the id is hashed in full.
pub(crate) fn event_node_id(event_id: &str) -> NodeId {
    blake3_node_id(event_id.as_bytes())
}

/// Deterministic locator collection for `node_id`: one of
/// `EVENT_LOCATOR_BUCKETS` collections, picked from low bits of the event's
/// own node id so a server's event ids spread evenly across canonical locator collections
/// (`sys:event-locator:{bucket}`).
pub(crate) fn event_locator_collection_id(node_id: &NodeId) -> [u8; 16] {
    let bucket = u32::from_le_bytes([node_id[0], node_id[1], node_id[2], node_id[3]])
        % EVENT_LOCATOR_BUCKETS;
    let canonical = format!("sys:event-locator:{bucket}");
    derive_collection_id(Some(*b"EVNT"), canonical.as_bytes())
}

/// Room-scoped EventDag collection id: derived as the member collection
/// with the `EVNT` tag under the room's group identity (`!room:server`).
pub(crate) fn event_dag_room_id(room_id: &str) -> [u8; 16] {
    let group_digest = group_full_logical_id(room_id.as_bytes());
    member_collection_id(*b"EVNT", &group_digest)
}

// -----------------------------------------------------------------------------
// Driver-Owned Collection Metadata Constructors
// -----------------------------------------------------------------------------
// Sithnapse supplies the Matrix-specific group canonical ID (`!room:server` or
// `sys:*`), the member namespace (`STAT`, `EVNT`, `PREV`, `AUTH`), and the
// schema/role for each collection family. mtxdb recomputes the 128-bit member
// ID and cross-checks the metadata to detect 128-bit truncation collisions.

#[allow(dead_code)]
#[must_use]
pub(crate) fn flat_kv_metadata() -> CollectionMetadata {
    CollectionMetadata {
        member_namespace: Some(MEMBER_NAMESPACE_INTL),
        collection_canonical_id: b"sys:flat-kv".to_vec(),
        record_id_rule: RecordIdentityRule {
            policy: FrameIdPolicy::ExternalCanonicalIdToCrosscheck,
            digest_algorithm: DigestAlgorithm::Blake3,
        },
        payload: PayloadPolicy::Source,
        extension: None,
        role: Some("system_auxiliary".to_owned()),
        schema: Some("sithnapse.flat-kv.v1".to_owned()),
    }
}

#[allow(dead_code)]
#[must_use]
pub(crate) fn state_group_aux_metadata() -> CollectionMetadata {
    CollectionMetadata {
        member_namespace: Some(MEMBER_NAMESPACE_INTL),
        collection_canonical_id: b"sys:matrix-state-groups".to_vec(),
        record_id_rule: RecordIdentityRule {
            policy: FrameIdPolicy::ExternalCanonicalIdToCrosscheck,
            digest_algorithm: DigestAlgorithm::Blake3,
        },
        payload: PayloadPolicy::Source,
        extension: None,
        role: Some("system_auxiliary".to_owned()),
        schema: Some("sithnapse.state-groups.v1".to_owned()),
    }
}

#[allow(dead_code)]
#[must_use]
pub(crate) fn event_locator_metadata(bucket: u32) -> CollectionMetadata {
    CollectionMetadata {
        member_namespace: Some(*b"EVNT"),
        collection_canonical_id: format!("sys:event-locator:{bucket}").into_bytes(),
        record_id_rule: RecordIdentityRule {
            policy: FrameIdPolicy::ExternalCanonicalIdToCrosscheck,
            digest_algorithm: DigestAlgorithm::Blake3,
        },
        payload: PayloadPolicy::Source,
        extension: None,
        role: Some("event_locator".to_owned()),
        schema: Some("sithnapse.event-locator.v1".to_owned()),
    }
}

#[allow(dead_code)]
#[must_use]
pub(crate) fn event_dag_metadata(room_id: &str) -> CollectionMetadata {
    CollectionMetadata {
        member_namespace: Some(*b"EVNT"),
        collection_canonical_id: room_id.as_bytes().to_vec(),
        record_id_rule: RecordIdentityRule {
            policy: FrameIdPolicy::ExternalCanonicalIdToCrosscheck,
            digest_algorithm: DigestAlgorithm::Blake3,
        },
        payload: PayloadPolicy::Source,
        extension: None,
        role: Some("event_dag".to_owned()),
        schema: Some("sithnapse.event-dag.v1".to_owned()),
    }
}

#[allow(dead_code)]
#[must_use]
pub(crate) fn auth_chain_metadata(room_id: &str) -> CollectionMetadata {
    CollectionMetadata {
        member_namespace: Some(*b"AUTH"),
        collection_canonical_id: room_id.as_bytes().to_vec(),
        record_id_rule: RecordIdentityRule {
            policy: FrameIdPolicy::ExternalCanonicalIdToCrosscheck,
            digest_algorithm: DigestAlgorithm::Blake3,
        },
        payload: PayloadPolicy::Source,
        extension: None,
        role: Some("auth_chain".to_owned()),
        schema: Some("sithnapse.auth-chain.v1".to_owned()),
    }
}

#[allow(dead_code)]
#[must_use]
pub(crate) fn prev_edges_metadata(room_id: &str) -> CollectionMetadata {
    CollectionMetadata {
        member_namespace: Some(*b"PREV"),
        collection_canonical_id: room_id.as_bytes().to_vec(),
        record_id_rule: RecordIdentityRule {
            policy: FrameIdPolicy::ExternalCanonicalIdToCrosscheck,
            digest_algorithm: DigestAlgorithm::Blake3,
        },
        payload: PayloadPolicy::Source,
        extension: None,
        role: Some("previous_edges".to_owned()),
        schema: Some("sithnapse.previous-edges.v1".to_owned()),
    }
}

#[allow(dead_code)]
#[must_use]
pub(crate) fn state_hamt_metadata(room_id: &str) -> CollectionMetadata {
    CollectionMetadata {
        member_namespace: Some(*b"STAT"),
        collection_canonical_id: room_id.as_bytes().to_vec(),
        record_id_rule: RecordIdentityRule {
            policy: FrameIdPolicy::ExternalCanonicalIdToCrosscheck,
            digest_algorithm: DigestAlgorithm::Blake3,
        },
        payload: PayloadPolicy::Source,
        extension: None,
        role: Some("state_hamt".to_owned()),
        schema: Some("sithnapse.state-hamt.v1".to_owned()),
    }
}

/// One event-JSON write, keyed for the EventDag pool: `(collection, records)`
/// groups in the order they must be written.
type EventJsonPuts = Vec<([u8; 16], Vec<(NodeId, NodeData)>)>;

/// Reject rows the mirror cannot store: an empty record is the tombstone
/// encoding.
fn validate_event_json_rows(rows: &[(String, String, Vec<u8>)]) -> PyResult<()> {
    for (_, _, record) in rows {
        if record.is_empty() {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "event_json_put does not accept an empty record (used as a tombstone)",
            ));
        }
    }
    Ok(())
}

/// The records an `event_json_put` writes, grouped by collection so each
/// locator bucket / room dag collection is written with one `put_many`.
/// Returns the room DAG writes and the locator writes, in the order they must
/// be applied: bodies first, locator publication last, so a stale locator may
/// only ever be a miss, never a pointer to a body that isn't there. The direct
/// and the transactional write paths both use this, so they cannot disagree
/// about a record's key.
fn event_json_body_puts(rows: Vec<(String, String, Vec<u8>)>) -> EventJsonPuts {
    let mut dag_puts: HashMap<[u8; 16], Vec<(NodeId, NodeData)>> = HashMap::new();
    for (room_id, event_id, record) in rows {
        let identity = event_node_id(&event_id);
        let room_collection = event_dag_room_id(&room_id);
        let puts = dag_puts.entry(room_collection).or_default();
        puts.push((identity, NodeData::new(bytes::Bytes::from(record))));
    }
    dag_puts.into_iter().collect()
}

fn event_locator_puts(rows: Vec<(String, String)>) -> HashMap<[u8; 16], Vec<(NodeId, NodeData)>> {
    let mut puts: HashMap<[u8; 16], Vec<(NodeId, NodeData)>> = HashMap::new();
    for (room_id, event_id) in rows {
        let identity = event_node_id(&event_id);
        let room_collection = event_dag_room_id(&room_id);
        let value = encode_event_locator(&room_collection);
        puts.entry(event_locator_collection_id(&identity))
            .or_default()
            .push((identity, NodeData::new(bytes::Bytes::from(value))));
    }
    puts
}

/// Put event_json records into the room-aware mirror: a room-only State-pool
/// locator (`event_locator_collection_id` bucket -> room EventDag collection
/// id) and one binary record per event in the room's own EventDag collection
/// (`event_node_id`).
///
/// `rows` are `(room_id, event_id, record)`. The record is the opaque event
/// record encoded by the Python side (metadata TLV carrying status/event-id
/// and application metadata, then JSON body).
#[pyfunction]
pub fn event_json_put(py: Python<'_>, rows: Vec<(String, String, Vec<u8>)>) -> PyResult<()> {
    assert_writable()?;
    validate_event_json_rows(&rows)?;
    py.detach(|| {
        let state_engine = state_db()?;
        let dag_engine = event_dag_db()?;
        let _guard = EVENT_LOCATOR_WRITE_LOCK.lock().map_err(|_| {
            pyo3::exceptions::PyRuntimeError::new_err("event locator lock poisoned")
        })?;
        // Read the room-only locators before writing anything. Existing
        // locators are create-only here; a differing room is rejected.
        let mut wanted: HashMap<[u8; 16], Vec<(usize, NodeId)>> = HashMap::new();
        for (position, (_, event_id, _)) in rows.iter().enumerate() {
            let node = event_node_id(event_id);
            wanted
                .entry(event_locator_collection_id(&node))
                .or_default()
                .push((position, node));
        }
        let mut exists = vec![false; rows.len()];
        for (collection, entries) in &wanted {
            let nodes: Vec<NodeId> = entries.iter().map(|(_, node)| *node).collect();
            let found = state_engine
                .get_read_committed(collection, &nodes)
                .map_err(map_read_storage_error)?;
            for ((position, _), record) in entries.iter().zip(found) {
                let Some(data) = record.filter(|data| !data.bytes.is_empty()) else {
                    continue;
                };
                let room = decode_event_locator(&data.bytes, &rows[*position].1)?;
                if room != event_dag_room_id(&rows[*position].0) {
                    return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                        "event locator for {} already belongs to a different room",
                        rows[*position].1
                    )));
                }
                exists[*position] = true;
            }
        }
        for (collection, pairs) in event_json_body_puts(rows.clone()) {
            dag_engine.put_many(&collection, &pairs).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb put error: {e}"))
            })?;
        }
        let missing: Vec<(String, String)> = rows
            .into_iter()
            .enumerate()
            .filter(|(position, _)| !exists[*position])
            .map(|(_, (room, event, _))| (room, event))
            .collect();
        for (collection, pairs) in event_locator_puts(missing) {
            state_engine.put_many(&collection, &pairs).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb locator put error: {e}"))
            })?;
        }
        Ok(())
    })
}

/// Replace event bodies (the complete binary record including its inline
/// status/application metadata) without touching the room-only locator.
#[pyfunction]
pub fn event_json_body_put(py: Python<'_>, rows: Vec<(String, String, Vec<u8>)>) -> PyResult<()> {
    assert_writable()?;
    validate_event_json_rows(&rows)?;
    py.detach(|| {
        let engine = event_dag_db()?;
        for (collection, pairs) in event_json_body_puts(rows) {
            engine.put_many(&collection, &pairs).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb body put error: {e}"))
            })?;
        }
        Ok(())
    })
}

/// Read event records directly by `(room_id, event_id)`, without consulting
/// the locator. Used by offline migrations and tests.
#[pyfunction]
pub fn event_json_body_get(
    py: Python<'_>,
    rows: Vec<(String, String)>,
) -> PyResult<Vec<Option<Vec<u8>>>> {
    py.detach(|| {
        let engine = event_dag_db()?;
        let mut grouped: HashMap<[u8; 16], Vec<(usize, NodeId)>> = HashMap::new();
        for (position, (room_id, event_id)) in rows.iter().enumerate() {
            grouped
                .entry(event_dag_room_id(room_id))
                .or_default()
                .push((position, event_node_id(event_id)));
        }
        let mut out: Vec<Option<Vec<u8>>> = vec![None; rows.len()];
        for (collection, entries) in grouped {
            let nodes: Vec<NodeId> = entries.iter().map(|(_, node)| *node).collect();
            let records = engine
                .get_read_committed(&collection, &nodes)
                .map_err(map_read_storage_error)?;
            for ((position, _), record) in entries.into_iter().zip(records) {
                if let Some(data) = record.filter(|data| !data.bytes.is_empty()) {
                    out[position] = Some(data.bytes.to_vec());
                }
            }
        }
        Ok(out)
    })
}

/// Publish room-only State-pool locators. Status is part of the event record,
/// not the locator.
#[pyfunction]
pub fn event_locator_put(py: Python<'_>, rows: Vec<(String, String)>) -> PyResult<()> {
    assert_writable()?;
    py.detach(|| {
        let engine = state_db()?;
        let _guard = EVENT_LOCATOR_WRITE_LOCK.lock().map_err(|_| {
            pyo3::exceptions::PyRuntimeError::new_err("event locator lock poisoned")
        })?;
        for (collection, pairs) in event_locator_puts(rows) {
            engine.put_many(&collection, &pairs).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!("event locator put error: {e}"))
            })?;
        }
        Ok(())
    })
}

/// Return event status from inline record metadata. Missing locators or
/// records return `None`; malformed metadata is an error.
#[pyfunction]
pub fn event_status_get(
    py: Python<'_>,
    event_ids: Vec<String>,
) -> PyResult<Vec<(String, Option<EventStatusValue>)>> {
    py.detach(|| {
        let state_engine = state_db()?;
        let dag_engine = event_dag_db()?;
        let rooms = resolve_state_events_rooms(&state_engine, &event_ids)?;
        let mut by_collection: HashMap<[u8; 16], Vec<(usize, NodeId)>> = HashMap::new();
        for (position, room) in rooms.iter().enumerate() {
            if let Some(collection) = room {
                by_collection
                    .entry(*collection)
                    .or_default()
                    .push((position, event_node_id(&event_ids[position])));
            }
        }
        let mut values = vec![None; event_ids.len()];
        for (collection, entries) in by_collection {
            let nodes: Vec<NodeId> = entries.iter().map(|(_, node)| *node).collect();
            let mut found = dag_engine
                .get_read_committed(&collection, &nodes)
                .map_err(map_read_storage_error)?;
            if opened_read_only() && found.iter().any(Option::is_none) {
                dag_engine.refresh_collection(&collection).map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!(
                        "mtxdb refresh event record error: {e}"
                    ))
                })?;
                found = dag_engine
                    .get_read_committed(&collection, &nodes)
                    .map_err(map_read_storage_error)?;
            }
            for ((position, _), record) in entries.into_iter().zip(found) {
                let Some(data) = record.filter(|data| !data.bytes.is_empty()) else {
                    continue;
                };
                let parsed = parse_event_record(&data.bytes)?;
                values[position] = Some(event_record_status(&parsed.entries));
            }
        }
        Ok(event_ids.into_iter().zip(values).collect())
    })
}

/// Patch inline status tags in event records, preserving body and all other
/// metadata tags. Shared-WAL mode uses record-version expectations; direct
/// mode serializes the RMW under the single-writer process lock.
#[pyfunction]
pub fn event_status_patch(py: Python<'_>, rows: Vec<(String, u8, u8)>) -> PyResult<()> {
    assert_writable()?;
    for (_, mask, values) in &rows {
        if mask & !EVENT_STATUS_FLAGS != 0 || values & !mask != 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "invalid event status patch",
            ));
        }
    }
    py.detach(|| {
        let _guard = EVENT_LOCATOR_WRITE_LOCK.lock().map_err(|_| {
            pyo3::exceptions::PyRuntimeError::new_err("event locator lock poisoned")
        })?;
        let event_ids: Vec<String> = rows
            .iter()
            .map(|(event_id, _, _)| event_id.clone())
            .collect();
        let state_engine = state_db()?;
        let rooms = resolve_state_events_rooms(&state_engine, &event_ids)?;
        let mut grouped: HashMap<[u8; 16], Vec<EventStatusPatch>> = HashMap::new();
        for ((event_id, mask, values), room) in rows.into_iter().zip(rooms) {
            let Some(room) = room else {
                continue;
            };
            let node = event_node_id(&event_id);
            grouped
                .entry(room)
                .or_default()
                .push((event_id, node, mask, values));
        }
        let pools = pools()?;
        if let Some(database) = pools.shared_database.as_ref() {
            for (collection, entries) in grouped {
                let mut committed = false;
                for _ in 0..64 {
                    let transaction = database.begin_transaction();
                    let nodes: Vec<NodeId> = entries.iter().map(|entry| entry.1).collect();
                    let (records, versions) = transaction
                        .get_with_record_versions(ShardType::EventDag, &collection, &nodes)
                        .map_err(|e| map_transaction_error("read event status", e))?;
                    let mut writes = Vec::new();
                    for (((_event_id, node, mask, values), record), version) in
                        entries.iter().zip(records).zip(versions)
                    {
                        let Some(data) = record.filter(|data| !data.bytes.is_empty()) else {
                            continue;
                        };
                        let parsed = parse_event_record(&data.bytes)?;
                        let mut entries = parsed.entries;
                        patch_event_record_status(&mut entries, *mask, *values)?;
                        let new_record =
                            encode_event_record(parsed.format_version, entries, parsed.body)?;
                        transaction
                            .expect_record_version(ShardType::EventDag, collection, *node, version)
                            .map_err(|e| map_transaction_io_error("expect event status", e))?;
                        transaction
                            .put(
                                ShardType::EventDag,
                                collection,
                                *node,
                                &NodeData::new(bytes::Bytes::from(new_record)),
                            )
                            .map_err(|e| map_transaction_io_error("stage event status", e))?;
                        writes.push(());
                    }
                    if writes.is_empty() {
                        committed = true;
                        break;
                    }
                    match transaction.commit() {
                        Ok(()) => {
                            committed = true;
                            break;
                        }
                        Err(error) if error.is_stale_read() || is_retryable_contention(&error) => {
                            continue;
                        }
                        Err(error) => {
                            return Err(map_transaction_error("commit event status", error))
                        }
                    }
                }
                if !committed {
                    return Err(pyo3::exceptions::PyBlockingIOError::new_err(
                        "event status update exceeded retry limit",
                    ));
                }
            }
            return Ok(());
        }

        let engine = event_dag_db()?;
        for (collection, entries) in grouped {
            let nodes: Vec<NodeId> = entries.iter().map(|entry| entry.1).collect();
            let records = engine
                .get_read_committed(&collection, &nodes)
                .map_err(map_read_storage_error)?;
            let mut writes = Vec::new();
            for ((_event_id, node, mask, values), record) in entries.iter().zip(records) {
                let Some(data) = record.filter(|data| !data.bytes.is_empty()) else {
                    continue;
                };
                let parsed = parse_event_record(&data.bytes)?;
                let mut metadata = parsed.entries;
                patch_event_record_status(&mut metadata, *mask, *values)?;
                let new_record = encode_event_record(parsed.format_version, metadata, parsed.body)?;
                writes.push((*node, NodeData::new(bytes::Bytes::from(new_record))));
            }
            if writes.is_empty() {
                continue;
            }
            engine.put_many(&collection, &writes).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!("event status patch error: {e}"))
            })?;
        }
        Ok(())
    })
}

/// A write transaction spanning the mtxdb pools. Writes staged through it are
/// invisible to every reader until `commit()`, which publishes them as one
/// journal group: all of them or none. `abort()` discards them. Only available
/// with the shared WAL (see `begin_transaction`).
#[pyclass(frozen, name = "MtxdbTransaction")]
pub struct PyMtxdbTransaction {
    /// `inner` borrows `_database` for `'static`; the `Arc` keeps the
    /// `Database` alive and at a stable address for the struct's lifetime.
    /// `inner` is declared first so it is dropped before the `Arc`.
    inner: DatabaseTransaction<'static>,
    _database: Arc<Database>,
    /// Whether this transaction has already released its slot in
    /// `ACTIVE_TRANSACTIONS` (on commit/abort or drop).
    finished: AtomicBool,
    /// Timeline rows buffered by `event_timeline_put`, staged at commit under
    /// the timeline lock (see `embedded_timeline`).
    timeline_rows: Mutex<Vec<embedded_timeline::TimelineRow>>,
}

impl PyMtxdbTransaction {
    /// Take the buffered timeline rows, leaving the buffer empty.
    fn take_timeline_rows(&self) -> Result<Vec<embedded_timeline::TimelineRow>, StorageError> {
        self.timeline_rows
            .lock()
            .map(|mut rows| std::mem::take(&mut *rows))
            .map_err(|_| StorageError::Internal("timeline row buffer poisoned".to_owned()))
    }

    fn finish(&self) {
        if !self.finished.swap(true, Ordering::SeqCst) {
            ACTIVE_TRANSACTIONS.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

impl Drop for PyMtxdbTransaction {
    fn drop(&mut self) {
        self.finish();
    }
}

/// `DatabaseTransaction::put` (`event_json_put`/edges staging) fails with a
/// plain `io::Error`; journal contention shows up the same way it does for a
/// direct write, `ErrorKind::WouldBlock`, so map it retryable the same way
/// `map_read_storage_error` maps a contended read.
pub(crate) fn map_transaction_io_error(context: &str, error: std::io::Error) -> PyErr {
    let retryable = error.kind() == std::io::ErrorKind::WouldBlock;
    let message = format!("mtxdb transaction {context}: {error}");
    if retryable {
        pyo3::exceptions::PyBlockingIOError::new_err(message)
    } else {
        pyo3::exceptions::PyRuntimeError::new_err(message)
    }
}

/// `DatabaseTransaction::commit`/`abort` fail with `StorageError`. Previously
/// always a plain `PyRuntimeError`, which meant a contended commit was not
/// retried the way a contended direct write or read already is -- fixed here
/// to match `map_read_storage_error`'s retryable mapping.
pub(crate) fn map_transaction_error(context: &str, error: StorageError) -> PyErr {
    match error {
        StorageError::StaleRead {
            pool,
            collection_id,
            expected,
            actual,
        } => stale_read_error(pool, collection_id, expected, actual),
        StorageError::WouldBlock(message) => pyo3::exceptions::PyBlockingIOError::new_err(format!(
            "mtxdb transaction {context}: {message}"
        )),
        StorageError::Unsupported(message) => pyo3::exceptions::PyRuntimeError::new_err(format!(
            "mtxdb transaction {context}: {message}"
        )),
        error => {
            let retryable = matches!(
                &error,
                StorageError::Io(io_error) if io_error.kind() == std::io::ErrorKind::WouldBlock
            );
            let message = format!("mtxdb transaction {context}: {error}");
            if retryable {
                pyo3::exceptions::PyBlockingIOError::new_err(message)
            } else {
                pyo3::exceptions::PyRuntimeError::new_err(message)
            }
        }
    }
}

/// Records and their covered per-record write versions, as returned across the
/// PyO3 boundary by `get_with_record_versions`.
type PyRecordVersions = PyResult<(Vec<Option<Vec<u8>>>, Vec<u64>)>;

#[pymethods]
impl PyMtxdbTransaction {
    /// Read records and the collection's logical version from one visibility
    /// boundary. Pool tags: 0=event DAG, 1=state, 2=server info.
    /// Collection and node IDs must each be 16 bytes. Records are returned in
    /// node_ids order as bytes or None.
    pub fn get_with_collection_version(
        &self,
        py: Python<'_>,
        pool_tag: u8,
        collection_id: Vec<u8>,
        node_ids: Vec<Vec<u8>>,
    ) -> PyResult<(Vec<Option<Vec<u8>>>, u64)> {
        let pool = parse_pool_tag(pool_tag)?;
        let collection_id = parse_collection_id(collection_id)?;
        let node_ids = parse_node_ids(node_ids)?;
        py.detach(|| {
            let (records, version) = self
                .inner
                .get_with_collection_version(pool, &collection_id, &node_ids)
                .map_err(map_versioned_storage_error)?;
            Ok((
                records
                    .into_iter()
                    .map(|record| record.map(|data| data.bytes.to_vec()))
                    .collect(),
                version,
            ))
        })
    }

    /// Require the collection's logical version to remain unchanged through
    /// commit. A conflict raises `StaleReadError`, with `(message, pool,
    /// collection_id, expected, actual)` in its args.
    pub fn expect_collection_version(
        &self,
        pool_tag: u8,
        collection_id: Vec<u8>,
        expected: u64,
    ) -> PyResult<()> {
        let pool = parse_pool_tag(pool_tag)?;
        let collection_id = parse_collection_id(collection_id)?;
        self.inner
            .expect_collection_version(pool, collection_id, expected)
            .map_err(|error| map_transaction_io_error("stage version expectation", error))
    }

    /// Read records and each record's write version from one visibility
    /// boundary. Every returned version is covered by the returned data, so a
    /// caller can stage per-record preconditions instead of the coarser
    /// collection version. Pool tags and id widths match
    /// `get_with_collection_version`; versions are returned in `node_ids`
    /// order as `0` for a legacy frame with no recorded write version.
    pub fn get_with_record_versions(
        &self,
        py: Python<'_>,
        pool_tag: u8,
        collection_id: Vec<u8>,
        node_ids: Vec<Vec<u8>>,
    ) -> PyRecordVersions {
        let pool = parse_pool_tag(pool_tag)?;
        let collection_id = parse_collection_id(collection_id)?;
        let node_ids = parse_node_ids(node_ids)?;
        py.detach(|| {
            let (records, versions) = self
                .inner
                .get_with_record_versions(pool, &collection_id, &node_ids)
                .map_err(map_versioned_storage_error)?;
            Ok((
                records
                    .into_iter()
                    .map(|record| record.map(|data| data.bytes.to_vec()))
                    .collect(),
                versions,
            ))
        })
    }

    /// Require a single record's write version to remain unchanged through
    /// commit. A conflict raises `StaleReadError`, with `(message, pool,
    /// collection_id, expected, actual)` in its args.
    pub fn expect_record_version(
        &self,
        pool_tag: u8,
        collection_id: Vec<u8>,
        node_id: Vec<u8>,
        expected: u64,
    ) -> PyResult<()> {
        let pool = parse_pool_tag(pool_tag)?;
        let collection_id = parse_collection_id(collection_id)?;
        let node_id = parse_node_ids(vec![node_id])?[0];
        self.inner
            .expect_record_version(pool, collection_id, node_id, expected)
            .map_err(|error| map_transaction_io_error("stage record version expectation", error))
    }

    /// Stage an arbitrary 16-byte-keyed record in the selected pool.
    pub fn put(
        &self,
        py: Python<'_>,
        pool_tag: u8,
        collection_id: Vec<u8>,
        node_id: Vec<u8>,
        payload: Vec<u8>,
    ) -> PyResult<()> {
        let pool = parse_pool_tag(pool_tag)?;
        let collection_id = parse_collection_id(collection_id)?;
        let node_id = parse_node_ids(vec![node_id])?[0];
        py.detach(|| {
            self.inner
                .put(
                    pool,
                    collection_id,
                    node_id,
                    &NodeData::new(bytes::Bytes::from(payload)),
                )
                .map_err(|error| map_transaction_io_error("stage put", error))
        })
    }

    /// Stage what `event_json_put` would write, without touching the pool.
    fn event_json_put(&self, py: Python<'_>, rows: Vec<(String, String, Vec<u8>)>) -> PyResult<()> {
        validate_event_json_rows(&rows)?;
        py.detach(|| {
            let locator_rows: Vec<_> = rows
                .iter()
                .map(|(room, event, _)| (room.clone(), event.clone()))
                .collect();
            let _guard = EVENT_LOCATOR_WRITE_LOCK.lock().map_err(|_| {
                pyo3::exceptions::PyRuntimeError::new_err("event locator lock poisoned")
            })?;
            for (collection, pairs) in event_json_body_puts(rows) {
                for (node, data) in pairs {
                    self.inner
                        .put(ShardType::EventDag, collection, node, &data)
                        .map_err(|e| map_transaction_io_error("stage event record", e))?;
                }
            }
            for (collection, pairs) in event_locator_puts(locator_rows) {
                for (node, data) in pairs {
                    self.inner
                        .put(ShardType::State, collection, node, &data)
                        .map_err(|e| map_transaction_io_error("stage event locator", e))?;
                }
            }
            Ok(())
        })
    }

    /// Stage an event record replacement without rewriting its locator.
    fn event_json_body_put(
        &self,
        py: Python<'_>,
        rows: Vec<(String, String, Vec<u8>)>,
    ) -> PyResult<()> {
        validate_event_json_rows(&rows)?;
        py.detach(|| {
            for (collection, pairs) in event_json_body_puts(rows) {
                for (node, data) in pairs {
                    self.inner
                        .put(ShardType::EventDag, collection, node, &data)
                        .map_err(|e| map_transaction_io_error("stage event record", e))?;
                }
            }
            Ok(())
        })
    }

    /// Stage room-only State-pool event locators with the event record
    /// transaction.
    fn event_locator_put(&self, rows: Vec<(String, String)>) -> PyResult<()> {
        for (collection, pairs) in event_locator_puts(rows) {
            for (node, data) in pairs {
                self.inner
                    .put(ShardType::State, collection, node, &data)
                    .map_err(|e| map_transaction_io_error("stage event locator", e))?;
            }
        }
        Ok(())
    }

    /// Stage status-bit patches after reading each event record under a
    /// record-version expectation. Status lives inline in the event record;
    /// other metadata and the body are preserved.
    fn event_status_patch(&self, rows: Vec<(String, u8, u8)>) -> PyResult<()> {
        for (_, mask, values) in &rows {
            if mask & !EVENT_STATUS_FLAGS != 0 || values & !mask != 0 {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "invalid event status patch",
                ));
            }
        }
        let event_ids: Vec<String> = rows
            .iter()
            .map(|(event_id, _, _)| event_id.clone())
            .collect();
        let state_engine = state_db()?;
        let rooms = resolve_state_events_rooms(&state_engine, &event_ids)?;
        let mut grouped: HashMap<[u8; 16], Vec<EventStatusPatch>> = HashMap::new();
        for ((event_id, mask, values), room) in rows.into_iter().zip(rooms) {
            let Some(room) = room else {
                continue;
            };
            let node = event_node_id(&event_id);
            grouped
                .entry(room)
                .or_default()
                .push((event_id, node, mask, values));
        }
        for (collection, entries) in grouped {
            let nodes: Vec<NodeId> = entries.iter().map(|entry| entry.1).collect();
            let (records, versions) = self
                .inner
                .get_with_record_versions(ShardType::EventDag, &collection, &nodes)
                .map_err(|e| map_transaction_error("read staged event status", e))?;
            for (((_event_id, node, mask, values), record), version) in
                entries.iter().zip(records).zip(versions)
            {
                let Some(data) = record.filter(|data| !data.bytes.is_empty()) else {
                    continue;
                };
                let parsed = parse_event_record(&data.bytes)?;
                let mut metadata = parsed.entries;
                patch_event_record_status(&mut metadata, *mask, *values)?;
                let value = encode_event_record(parsed.format_version, metadata, parsed.body)?;
                self.inner
                    .expect_record_version(ShardType::EventDag, collection, *node, version)
                    .map_err(|e| map_transaction_io_error("expect event status", e))?;
                self.inner
                    .put(
                        ShardType::EventDag,
                        collection,
                        *node,
                        &NodeData::new(bytes::Bytes::from(value)),
                    )
                    .map_err(|e| map_transaction_io_error("stage event status", e))?;
            }
        }
        Ok(())
    }

    /// Stage outbound auth edges and their inbound child index in the
    /// persistence transaction that stages the event JSON and DAG edges.
    fn auth_chain_edges_put(
        &self,
        py: Python<'_>,
        room_id: String,
        rows: Vec<(u32, Vec<u32>)>,
    ) -> PyResult<()> {
        py.detach(|| stage_auth_chain_edges(&self.inner, &room_id, &rows))
    }

    /// Buffer room timeline rows for non-outlier events:
    /// `(room_id, event_id, topological_ordering, origin_server_ts,
    /// stream_ordering)`. They are staged into both ordered indexes, with an
    /// event-id record each, when this transaction commits.
    fn event_timeline_put(&self, rows: Vec<embedded_timeline::TimelineRow>) -> PyResult<()> {
        embedded_timeline::validate_rows(&rows)?;
        self.timeline_rows
            .lock()
            .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("timeline row buffer poisoned"))?
            .extend(rows);
        Ok(())
    }

    /// Publish every staged write as one group. After an error, the writes may
    /// or may not have been published, so the transaction must not be aborted.
    ///
    /// Returns the seconds spent inside the engine's `commit()`, excluding the
    /// wait to get the GIL back, so callers can tell the two apart.
    pub fn commit(&self, py: Python<'_>) -> PyResult<f64> {
        py.detach(|| {
            let started = std::time::Instant::now();
            let rows = self
                .take_timeline_rows()
                .map_err(|e| map_transaction_error("commit", e))?;
            embedded_timeline::commit_with_timeline(&self.inner, &self._database, rows, || {
                self.inner.commit()
            })
            .map_err(|e| map_transaction_error("commit", e))?;
            self.finish();
            Ok(started.elapsed().as_secs_f64())
        })
    }

    /// Commit for event persistence, where a stale expectation means the
    /// surrounding SQL transaction must be retried from the beginning.
    pub fn commit_retryable(&self, py: Python<'_>) -> PyResult<f64> {
        py.detach(|| {
            let started = std::time::Instant::now();
            let rows = self
                .take_timeline_rows()
                .map_err(|e| map_transaction_error("commit", e))?;
            embedded_timeline::commit_with_timeline(&self.inner, &self._database, rows, || {
                self.inner.commit()
            })
            .map_err(|error| match error {
                error @ StorageError::StaleRead { .. } => {
                    pyo3::exceptions::PyBlockingIOError::new_err(error.to_string())
                }
                other => map_transaction_error("commit", other),
            })?;
            self.finish();
            Ok(started.elapsed().as_secs_f64())
        })
    }

    /// Discard the staged writes. Fails once publication has started.
    pub fn abort(&self) -> PyResult<()> {
        self.inner
            .abort()
            .map_err(|e| map_transaction_error("abort", e))?;
        self.finish();
        Ok(())
    }
}

/// Recheck a collection version after consuming a lazy scan. The token must
/// have been captured before the scan. Pool tags use the same stable mapping
/// as `MtxdbTransaction.get_with_collection_version`.
#[pyfunction]
pub fn recheck_collection_version(
    py: Python<'_>,
    pool_tag: u8,
    collection_id: Vec<u8>,
    expected: u64,
) -> PyResult<bool> {
    let pool = parse_pool_tag(pool_tag)?;
    let collection_id = parse_collection_id(collection_id)?;
    py.detach(|| {
        db_for_shard_type(pool)?
            .recheck_collection_version(&collection_id, expected)
            .map_err(map_versioned_storage_error)
    })
}

/// `(phase, total seconds, calls)` per transaction-commit phase.
type CommitPhaseRows = Vec<(&'static str, f64, u64)>;

/// Cumulative time (seconds) and call count per transaction-commit phase since
/// the shared database opened, or `None` without a shared WAL. Diagnostics only.
#[pyfunction]
pub fn txn_commit_phases() -> PyResult<Option<CommitPhaseRows>> {
    let pools = pools()?;
    let Some(database) = pools.shared_database.as_ref() else {
        return Ok(None);
    };
    let stats = database.commit_phase_stats();
    let phase = |name, timing: mtxdb::PhaseTiming| (name, timing.total.as_secs_f64(), timing.calls);
    Ok(Some(vec![
        phase("overlay", stats.overlay),
        phase("publish", stats.publish),
        phase("register_wait", stats.register_wait),
        phase("materialize_wait", stats.materialize_wait),
        phase("materialize", stats.materialize),
    ]))
}

/// Begin a transaction, or return `None` when the engine has no shared WAL to
/// publish through (callers then write directly).
#[pyfunction]
pub fn begin_transaction() -> PyResult<Option<PyMtxdbTransaction>> {
    assert_writable()?;
    let pools = pools()?;
    Ok(pools.shared_database.as_ref().map(|database| {
        let database = Arc::clone(database);
        // SAFETY: `database` owns the allocation; the `Arc` stored in the
        // transaction keeps it alive and address-stable until `inner` (which
        // is dropped first) is gone. The transaction only borrows immutably.
        let inner: DatabaseTransaction<'static> =
            unsafe { std::mem::transmute(database.begin_transaction()) };
        ACTIVE_TRANSACTIONS.fetch_add(1, Ordering::SeqCst);
        PyMtxdbTransaction {
            inner,
            _database: database,
            finished: AtomicBool::new(false),
            timeline_rows: Mutex::new(Vec::new()),
        }
    }))
}

/// Read event records by event id: resolve each id's room-only State-pool
/// locator, then read the event record from that room's EventDag collection.
/// Ids with no locator or no record are a miss (the caller's SQL `event_json`
/// fallback takes over). Empty-byte values are treated as absent everywhere.
///
/// Returns `(event_id, record)` in input order.
#[pyfunction]
pub fn event_json_get(py: Python<'_>, event_ids: Vec<String>) -> PyResult<Vec<EventJsonGetRow>> {
    py.detach(|| {
        let state_engine = state_db()?;
        let engine = event_dag_db()?;
        let room_collections = resolve_state_events_rooms(&state_engine, &event_ids)?;
        let node_ids: Vec<NodeId> = event_ids.iter().map(|id| event_node_id(id)).collect();
        let mut dag_ids: HashMap<[u8; 16], Vec<(usize, NodeId)>> = HashMap::new();
        for (position, room_collection) in room_collections.iter().enumerate() {
            if let Some(room_collection) = room_collection {
                dag_ids
                    .entry(*room_collection)
                    .or_default()
                    .push((position, node_ids[position]));
            }
        }
        let mut records: Vec<Option<Vec<u8>>> = vec![None; event_ids.len()];
        for (collection, ids) in dag_ids {
            let node_ids_only: Vec<NodeId> = ids.iter().map(|(_, id)| *id).collect();
            let mut found = engine
                .get_read_committed(&collection, &node_ids_only)
                .map_err(map_read_storage_error)?;
            if opened_read_only() && found.iter().any(|value| value.is_none()) {
                engine.refresh_collection(&collection).map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!(
                        "mtxdb refresh event record error: {e}"
                    ))
                })?;
                found = engine
                    .get_read_committed(&collection, &node_ids_only)
                    .map_err(map_read_storage_error)?;
            }
            for ((position, _), value) in ids.into_iter().zip(found) {
                if let Some(data) = value {
                    if !data.bytes.is_empty() {
                        records[position] = Some(data.bytes.to_vec());
                    }
                }
            }
        }

        Ok(event_ids.into_iter().zip(records).collect())
    })
}

/// Tombstone event records in their room collection and room-only locators in
/// the State locator collections. Locator-driven: no room_id needed.
#[pyfunction]
pub fn event_json_delete(py: Python<'_>, event_ids: Vec<String>) -> PyResult<()> {
    assert_writable()?;
    py.detach(|| {
        let _guard = EVENT_LOCATOR_WRITE_LOCK.lock().map_err(|_| {
            pyo3::exceptions::PyRuntimeError::new_err("event locator lock poisoned")
        })?;
        let state_engine = state_db()?;
        let dag_engine = event_dag_db()?;
        let node_ids: Vec<NodeId> = event_ids.iter().map(|id| event_node_id(id)).collect();
        let room_collections = resolve_state_events_rooms(&state_engine, &event_ids)?;

        let mut locator_tombs: HashMap<[u8; 16], Vec<(NodeId, NodeData)>> = HashMap::new();
        let mut dag_tombs: HashMap<[u8; 16], Vec<(NodeId, NodeData)>> = HashMap::new();
        for (position, room_collection) in room_collections.iter().enumerate() {
            let identity = node_ids[position];
            let locator_collection = event_locator_collection_id(&identity);
            locator_tombs
                .entry(locator_collection)
                .or_default()
                .push((identity, NodeData::new(bytes::Bytes::new())));
            if let Some(room_collection) = room_collection {
                dag_tombs
                    .entry(*room_collection)
                    .or_default()
                    .push((identity, NodeData::new(bytes::Bytes::new())));
            }
        }
        // Tombstone the room-local record before its locator. The locator is
        // the only thing that can find that record again, so removing it first
        // would strand an unreadable body if the process stopped between the
        // two writes and the delete was retried.
        for (collection, pairs) in dag_tombs {
            dag_engine.put_many(&collection, &pairs).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb put error: {e}"))
            })?;
        }
        for (collection, pairs) in locator_tombs {
            state_engine.put_many(&collection, &pairs).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb put error: {e}"))
            })?;
        }
        Ok(())
    })
}

/// Whole-room purge of the event mirror: drops the room's EventDag collection
/// outright with `delete_collection`. Locator entries for the room's events
/// live in the bucketed locator collections and are NOT enumerated here --
/// `purge_events.py`'s room purge still runs `event_json_delete` over the
/// room's known event ids first, which tombstones those; any locator left
/// behind resolves to a now-empty collection and its read falls back to SQL,
/// so it is never served stale data.
#[pyfunction]
pub fn event_json_purge_room(py: Python<'_>, room_id: String) -> PyResult<()> {
    assert_writable()?;
    py.detach(|| {
        let engine = event_dag_db()?;
        let collection = event_dag_room_id(&room_id);
        engine.delete_collection(&collection).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb delete_collection error: {e}"))
        })
    })
}

// -----------------------------------------------------------------------------
// HAMT Materialize / Lookup Wrappers
// -----------------------------------------------------------------------------

use rezzy::hamt::StructuralHash;

use crate::database::hamt_store::{self, NodeCache, StateEntries};
use crate::state_hamt::room_structural_key_raw;

static NODE_CACHE: OnceCell<NodeCache> = OnceCell::new();

fn node_cache() -> &'static NodeCache {
    NODE_CACHE.get_or_init(hamt_store::new_node_cache)
}

#[pyfunction]
pub fn materialize_state_hamt(
    py: Python<'_>,
    room_prefix: Vec<u8>,
    root_structural_hash: Vec<u8>,
    room_id: &str,
) -> PyResult<Option<StateEntries>> {
    let room_prefix: [u8; ROOM_PREFIX_LEN] = room_prefix.try_into().map_err(|_| {
        pyo3::exceptions::PyValueError::new_err(format!(
            "room_prefix must be {ROOM_PREFIX_LEN} bytes"
        ))
    })?;
    let root_structural_hash: StructuralHash = root_structural_hash.try_into().map_err(|_| {
        pyo3::exceptions::PyValueError::new_err("root_structural_hash must be 32 bytes")
    })?;
    let structural_key = room_structural_key_raw(room_id);

    py.detach(|| {
        let engine = state_db()?;
        let store = MtxdbStore { engine };

        hamt_store::materialize_state_hamt(
            &store,
            node_cache(),
            &room_prefix,
            root_structural_hash,
            &structural_key,
        )
        .map(Some)
        .map_err(map_hamt_read_error)
    })
}

#[pyfunction]
pub fn materialize_state_hamts(
    py: Python<'_>,
    roots: Vec<(Vec<u8>, Vec<u8>, String)>,
) -> PyResult<Vec<StateEntries>> {
    let roots = roots
        .into_iter()
        .map(|(room_prefix, root_hash, room_id)| {
            let room_prefix: [u8; ROOM_PREFIX_LEN] = room_prefix.try_into().map_err(|_| {
                pyo3::exceptions::PyValueError::new_err(format!(
                    "room_prefix must be {ROOM_PREFIX_LEN} bytes"
                ))
            })?;
            let root_hash: StructuralHash = root_hash.try_into().map_err(|_| {
                pyo3::exceptions::PyValueError::new_err("root_structural_hash must be 32 bytes")
            })?;
            let structural_key = room_structural_key_raw(&room_id);
            Ok((room_prefix, structural_key, root_hash))
        })
        .collect::<PyResult<Vec<_>>>()?;

    py.detach(|| {
        let engine = state_db()?;
        let store = MtxdbStore { engine };

        hamt_store::materialize_state_hamts(&store, node_cache(), roots)
            .map_err(map_hamt_read_error)
    })
}

/// Key for the embedded `event_id -> state_group` mapping, matching
/// `_event_to_state_group_key` in `embedded_event_to_state_group.py`.
fn event_to_state_group_key(event_id: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(b"event_to_state_group:".len() + event_id.len());
    key.extend_from_slice(b"event_to_state_group:");
    key.extend_from_slice(event_id.as_bytes());
    key
}

/// Key for one state group's event reference count, matching
/// `_state_group_refcount_key` in `embedded_event_to_state_group.py`.
fn state_group_refcount_key(state_group: i64) -> Vec<u8> {
    let mut key = Vec::with_capacity(b"state_group_refcount:".len() + 8);
    key.extend_from_slice(b"state_group_refcount:");
    key.extend_from_slice(&state_group.to_be_bytes());
    key
}

/// Atomically point an event at a different state group and move the state
/// group reference counts with it.
///
/// The mapping write and both counter updates are staged in one mtxdb
/// transaction, so a crash or error cannot expose the new mapping with the
/// old reference counts (or only half of a decrement/increment pair). The
/// engine's `increment_counters` stages the version preconditions, so a
/// concurrent counter writer makes the commit stale; that retries the whole
/// operation (the primitive itself never retries).
#[pyfunction]
pub fn repoint_event_state_group(
    py: Python<'_>,
    event_id: String,
    state_group: i64,
) -> PyResult<Option<i64>> {
    assert_writable()?;
    py.detach(|| {
        let _guard = RMW_LOCK
            .lock()
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(format!("lock poison: {e}")))?;
        let pools = pools()?;
        let database = pools.shared_database.as_ref().ok_or_else(|| {
            pyo3::exceptions::PyRuntimeError::new_err(
                "mtxdb repoint requires the shared WAL opened by open_client",
            )
        })?;
        let collection = kv_room_id();
        let mapping_node = kv_node_id(&event_to_state_group_key(&event_id));
        let new_mapping = NodeData::new(bytes::Bytes::copy_from_slice(&state_group.to_be_bytes()));

        // A racing writer can make several consecutive reads stale before
        // either side gets a quiet commit window. Each retry is cheap, so keep
        // enough headroom for a hot counter without turning contention into a
        // hard error.
        const MAX_ATTEMPTS: usize = 64;
        for attempt in 0..MAX_ATTEMPTS {
            let txn = database.begin_transaction();
            let (records, versions) = txn
                .get_with_record_versions(ShardType::State, &collection, &[mapping_node])
                .map_err(|e| map_transaction_error("read event_to_state_group", e))?;
            txn.expect_record_version(ShardType::State, collection, mapping_node, versions[0])
                .map_err(|e| map_transaction_io_error("expect event_to_state_group version", e))?;

            let old = match records[0].as_ref() {
                Some(data) if data.bytes.is_empty() => None,
                Some(data) => {
                    let bytes: [u8; 8] = data.bytes.as_ref().try_into().map_err(|_| {
                        pyo3::exceptions::PyRuntimeError::new_err(
                            "invalid event_to_state_group record",
                        )
                    })?;
                    Some(i64::from_be_bytes(bytes))
                }
                None => None,
            };

            txn.put(ShardType::State, collection, mapping_node, &new_mapping)
                .map_err(|e| map_transaction_io_error("stage event_to_state_group", e))?;

            // The engine owns the counter read-modify-write and its conflict
            // tracking; a concurrent writer surfaces as a stale commit below.
            if old != Some(state_group) {
                let mut deltas: Vec<(NodeId, i64)> = Vec::with_capacity(2);
                if let Some(old) = old {
                    deltas.push((kv_node_id(&state_group_refcount_key(old)), -1));
                }
                deltas.push((kv_node_id(&state_group_refcount_key(state_group)), 1));
                txn.increment_counters(ShardType::State, collection, &deltas)
                    .map_err(|e| map_transaction_error("increment state_group_refcount", e))?;
            }

            #[cfg(test)]
            if attempt == 0 {
                // Only consume a hook meant for this event: concurrent or
                // unrelated repoints must not swallow the test's rendezvous.
                let hook = {
                    let mut guard = REPOINT_TEST_HOOK.lock().ok();
                    let matches = guard.as_ref().is_some_and(|slot| {
                        slot.as_ref().is_some_and(|hook| hook.event_id == event_id)
                    });
                    if matches {
                        guard.as_mut().and_then(|slot| slot.take())
                    } else {
                        None
                    }
                };
                if let Some(hook) = hook {
                    // Channels, not barriers: if the test side is gone, neither
                    // call can block forever.
                    let _ = hook.staged.send(());
                    let _ = hook.resume.recv();
                }
            }

            match txn.commit() {
                Ok(()) => return Ok(old),
                Err(StorageError::StaleRead { .. }) if attempt + 1 < MAX_ATTEMPTS => {
                    std::thread::yield_now();
                }
                Err(error) if attempt + 1 < MAX_ATTEMPTS && is_retryable_contention(&error) => {
                    std::thread::yield_now();
                }
                Err(error) => return Err(map_transaction_error("commit", error)),
            }
        }

        Err(pyo3::exceptions::PyRuntimeError::new_err(
            "mtxdb repoint_event_state_group did not settle after repeated contention",
        ))
    })
}

pub type PySelectiveQuery = (Vec<u8>, Vec<u8>, Vec<u8>, Vec<(String, String)>);

#[pyfunction]
pub fn lookup_state_hamts(
    py: Python<'_>,
    queries: Vec<PySelectiveQuery>,
) -> PyResult<Vec<StateEntries>> {
    let parsed_queries = queries
        .into_iter()
        .map(|(room_prefix, root_hash, structural_key, keys)| {
            let room_prefix: [u8; ROOM_PREFIX_LEN] = room_prefix.try_into().map_err(|_| {
                pyo3::exceptions::PyValueError::new_err(format!(
                    "room_prefix must be {ROOM_PREFIX_LEN} bytes"
                ))
            })?;
            let root_hash: StructuralHash = root_hash.try_into().map_err(|_| {
                pyo3::exceptions::PyValueError::new_err("root_structural_hash must be 32 bytes")
            })?;
            Ok((room_prefix, root_hash, structural_key, keys))
        })
        .collect::<PyResult<Vec<_>>>()?;

    py.detach(|| {
        let engine = state_db()?;
        let store = MtxdbStore { engine };

        hamt_store::lookup_state_hamts(&store, node_cache(), parsed_queries)
            .map_err(map_hamt_read_error)
    })
}

pub type PyRootRecord = (i64, Vec<u8>, Vec<u8>, String, Vec<u8>);

#[pyfunction]
pub fn increment_counters_batch(pairs: Vec<(Vec<u8>, i64)>) -> PyResult<Vec<i64>> {
    assert_writable()?;
    Python::attach(|py| {
        py.detach(|| {
            let _guard = RMW_LOCK.lock().map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!("lock poison: {e}"))
            })?;
            let engine = state_db()?;
            let room_id = kv_room_id();
            let mut results = Vec::with_capacity(pairs.len());
            let mut puts = Vec::with_capacity(pairs.len());

            for (key, delta) in pairs {
                let node_id = kv_node_id(&key);
                let current = match engine.get(&room_id, &node_id) {
                    Ok(Some(data)) => {
                        if key.starts_with(b"state_group_refcount:") {
                            REFCOUNT_EXISTING.fetch_add(1, Ordering::Relaxed);
                        }
                        if data.bytes.len() == 8 {
                            i64::from_be_bytes(data.bytes.as_ref().try_into().unwrap())
                        } else {
                            0
                        }
                    }
                    Ok(None) => {
                        if key.starts_with(b"state_group_refcount:") {
                            REFCOUNT_INITS.fetch_add(1, Ordering::Relaxed);
                        }
                        0
                    }
                    Err(e) => {
                        return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                            "mtxdb get error reading counter: {e}"
                        )))
                    }
                };
                let new_value = current + delta;
                results.push(new_value);
                puts.push((
                    node_id,
                    NodeData::new(bytes::Bytes::copy_from_slice(&new_value.to_be_bytes())),
                ));
            }

            if !puts.is_empty() {
                engine.put_many(&room_id, &puts).map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb put error: {e}"))
                })?;
            }

            Ok(results)
        })
    })
}

/// Batch-read HAMT nodes from the native mtxdb store using the same
/// `(room_prefix, structural_hash)` key encoding that `put_state_hamt_nodes`
/// uses.  Returns one `Option<Vec<u8>>` per requested hash (`None` for misses).
#[pyfunction]
pub fn get_state_hamt_nodes_batch(
    py: Python<'_>,
    room_prefix: Vec<u8>,
    hashes: Vec<Vec<u8>>,
) -> PyResult<Vec<Option<Vec<u8>>>> {
    // Keep reads on the same room-scoped collection as put_state_hamt_nodes.
    // The old reader truncated room_prefix directly while the writer derived
    // the collection ID, so every node written by the new path became
    // invisible to incremental state persistence.
    let room_id = room_id_from_prefix(&room_prefix);

    let node_ids: Vec<NodeId> = hashes
        .iter()
        .map(|h| {
            let mut node_id = [0u8; 16];
            let copy_len = std::cmp::min(h.len(), 16);
            node_id[..copy_len].copy_from_slice(&h[..copy_len]);
            node_id
        })
        .collect();

    py.detach(|| {
        let engine = state_db()?;
        // Refresh on a miss so HAMT nodes the writer appended after this
        // worker opened are visible to the read.
        let results = engine
            .get_read_committed(&room_id, &node_ids)
            .map_err(map_read_storage_error)?;
        Ok(results
            .into_iter()
            .map(|opt| opt.map(|d| d.bytes.to_vec()))
            .collect())
    })
}

#[pyfunction]
pub fn sync(py: Python<'_>) -> PyResult<()> {
    assert_writable()?;
    py.detach(|| {
        // Sync mtxdb pools before publishing the room index. A durable
        // index entry must never point at a root that was not yet synced.
        for (name, engine) in [("state", state_db()?), ("event-dag", event_dag_db()?)] {
            sync_one(name, &engine)?;
        }
        // Deferred adjacency appends are separate from the pool sync above.
        let adjacency_database = csr_writer()?;
        sync_adjacency_tails(adjacency_database.as_ref())?;
        room_index::sync()?;
        Ok(())
    })
}

/// Sync only the `state` pool (plus the room index, which is published
/// off state-group root writes -- see `room_index::sync`'s doc comment on
/// why an index entry must never be synced ahead of the root it points
/// at). Callers should prefer this (or `sync_event_dag`)
/// over the blanket `sync()`: a DURABLE write only needs its own pool
/// durable, not every other pool's currently-dirty shards along with it.
#[pyfunction]
pub fn sync_state(py: Python<'_>) -> PyResult<()> {
    assert_writable()?;
    py.detach(|| {
        let state = state_db()?;
        sync_one("state", &state)?;
        let adjacency_database = csr_writer()?;
        sync_adjacency_tails(adjacency_database.as_ref())?;
        room_index::sync()
    })
}

/// Sync only the `event_dag` pool (event_json bodies + locator buckets,
/// prev_event_edges).
#[pyfunction]
pub fn sync_event_dag(py: Python<'_>) -> PyResult<()> {
    assert_writable()?;
    let event_dag = event_dag_db()?;
    py.detach(|| {
        // Adjacency belongs to the event DAG: a caller asking for its
        // durability must not leave deferred edges behind.
        sync_adjacency_tails(csr_writer()?.as_ref())?;
        sync_one("event-dag", &event_dag)
    })
}

/// Flush deferred CSR adjacency tails without syncing any pool.
///
/// Interval mode appends adjacency without its own fsync and lets the flush
/// coalescer make it durable in the same window as the WAL, so adjacency no
/// longer costs one `sync_data()` per persisted event. `always` keeps the
/// per-append fsync, so this is a cheap no-op there (the dirty flag is clear).
#[pyfunction]
pub fn flush_adjacency_tails(py: Python<'_>) -> PyResult<()> {
    assert_writable()?;
    let adjacency_database = csr_writer()?;
    py.detach(|| sync_adjacency_tails(adjacency_database.as_ref()))
}

/// Force a durable index checkpoint in every pool and wait for it.
///
/// A clean stop must leave each pool's checkpoint at its current packs. Without
/// it, a pool whose delta log trails the pack tail is rescanned on the next
/// open, and an mtxdb that deletes the delta log on that path can destroy the
/// only durable version baseline for WAL groups it already reclaimed. Call this
/// after the group committer has stopped and the final sync has run.
#[pyfunction]
pub fn checkpoint_all(py: Python<'_>) -> PyResult<()> {
    assert_writable()?;
    py.detach(|| {
        let pools = [
            ("state", state_db()?),
            ("event-dag", event_dag_db()?),
            ("server-info", server_info_db()?),
        ];
        for (name, engine) in &pools {
            engine.force_index_checkpoint().map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "mtxdb checkpoint error for {name}: {e}"
                ))
            })?;
        }
        for (_, engine) in &pools {
            engine.wait_for_checkpoint();
        }
        Ok(())
    })
}

/// Start the WAL group committer for the writable pools.
///
/// The pools share a coordinator in WAL mode; starting it on each pool is
/// intentional because the same code also supports the legacy per-pool WAL
/// layout. `PackfileStorage` treats a repeated start on a shared coordinator
/// as a no-op.
#[pyfunction]
pub fn start_background_commit(py: Python<'_>, interval_ms: u64, max_pending: u64) -> PyResult<()> {
    assert_writable()?;
    py.detach(|| {
        let config = GroupCommitConfig {
            interval: Duration::from_millis(interval_ms),
            max_pending,
        };
        for (name, engine) in [("state", state_db()?), ("event-dag", event_dag_db()?)] {
            engine.start_background_commit(config).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "mtxdb start background commit error for {name}: {e}"
                ))
            })?;
        }
        Ok(())
    })
}

/// Stop the WAL group committer and durably flush its final pending group.
#[pyfunction]
pub fn stop_background_commit(py: Python<'_>) -> PyResult<()> {
    assert_writable()?;
    py.detach(|| {
        for (name, engine) in [("state", state_db()?), ("event-dag", event_dag_db()?)] {
            engine.stop_background_commit().map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "mtxdb stop background commit error for {name}: {e}"
                ))
            })?;
        }
        Ok(())
    })
}

/// Return a terminal background-committer failure without consuming it.
///
/// The Python coalescer uses this non-blocking probe to keep its dirty flags
/// set and schedule the existing retry path after a journal I/O failure.
#[pyfunction]
pub fn background_commit_error(py: Python<'_>) -> PyResult<Option<String>> {
    assert_writable()?;
    py.detach(|| {
        for engine in [state_db()?, event_dag_db()?] {
            if let Some(journal) = engine.journal() {
                if let Some(message) = journal.background_failure_message() {
                    return Ok(Some(message));
                }
            }
        }
        Ok(None)
    })
}

/// Request durability through the current published boundary of every pool.
///
/// The fixed two-entry result keeps the state/event-DAG mapping stable even
/// when a legacy per-pool WAL layout is used. A zero entry means that pool
/// has no journal and needs no wait.
#[pyfunction]
pub fn request_durable(py: Python<'_>) -> PyResult<Vec<u64>> {
    assert_writable()?;
    py.detach(|| {
        // Deferred adjacency tails need no ordering against the WAL: every
        // edge write is also journaled in the edge log, which commits with
        // the WAL, and `recover_edge_log` rebuilds any rows a crash lost.
        let mut targets = Vec::with_capacity(2);
        for engine in [state_db()?, event_dag_db()?] {
            let target = engine
                .journal()
                .map(|journal| {
                    let target = journal.capture_sync_target();
                    let _ = journal.request_durable(target);
                    target
                })
                .unwrap_or(0);
            targets.push(target);
        }
        Ok(targets)
    })
}

/// Wait until the targets returned by `request_durable` are durable.
#[pyfunction]
pub fn wait_durable(py: Python<'_>, targets: Vec<u64>) -> PyResult<()> {
    assert_writable()?;
    if targets.len() != 2 {
        return Err(pyo3::exceptions::PyValueError::new_err(
            "mtxdb wait_durable expects two pool targets",
        ));
    }
    py.detach(|| {
        for (name, target, engine) in [
            ("state", targets[0], state_db()?),
            ("event-dag", targets[1], event_dag_db()?),
        ] {
            if target == 0 {
                continue;
            }
            let token = engine.request_durable(target).ok_or_else(|| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "mtxdb durable target for {name} has no journal"
                ))
            })?;
            engine.wait_durable(token).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "mtxdb wait durable error for {name}: {e}"
                ))
            })?;
        }
        Ok(())
    })
}

/// Flush deferred CSR adjacency tails.
///
/// `adjacency_put(durable=false)` leaves its appended rows in the page cache,
/// so every explicit sync/durable close must flush them before it claims the
/// event store is durable.
fn sync_adjacency_tails(database: &Database) -> PyResult<()> {
    flush_adjacency_tails_io(database)
        .map_err(|error| pyo3::exceptions::PyRuntimeError::new_err(error.to_string()))
}

/// The tail flush itself, with no Python error type, so callers that hold no
/// interpreter (the purge path, the coalescer's worker) can run it.
pub(crate) fn flush_adjacency_tails_io(database: &Database) -> std::io::Result<()> {
    // One flush at a time, held from the dirty check through the result: a
    // second caller must wait for the active flush to finish, not see the flag
    // already cleared and return before the tails are durable.
    let _flush = ADJACENCY_FLUSH
        .lock()
        .map_err(|_| std::io::Error::other("adjacency flush lock poisoned"))?;
    if !ADJACENCY_TAIL_DIRTY.swap(false, Ordering::SeqCst) {
        return Ok(());
    }
    if let Err(error) = sync_all_tails(database) {
        // Leave the flag set so the next sync retries the flush.
        ADJACENCY_TAIL_DIRTY.store(true, Ordering::SeqCst);
        return Err(std::io::Error::other(format!(
            "mtxdb adjacency tail sync error: {error}"
        )));
    }
    // The tails are durable, so the edge log entries they cover can go.
    if let Err(error) = CsrAdjacency::checkpoint_edge_log(database, &EdgeLog::new()) {
        ADJACENCY_TAIL_DIRTY.store(true, Ordering::SeqCst);
        return Err(std::io::Error::other(format!(
            "mtxdb edge log checkpoint error: {error}"
        )));
    }
    ADJACENCY_TAIL_FLUSHES.fetch_add(1, Ordering::Relaxed);
    Ok(())
}

fn sync_one(name: &str, engine: &PackfileStorage) -> PyResult<()> {
    engine.sync().map_err(|e| {
        pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb sync error for {name} pool: {e}"))
    })
}

// ---------------------------------------------------------------------------
// Runtime stats
// ---------------------------------------------------------------------------

use pyo3::types::PyDict;

/// One operation's latency as `{calls, total_us, max_us, buckets}`. The bucket
/// upper bounds are `<50us`, `<100us`, `<250us`, `<1ms`, `<10ms` and `>=10ms`,
/// counted non-cumulatively; they are mtxdb's `OperationLatency` buckets.
fn latency_to_dict<'py>(
    py: Python<'py>,
    latency: &mtxdb::OperationLatency,
) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new(py);
    d.set_item("calls", latency.calls)?;
    d.set_item("total_us", latency.total.as_micros() as u64)?;
    d.set_item("max_us", latency.max.as_micros() as u64)?;
    d.set_item("buckets", latency.buckets.to_vec())?;
    Ok(d)
}

fn durability_to_dict<'py>(
    py: Python<'py>,
    stats: &mtxdb::DurabilityStats,
) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new(py);
    d.set_item("durable_requests", stats.durable_requests)?;
    d.set_item(
        "durable_waits_already_durable",
        stats.durable_waits_already_durable,
    )?;
    let w = PyDict::new(py);
    w.set_item("calls", stats.durable_wait.calls)?;
    w.set_item("total_us", stats.durable_wait.total.as_micros() as u64)?;
    w.set_item("max_us", stats.durable_wait.max.as_micros() as u64)?;
    w.set_item("buckets", stats.durable_wait.buckets.to_vec())?;
    d.set_item("durable_wait", w)?;
    d.set_item("sync_requests", stats.sync_requests)?;
    d.set_item("sync_waiters", stats.sync_waiters)?;
    d.set_item("sync_coalesced", stats.sync_coalesced)?;
    d.set_item("commits", stats.commits)?;
    d.set_item("commit_records", stats.commit_records)?;
    d.set_item("max_commit_records", stats.max_commit_records)?;
    d.set_item("records_per_commit", stats.records_per_commit())?;
    Ok(d)
}

fn pool_disk_bytes(store: &PackfileStorage) -> u64 {
    store
        .shard_summaries()
        .iter()
        .map(|summary| summary.file_bytes)
        .sum()
}

type PoolStatsSnapshot = (
    &'static str,
    mtxdb::packfile::storage::RuntimeStats,
    mtxdb::packfile::storage::SyncDiagnosticsSnapshot,
    bool,
    u64,
);

fn stats_to_dict(
    py: Python<'_>,
    name: &str,
    s: &mtxdb::packfile::storage::RuntimeStats,
    sync_diagnostics: &mtxdb::packfile::storage::SyncDiagnosticsSnapshot,
    read_journal_publish_signal_active: bool,
    disk_bytes: u64,
) -> PyResult<Py<PyDict>> {
    let d = PyDict::new(py);
    d.set_item("pool", name)?;
    d.set_item(
        "read_journal_publish_signal_active",
        read_journal_publish_signal_active,
    )?;
    d.set_item("disk_bytes", disk_bytes)?;
    d.set_item("open_count", s.open_count)?;
    d.set_item("get_calls", s.get_calls)?;
    d.set_item("get_misses", s.get_misses)?;
    d.set_item("get_many_calls", s.get_many_calls)?;
    d.set_item("get_many_records", s.get_many_records)?;
    d.set_item("get_many_misses", s.get_many_misses)?;
    d.set_item("miss_refreshes", s.miss_refreshes)?;
    d.set_item("miss_refresh_skips", s.miss_refresh_skips)?;
    d.set_item("miss_refresh_recovered", s.miss_refresh_recovered)?;
    d.set_item("miss_refresh_retry_ids", s.miss_refresh_retry_ids)?;
    d.set_item("index_candidates", s.index_candidates)?;
    d.set_item("candidate_reads", s.candidate_reads)?;
    d.set_item("candidate_hash_mismatches", s.candidate_hash_mismatches)?;
    d.set_item("candidate_frame_bytes", s.candidate_frame_bytes)?;
    d.set_item("put_calls", s.put_calls)?;
    d.set_item("put_bytes", s.put_bytes)?;
    d.set_item("put_many_calls", s.put_many_calls)?;
    d.set_item("put_many_records", s.put_many_records)?;
    d.set_item("put_many_bytes", s.put_many_bytes)?;
    d.set_item("put_many_fast_path_calls", s.put_many_fast_path_calls)?;
    d.set_item("put_many_clone_path_calls", s.put_many_clone_path_calls)?;
    d.set_item("index_clone_time_us", s.index_clone_time.as_micros() as u64)?;
    d.set_item("index_grow_count", s.index_grow_count)?;
    d.set_item("index_rebuild_count", s.index_rebuild_count)?;
    d.set_item("sync_calls", s.sync_calls)?;
    d.set_item("durability", durability_to_dict(py, &s.durability)?)?;
    // Opt-in per-operation wall time (needs stats enabled): calls, total, max
    // and a fixed bucket histogram, so tails are visible and not just means.
    d.set_item("get_latency", latency_to_dict(py, &s.get_latency)?)?;
    d.set_item(
        "get_many_latency",
        latency_to_dict(py, &s.get_many_latency)?,
    )?;
    d.set_item(
        "get_many_with_refresh_latency",
        latency_to_dict(py, &s.get_many_with_refresh_latency)?,
    )?;
    d.set_item("put_latency", latency_to_dict(py, &s.put_latency)?)?;
    d.set_item(
        "put_many_latency",
        latency_to_dict(py, &s.put_many_latency)?,
    )?;
    d.set_item("checkpoint_writes", s.checkpoint_writes)?;
    d.set_item("checkpoint_skips", s.checkpoint_skips)?;
    d.set_item("delta_appends", s.delta_appends)?;
    d.set_item("read_reloads", s.read_reloads)?;
    d.set_item("read_reload_failures", s.read_reload_failures)?;
    d.set_item("read_refreshes", s.read_refreshes)?;
    d.set_item("read_refresh_bytes", s.read_refresh_bytes)?;
    d.set_item("read_refresh_sleeps", s.read_refresh_sleeps)?;
    d.set_item("read_refresh_sleep_micros", s.read_refresh_sleep_micros)?;
    d.set_item("delta_invalidations", s.delta_invalidations)?;
    d.set_item("cache_hits", s.cache.hits)?;
    d.set_item("cache_misses", s.cache.misses)?;
    d.set_item("cache_hit_rate", s.cache.hit_rate)?;
    d.set_item("repack_count", s.repack.repack_count)?;
    d.set_item("repack_kept", s.repack.kept_total)?;
    d.set_item("repack_dropped", s.repack.dropped_total)?;
    d.set_item("index_bytes", s.index_bytes)?;
    d.set_item("collection_count", s.collection_count)?;
    d.set_item("shard_count", s.shards.len())?;
    if name == "state" {
        d.set_item("refcount_inits", REFCOUNT_INITS.load(Ordering::Relaxed))?;
        d.set_item(
            "refcount_existing",
            REFCOUNT_EXISTING.load(Ordering::Relaxed),
        )?;
    }
    let mut shard_writes: u64 = 0;
    let mut shard_bytes: u64 = 0;
    let mut shard_syncs: u64 = 0;
    for (_, ss) in &s.shards {
        shard_writes += ss.write_count;
        shard_bytes += ss.bytes_written;
        shard_syncs += ss.sync_count;
    }
    d.set_item("shard_write_count", shard_writes)?;
    d.set_item("shard_bytes_written", shard_bytes)?;
    d.set_item("shard_sync_count", shard_syncs)?;
    if let Some(ref ot) = s.last_open_timings {
        let od = PyDict::new(py);
        od.set_item("shard_open_us", ot.shard_open.as_micros() as u64)?;
        od.set_item("shard_discovery_us", ot.shard_discovery.as_micros() as u64)?;
        od.set_item("writer_lock_us", ot.writer_lock.as_micros() as u64)?;
        od.set_item(
            "packfile_recovery_us",
            ot.packfile_recovery.as_micros() as u64,
        )?;
        od.set_item("packfile_recovery_calls", ot.packfile_recovery_calls)?;
        od.set_item("packfile_open_us", ot.packfile_open.as_micros() as u64)?;
        od.set_item("packfile_open_calls", ot.packfile_open_calls)?;
        od.set_item(
            "metadata_restore_us",
            ot.metadata_restore.as_micros() as u64,
        )?;
        od.set_item(
            "pool_meta_restore_us",
            ot.pool_meta_restore.as_micros() as u64,
        )?;
        od.set_item(
            "persisted_stats_restore_us",
            ot.persisted_stats_restore.as_micros() as u64,
        )?;
        od.set_item(
            "pool_meta_persist_us",
            ot.pool_meta_persist.as_micros() as u64,
        )?;
        od.set_item(
            "metadata_unattributed_us",
            ot.metadata_unattributed.as_micros() as u64,
        )?;
        od.set_item(
            "shard_open_unattributed_us",
            ot.shard_open_unattributed.as_micros() as u64,
        )?;
        od.set_item("metadata_load_us", ot.metadata_load.as_micros() as u64)?;
        od.set_item(
            "checkpoint_decode_us",
            ot.checkpoint_decode.as_micros() as u64,
        )?;
        od.set_item("fingerprint_us", ot.fingerprint.as_micros() as u64)?;
        od.set_item(
            "index_materialization_us",
            ot.index_materialization.as_micros() as u64,
        )?;
        od.set_item("delta_replay_us", ot.delta_replay.as_micros() as u64)?;
        od.set_item("full_scan_us", ot.full_scan.as_micros() as u64)?;
        od.set_item("total_us", ot.total.as_micros() as u64)?;
        d.set_item("last_open_timings", od)?;
    }
    if let Some(ref st) = s.last_sync_timings {
        let sd = PyDict::new(py);
        sd.set_item("pack_flush_us", st.pack_flush.as_micros() as u64)?;
        sd.set_item("pack_fsync_us", st.pack_fsync.as_micros() as u64)?;
        sd.set_item("sidecar_us", st.sidecar.as_micros() as u64)?;
        sd.set_item("delta_log_us", st.delta_log.as_micros() as u64)?;
        sd.set_item("checkpoint_us", st.checkpoint.as_micros() as u64)?;
        sd.set_item("wal_us", st.wal.as_micros() as u64)?;
        sd.set_item(
            "journal_lock_wait_us",
            st.journal_lock_wait.as_micros() as u64,
        )?;
        sd.set_item("journal_fsync_us", st.journal_fsync.as_micros() as u64)?;
        sd.set_item("journal_sync_calls", st.journal_sync_calls)?;
        sd.set_item("journal_records", st.journal_records)?;
        sd.set_item("journal_waiters", st.journal_waiters)?;
        sd.set_item("journal_coalesced", st.journal_coalesced)?;
        sd.set_item("journal_in_flight", st.journal_in_flight)?;
        sd.set_item("dirty_lock_wait_us", st.dirty_lock_wait.as_micros() as u64)?;
        sd.set_item(
            "pending_publish_age_us",
            st.pending_publish_age.as_micros() as u64,
        )?;
        sd.set_item("total_us", st.total.as_micros() as u64)?;
        d.set_item("last_sync_timings", sd)?;
    }
    let st = s.sync_totals;
    let sd = PyDict::new(py);
    sd.set_item("calls", st.calls)?;
    sd.set_item("pack_flush_us", st.pack_flush.as_micros() as u64)?;
    sd.set_item("pack_fsync_us", st.pack_fsync.as_micros() as u64)?;
    sd.set_item("sidecar_us", st.sidecar.as_micros() as u64)?;
    sd.set_item("delta_log_us", st.delta_log.as_micros() as u64)?;
    sd.set_item("checkpoint_us", st.checkpoint.as_micros() as u64)?;
    sd.set_item("wal_us", st.wal.as_micros() as u64)?;
    sd.set_item(
        "journal_lock_wait_us",
        st.journal_lock_wait.as_micros() as u64,
    )?;
    sd.set_item("journal_fsync_us", st.journal_fsync.as_micros() as u64)?;
    sd.set_item("journal_sync_calls", st.journal_sync_calls)?;
    sd.set_item("journal_records", st.journal_records)?;
    sd.set_item("journal_waiters", st.journal_waiters)?;
    sd.set_item("journal_coalesced", st.journal_coalesced)?;
    sd.set_item("dirty_lock_wait_us", st.dirty_lock_wait.as_micros() as u64)?;
    sd.set_item(
        "pending_publish_age_us",
        st.pending_publish_age.as_micros() as u64,
    )?;
    sd.set_item(
        "max_journal_lock_wait_us",
        st.max_journal_lock_wait.as_micros() as u64,
    )?;
    sd.set_item(
        "max_journal_fsync_us",
        st.max_journal_fsync.as_micros() as u64,
    )?;
    sd.set_item("total_us", st.total.as_micros() as u64)?;
    d.set_item("sync_totals", sd)?;
    let diagnostics = PyDict::new(py);
    diagnostics.set_item(
        "peak_journal_in_flight",
        sync_diagnostics.peak_journal_in_flight,
    )?;
    d.set_item("sync_diagnostics", diagnostics)?;
    Ok(d.unbind())
}

/// Return a dict-of-dicts with runtime stats for all three pools.
///
/// Read counters are only meaningful after `set_stats_enabled(true)` was
/// called; write/batch/sync counters are always-on.
#[pyfunction]
pub fn stats(py: Python<'_>) -> PyResult<Py<PyDict>> {
    stats_impl(py, false)
}

/// Return runtime stats and take/reset per-interval diagnostics for each pool.
#[pyfunction]
pub fn stats_snapshot(py: Python<'_>) -> PyResult<Py<PyDict>> {
    stats_impl(py, true)
}

/// Report, per pool, whether the read-only handle mapped the writer's
/// cross-process publish signal -- i.e. strict cross-process freshness is
/// active for reads, not the stat-based fallback.
///
/// `false` is correct but not strict: a worker opened before the writer, or a
/// non-WAL snapshot handle, keeps the stat path. Deployment proof for the
/// SQL-read-removal gate must show `true` on every read-only process role.
#[pyfunction]
pub fn publish_signal_active(py: Python<'_>) -> PyResult<Py<PyDict>> {
    let (state, event_dag) = py.detach(|| -> PyResult<(bool, bool)> {
        let pools = pools()?;
        Ok((
            pools.state.read_journal_publish_signal_active(),
            pools.event_dag.read_journal_publish_signal_active(),
        ))
    })?;
    let out = PyDict::new(py);
    out.set_item("state", state)?;
    out.set_item("event_dag", event_dag)?;
    Ok(out.unbind())
}

/// Return runtime-stat dictionaries keyed by state, event_dag, and server_info.
///
/// When `take_diagnostics` is true, take and reset per-interval sync diagnostics;
/// otherwise, leave them intact. Return a Python RuntimeError if mtxdb is not open,
/// and propagate errors from constructing the Python dictionaries.
fn stats_impl(py: Python<'_>, take_diagnostics: bool) -> PyResult<Py<PyDict>> {
    let snapshots = py.detach(|| -> Result<Vec<PoolStatsSnapshot>, pyo3::PyErr> {
        let pools = pools()?;
        let state_stats = pools.state.stats();
        let state_diagnostics = if take_diagnostics {
            pools.state.take_sync_diagnostics()
        } else {
            state_stats.sync_diagnostics.clone()
        };
        let state_publish_signal = pools.state.read_journal_publish_signal_active();
        let state_disk_bytes = pool_disk_bytes(&pools.state);
        let event_dag_stats = pools.event_dag.stats();
        let event_dag_disk_bytes = pool_disk_bytes(&pools.event_dag);
        let server_info_stats = pools.server_info.stats();
        let server_info_disk_bytes = pool_disk_bytes(&pools.server_info);
        Ok(vec![
            (
                "state",
                state_stats.clone(),
                state_diagnostics,
                state_publish_signal,
                state_disk_bytes,
            ),
            (
                "event_dag",
                event_dag_stats.clone(),
                if take_diagnostics {
                    pools.event_dag.take_sync_diagnostics()
                } else {
                    event_dag_stats.sync_diagnostics.clone()
                },
                pools.event_dag.read_journal_publish_signal_active(),
                event_dag_disk_bytes,
            ),
            (
                "server_info",
                server_info_stats.clone(),
                if take_diagnostics {
                    pools.server_info.take_sync_diagnostics()
                } else {
                    server_info_stats.sync_diagnostics.clone()
                },
                pools.server_info.read_journal_publish_signal_active(),
                server_info_disk_bytes,
            ),
        ])
    })?;
    let out = PyDict::new(py);
    // The shared WAL belongs to the database root, rather than to any one
    // pool. Report its current on-disk length once at the top level.
    let wal_bytes = OPENED_ROOT
        .lock()
        .ok()
        .and_then(|root| root.as_ref().cloned())
        .and_then(|root| DatabaseLayout::open(root).ok())
        .and_then(|layout| std::fs::metadata(layout.shared_wal_path()).ok())
        .map(|metadata| metadata.len());
    if let Some(wal_bytes) = wal_bytes {
        out.set_item("wal_bytes", wal_bytes)?;
    }
    out.set_item(
        "adjacency_tail_flushes",
        ADJACENCY_TAIL_FLUSHES.load(Ordering::Relaxed),
    )?;
    let csr = mtxdb::csr::store::read_stats();
    let csr_read = PyDict::new(py);
    csr_read.set_item("read_lock_waits", csr.read_lock_waits)?;
    csr_read.set_item("read_lock_wait_nanos", csr.read_lock_wait_nanos)?;
    csr_read.set_item("tail_reads", csr.tail_reads)?;
    csr_read.set_item("tail_full_decodes", csr.tail_full_decodes)?;
    csr_read.set_item("tail_decoded_bytes", csr.tail_decoded_bytes)?;
    csr_read.set_item("tail_decode_nanos", csr.tail_decode_nanos)?;
    csr_read.set_item("segment_listings", csr.segment_listings)?;
    csr_read.set_item("segment_listing_nanos", csr.segment_listing_nanos)?;
    out.set_item("csr_read", csr_read)?;
    for (name, s, diagnostics, publish_signal_active, disk_bytes) in &snapshots {
        out.set_item(
            *name,
            stats_to_dict(
                py,
                name,
                s,
                diagnostics,
                *publish_signal_active,
                *disk_bytes,
            )?,
        )?;
    }
    Ok(out.unbind())
}

/// Zero all runtime counters (except open_count and persisted pool stats).
#[pyfunction]
pub fn reset_stats(py: Python<'_>) -> PyResult<()> {
    py.detach(|| {
        let pools = pools()?;
        pools.state.reset_stats();
        pools.event_dag.reset_stats();
        pools.server_info.reset_stats();
        REFCOUNT_INITS.store(0, Ordering::Relaxed);
        REFCOUNT_EXISTING.store(0, Ordering::Relaxed);
        Ok(())
    })
}

/// Enable or disable logical read-path counters (get/get_many).
/// Write/batch/sync counters are always-on.
#[pyfunction]
pub fn set_stats_enabled(py: Python<'_>, enabled: bool) -> PyResult<()> {
    py.detach(|| {
        let pools = pools()?;
        pools.state.set_stats_enabled(enabled);
        pools.event_dag.set_stats_enabled(enabled);
        pools.server_info.set_stats_enabled(enabled);
        Ok(())
    })
}

/// Bound how often a structurally-needed full checkpoint rewrite (the delta
/// log being invalidated) may run, across all pools. Both budgets are
/// unlimited at zero and the pair is disabled when both are zero (the
/// default). A deferred rewrite is write-neutral: packfiles are still synced
/// first, so only the index acceleration file stays stale, costing the next
/// open a rescan. See `mtxdb`'s `set_checkpoint_rewrite_budget` and the
/// `checkpoint_skips` stat.
#[pyfunction]
pub fn set_checkpoint_rewrite_budget(
    py: Python<'_>,
    min_interval_secs: f64,
    max_bytes: u64,
) -> PyResult<()> {
    let interval = std::time::Duration::try_from_secs_f64(min_interval_secs)
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(format!("invalid interval: {e}")))?;
    py.detach(|| {
        let pools = pools()?;
        for store in [&pools.state, &pools.event_dag] {
            store.set_checkpoint_rewrite_budget(interval, max_bytes);
        }
        Ok(())
    })
}

/// Repack every collection in every pool, retaining every indexed record.
///
/// This is exposed for test diagnostics: it removes physical garbage and
/// rewrites live indexes without applying application-level reachability rules.
#[pyfunction]
pub fn repack(py: Python<'_>) -> PyResult<Py<PyDict>> {
    let summaries = py.detach(|| -> PyResult<Vec<(&'static str, usize, usize, usize)>> {
        let Ok(pools) = pools() else {
            return Ok(Vec::new());
        };
        assert_writable()?;

        let mut out = Vec::new();
        for (name, store) in [("state", &pools.state), ("event_dag", &pools.event_dag)] {
            let collection_ids = store.collection_ids();
            let results = store
                .repack_collections_reachable(&collection_ids, |_hash, _data| Vec::new())
                .map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!(
                        "mtxdb repack error for {name} pool: {e}"
                    ))
                })?;
            let kept = results.iter().map(|(_, kept, _)| *kept).sum();
            let dropped = results.iter().map(|(_, _, dropped)| *dropped).sum();
            out.push((name, results.len(), kept, dropped));
        }
        Ok(out)
    })?;

    let out = PyDict::new(py);
    for (name, collections, kept, dropped) in summaries {
        let pool = PyDict::new(py);
        pool.set_item("collections", collections)?;
        pool.set_item("kept", kept)?;
        pool.set_item("dropped", dropped)?;
        out.set_item(name, pool)?;
    }
    Ok(out.unbind())
}

pub fn register_module(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("StaleReadError", StaleReadError::type_object(m.py()))?;
    m.add_function(wrap_pyfunction!(open_client, m)?)?;
    m.add_function(wrap_pyfunction!(open_client_read_only, m)?)?;
    m.add_function(wrap_pyfunction!(close_client, m)?)?;
    m.add_function(wrap_pyfunction!(put_state_hamt_nodes, m)?)?;
    m.add_function(wrap_pyfunction!(get_state_hamt_nodes_batch, m)?)?;
    m.add_function(wrap_pyfunction!(get_or_create_short_ids, m)?)?;
    m.add_function(wrap_pyfunction!(resolve_event_ids_to_short_ids, m)?)?;
    m.add_function(wrap_pyfunction!(resolve_short_ids_to_event_ids, m)?)?;
    m.add_function(wrap_pyfunction!(auth_chain_edges_get, m)?)?;
    m.add_function(wrap_pyfunction!(auth_chain_edges_put, m)?)?;
    m.add_function(wrap_pyfunction!(auth_chain_children_get, m)?)?;
    m.add_function(wrap_pyfunction!(auth_chain_children_append, m)?)?;
    m.add_function(wrap_pyfunction!(auth_chain_purge_room, m)?)?;
    m.add_function(wrap_pyfunction!(format_marker_get, m)?)?;
    m.add_function(wrap_pyfunction!(format_marker_put, m)?)?;
    m.add_function(wrap_pyfunction!(batch_get, m)?)?;
    m.add_function(wrap_pyfunction!(batch_put, m)?)?;
    m.add_function(wrap_pyfunction!(batch_delete, m)?)?;
    m.add_function(wrap_pyfunction!(event_json_put, m)?)?;
    m.add_function(wrap_pyfunction!(event_json_body_put, m)?)?;
    m.add_function(wrap_pyfunction!(event_json_body_get, m)?)?;
    m.add_function(wrap_pyfunction!(event_locator_put, m)?)?;
    m.add_function(wrap_pyfunction!(event_status_get, m)?)?;
    m.add_function(wrap_pyfunction!(event_status_patch, m)?)?;
    m.add_function(wrap_pyfunction!(event_json_get, m)?)?;
    m.add_function(wrap_pyfunction!(event_json_delete, m)?)?;
    m.add_function(wrap_pyfunction!(event_json_purge_room, m)?)?;
    m.add_function(wrap_pyfunction!(materialize_state_hamt, m)?)?;
    m.add_function(wrap_pyfunction!(materialize_state_hamts, m)?)?;
    m.add_function(wrap_pyfunction!(lookup_state_hamts, m)?)?;
    m.add_function(wrap_pyfunction!(put_state_hamt_roots, m)?)?;
    m.add_function(wrap_pyfunction!(get_state_hamt_roots_for_room, m)?)?;
    m.add_function(wrap_pyfunction!(get_state_hamt_roots_by_state_group_id, m)?)?;
    m.add_function(wrap_pyfunction!(get_state_hamt_roots_bulk, m)?)?;
    m.add_function(wrap_pyfunction!(
        refresh_state_hamt_collections_for_groups,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(delete_state_hamt_roots_for_room, m)?)?;
    m.add_function(wrap_pyfunction!(put_room_index, m)?)?;
    m.add_function(wrap_pyfunction!(get_room_index, m)?)?;
    m.add_function(wrap_pyfunction!(increment_counters_batch, m)?)?;
    m.add_function(wrap_pyfunction!(repoint_event_state_group, m)?)?;
    m.add_function(wrap_pyfunction!(sync, m)?)?;
    m.add_function(wrap_pyfunction!(sync_state, m)?)?;
    m.add_function(wrap_pyfunction!(sync_event_dag, m)?)?;
    m.add_function(wrap_pyfunction!(flush_adjacency_tails, m)?)?;
    m.add_function(wrap_pyfunction!(begin_transaction, m)?)?;
    m.add_function(wrap_pyfunction!(recheck_collection_version, m)?)?;
    m.add_function(wrap_pyfunction!(txn_commit_phases, m)?)?;
    m.add_class::<PyMtxdbTransaction>()?;
    m.add_function(wrap_pyfunction!(start_background_commit, m)?)?;
    m.add_function(wrap_pyfunction!(stop_background_commit, m)?)?;
    m.add_function(wrap_pyfunction!(checkpoint_all, m)?)?;
    m.add_function(wrap_pyfunction!(background_commit_error, m)?)?;
    m.add_function(wrap_pyfunction!(request_durable, m)?)?;
    m.add_function(wrap_pyfunction!(wait_durable, m)?)?;
    m.add_function(wrap_pyfunction!(stats, m)?)?;
    m.add_function(wrap_pyfunction!(stats_snapshot, m)?)?;
    m.add_function(wrap_pyfunction!(publish_signal_active, m)?)?;
    m.add_function(wrap_pyfunction!(reset_stats, m)?)?;
    m.add_function(wrap_pyfunction!(set_stats_enabled, m)?)?;
    m.add_function(wrap_pyfunction!(set_checkpoint_rewrite_budget, m)?)?;
    m.add_function(wrap_pyfunction!(repack, m)?)?;

    Ok(())
}

#[cfg(test)]
pub(crate) mod auth_chain_closure_tests {
    //! `DBS` is a process-global `OnceCell` (see `open_client`): only the
    //! first call in this test binary actually opens a store, and every
    //! test after that silently reuses it. Isolation between tests
    //! therefore comes from each test using its own unique namespace/room
    //! id, not from separate storage -- exactly the same assumption the
    //! feature makes in production (one mtxdb file, many rooms).
    use std::sync::Once;

    use super::*;

    static INIT: Once = Once::new();

    pub(crate) fn ensure_open() {
        INIT.call_once(|| {
            // This crate is normally loaded as a cdylib into an
            // already-running CPython process; a standalone `cargo test`
            // binary has no interpreter of its own yet.
            pyo3::Python::initialize();
            let dir = tempfile::tempdir().expect("tempdir");
            // Leak the TempDir so it isn't cleaned up while DBS still
            // holds paths into it for the rest of the test binary's life.
            let path = dir.keep();
            pyo3::Python::attach(|py| {
                open_client(py, path.to_string_lossy().into_owned())
                    .expect("open_client should succeed");
            });
        });
    }

    #[test]
    fn point_reads_use_the_random_advised_mapping() {
        ensure_open();
        for (name, store) in [
            ("state", state_db().expect("state pool")),
            ("event-dag", event_dag_db().expect("event dag pool")),
        ] {
            assert!(
                store.read_plan_policy().point_random_mmap,
                "{name} point reads must use the separate MADV_RANDOM mapping"
            );
        }
    }

    #[test]
    fn edge_collection_derivation_is_tag_separated_from_state() {
        // Edges share the State pool now. The guarantee is domain separation
        // by member tag, not a lucky digest: for one fixed room, each family
        // must derive from exactly its own tag and differ from the others.
        let room = "!edge-domain-separation:example.org";
        let group = group_full_logical_id(room.as_bytes());
        let state = member_collection_id(*b"STAT", &group);
        let auth = member_collection_id(*b"AUTH", &group);

        assert_eq!(state, state_hamt_room_id(room));
        assert_eq!(auth, auth_chain_closure_room_id(room));

        assert_ne!(auth, state, "AUTH must not reuse the STAT tag");
    }

    fn test_root_value(room_id: &str, root_byte: u8, lattice_byte: u8) -> Vec<u8> {
        let room_prefix = room_id.as_bytes();
        let mut value = Vec::with_capacity(7 + room_prefix.len() + 2 + room_id.len() + 32 + 2048);
        value.extend_from_slice(b"MTHR");
        value.push(1);
        value.extend_from_slice(&(room_prefix.len() as u16).to_be_bytes());
        value.extend_from_slice(room_prefix);
        value.extend_from_slice(&(room_id.len() as u16).to_be_bytes());
        value.extend_from_slice(room_id.as_bytes());
        value.extend(std::iter::repeat_n(root_byte, 32));
        value.extend(std::iter::repeat_n(lattice_byte, 2048));
        value
    }

    fn test_put_root(room_id: &str, state_group: i64, value: Vec<u8>) {
        pyo3::Python::attach(|py| {
            put_state_hamt_roots(py, room_id.as_bytes().to_vec(), vec![(state_group, value)])
                .expect("test root write");
        });
    }

    fn test_root_id(value: &[u8]) -> [u8; 32] {
        state_group_id_from_root_value(value).expect("valid test root")
    }

    #[test]
    fn root_batch_rejects_forced_derived_node_id_collision() {
        let node_id = [0x42; 16];
        let error = deduplicate_root_node_pairs(vec![
            (node_id, NodeData::from_slice(b"first")),
            (node_id, NodeData::from_slice(b"second")),
        ])
        .expect_err("same derived node id with different values must fail");
        assert!(error.contains("duplicate derived HAMT node ID"));
    }

    #[test]
    fn state_root_batch_rejects_conflicting_duplicate_operational_ids() {
        ensure_open();
        let room = "!root-duplicate-operational:example.org";
        let a = test_root_value(room, 1, 1);
        let b = test_root_value(room, 2, 2);
        let error = pyo3::Python::attach(|py| {
            put_state_hamt_roots(py, room.as_bytes().to_vec(), vec![(7, a), (7, b)])
                .expect_err("duplicate operational ids must be rejected")
        });
        assert!(error.to_string().contains("duplicate state_group"));
    }

    #[test]
    fn state_root_batch_rejects_conflicting_duplicate_semantic_ids() {
        ensure_open();
        let room = "!root-duplicate-semantic:example.org";
        // Same lattice means the same LtHash StateGroupId; different root
        // bytes must not silently replace one another in the semantic index.
        let a = test_root_value(room, 1, 9);
        let b = test_root_value(room, 2, 9);
        let error = pyo3::Python::attach(|py| {
            put_state_hamt_roots(py, room.as_bytes().to_vec(), vec![(7, a), (8, b)])
                .expect_err("duplicate semantic ids must be rejected")
        });
        assert!(error.to_string().contains("duplicate StateGroupId"));
    }

    #[test]
    fn state_root_batch_deduplicates_identical_writes() {
        ensure_open();
        let room = "!root-duplicate-identical:example.org";
        let value = test_root_value(room, 3, 4);
        let id = test_root_id(&value);
        pyo3::Python::attach(|py| {
            put_state_hamt_roots(
                py,
                room.as_bytes().to_vec(),
                vec![(9, value.clone()), (9, value.clone())],
            )
            .expect("identical duplicate writes are safe");
            let roots = get_state_hamt_roots_by_state_group_id(
                py,
                room.as_bytes().to_vec(),
                vec![id.to_vec()],
            )
            .expect("semantic lookup");
            assert_eq!(roots, vec![Some(value)]);
        });
    }

    #[test]
    fn state_root_rejects_existing_operational_pointer_collision() {
        ensure_open();
        let room = "!root-alias-collision:example.org";
        test_put_root(room, 11, test_root_value(room, 1, 1));
        let error = pyo3::Python::attach(|py| {
            put_state_hamt_roots(
                py,
                room.as_bytes().to_vec(),
                vec![(11, test_root_value(room, 2, 2))],
            )
            .expect_err("repointing an operational pointer at another StateGroupId must fail")
        });
        assert!(error.to_string().contains("state_group pointer collision"));
    }

    #[test]
    fn state_root_delete_preserves_shared_semantic_root_until_last_pointer() {
        ensure_open();
        let room = "!root-shared-semantic:example.org";
        let value = test_root_value(room, 1, 2);
        let id = test_root_id(&value);
        test_put_root(room, 41, value.clone());
        test_put_root(room, 42, value.clone());

        pyo3::Python::attach(|py| {
            delete_state_hamt_roots_for_room(py, room.as_bytes().to_vec(), vec![41, 41])
                .expect("first alias deletion");
            assert_eq!(
                get_state_hamt_roots_for_room(py, room.as_bytes().to_vec(), vec![42],)
                    .expect("remaining operational lookup"),
                vec![Some(value.clone())]
            );
            assert_eq!(
                get_state_hamt_roots_by_state_group_id(
                    py,
                    room.as_bytes().to_vec(),
                    vec![id.to_vec()],
                )
                .expect("shared semantic lookup"),
                vec![Some(value.clone())]
            );
            delete_state_hamt_roots_for_room(py, room.as_bytes().to_vec(), vec![42])
                .expect("last alias deletion");
            assert_eq!(
                get_state_hamt_roots_by_state_group_id(
                    py,
                    room.as_bytes().to_vec(),
                    vec![id.to_vec()],
                )
                .expect("semantic lookup after last deletion"),
                vec![None]
            );
        });
    }

    #[test]
    fn state_root_rejects_new_pointer_when_refcount_is_uninitialized() {
        ensure_open();
        let room = "!root-uninitialized-refcount:example.org";
        let value = test_root_value(room, 1, 2);
        test_put_root(room, 61, value.clone());
        let id = test_root_id(&value);
        state_db()
            .expect("state db")
            .put_many(
                &room_id_from_prefix(room.as_bytes()),
                &[(
                    state_group_refcount_node_id(&id),
                    NodeData::new(bytes::Bytes::new()),
                )],
            )
            .expect("remove reference count");

        let error = pyo3::Python::attach(|py| {
            put_state_hamt_roots(py, room.as_bytes().to_vec(), vec![(62, value)])
                .expect_err("mixed pre-refcount aliases must not be guessed")
        });
        assert!(error.to_string().contains("uninitialized reference count"));
    }

    #[test]
    fn state_root_rejects_root_from_another_room_collection() {
        ensure_open();
        let room_a = "!root-room-a:example.org";
        let room_b = "!root-room-b:example.org";
        let error = pyo3::Python::attach(|py| {
            put_state_hamt_roots(
                py,
                room_a.as_bytes().to_vec(),
                vec![(51, test_root_value(room_b, 3, 4))],
            )
            .expect_err("a root from another room must be rejected")
        });
        assert!(error
            .to_string()
            .contains("room prefix does not match its collection"));
    }

    /// Two state groups whose roots share a `StateGroupId` must store the
    /// encoded root once, and each must still resolve to it.
    #[test]
    fn state_roots_sharing_a_state_group_id_store_one_copy() {
        ensure_open();
        let room = "!root-shared:example.org";
        let value = test_root_value(room, 0x33, 0x44);
        let id = test_root_id(&value);

        pyo3::Python::attach(|py| {
            put_state_hamt_roots(
                py,
                room.as_bytes().to_vec(),
                vec![(41, value.clone()), (42, value.clone())],
            )
            .expect("write both state groups");

            // The operational records are 32-byte pointers, not 2 KiB roots.
            let room_id = room_id_from_prefix(room.as_bytes());
            for state_group in [41, 42] {
                let stored = state_db()
                    .expect("state db")
                    .get_read_committed(&room_id, &[root_node_id(state_group)])
                    .expect("read pointer")
                    .remove(0)
                    .expect("pointer present");
                assert_eq!(stored.bytes.len(), 32, "pointer must not embed the root");
                assert_eq!(stored.bytes.as_ref(), id.as_slice());
            }

            let roots = get_state_hamt_roots_for_room(py, room.as_bytes().to_vec(), vec![41, 42])
                .expect("read both state groups");
            assert_eq!(roots, vec![Some(value.clone()), Some(value.clone())]);

            // Deleting one must leave the shared copy for the other.
            delete_state_hamt_roots_for_room(py, room.as_bytes().to_vec(), vec![41])
                .expect("delete one state group");
            let roots = get_state_hamt_roots_for_room(py, room.as_bytes().to_vec(), vec![41, 42])
                .expect("read after partial delete");
            assert_eq!(roots, vec![None, Some(value.clone())]);

            // Deleting the last referent releases the shared copy.
            delete_state_hamt_roots_for_room(py, room.as_bytes().to_vec(), vec![42])
                .expect("delete remaining state group");
            let roots = get_state_hamt_roots_by_state_group_id(
                py,
                room.as_bytes().to_vec(),
                vec![id.to_vec()],
            )
            .expect("semantic lookup after full delete");
            assert_eq!(roots, vec![None]);
        });
    }

    /// Re-persisting a root that is already stored must write nothing, and must
    /// not double-count the `StateGroupId` reference.
    #[test]
    fn state_root_reput_is_idempotent() {
        ensure_open();
        let room = "!root-reput:example.org";
        let value = test_root_value(room, 0x55, 0x66);
        let id = test_root_id(&value);
        test_put_root(room, 51, value.clone());

        let room_id = room_id_from_prefix(room.as_bytes());
        let refcount_before = state_db()
            .expect("state db")
            .get_read_committed(&room_id, &[state_group_refcount_node_id(&id)])
            .expect("read refcount")
            .remove(0)
            .expect("refcount present");
        assert_eq!(refcount_before.bytes.as_ref(), 1u64.to_be_bytes());

        test_put_root(room, 51, value.clone());

        let refcount_after = state_db()
            .expect("state db")
            .get_read_committed(&room_id, &[state_group_refcount_node_id(&id)])
            .expect("read refcount")
            .remove(0)
            .expect("refcount present");
        assert_eq!(
            refcount_after.bytes.as_ref(),
            1u64.to_be_bytes(),
            "re-putting an unchanged root must not change the reference count"
        );

        // And the root still reads back.
        let roots = pyo3::Python::attach(|py| {
            get_state_hamt_roots_for_room(py, room.as_bytes().to_vec(), vec![51])
                .expect("read after re-put")
        });
        assert_eq!(roots, vec![Some(value)]);
    }

    #[test]
    fn repoint_event_state_group_moves_mapping_and_refcounts() {
        ensure_open();
        let event_id = "$repoint-atomic";
        let old_group: i64 = 71;
        let new_group: i64 = 72;
        let collection = kv_room_id();

        batch_put_impl(vec![
            (
                event_to_state_group_key(event_id),
                old_group.to_be_bytes().to_vec(),
            ),
            (
                state_group_refcount_key(old_group),
                3i64.to_be_bytes().to_vec(),
            ),
        ])
        .expect("seed mapping and old refcount");

        let read_group = |key: Vec<u8>| -> Option<i64> {
            state_db()
                .expect("state db")
                .get_read_committed(&collection, &[kv_node_id(&key)])
                .expect("read record")
                .remove(0)
                .filter(|data| !data.bytes.is_empty())
                .map(|data| i64::from_be_bytes(data.bytes.as_ref().try_into().unwrap()))
        };

        let old = pyo3::Python::attach(|py| {
            repoint_event_state_group(py, event_id.to_owned(), new_group)
        })
        .expect("repoint");
        assert_eq!(old, Some(old_group));
        assert_eq!(
            read_group(event_to_state_group_key(event_id)),
            Some(new_group)
        );
        assert_eq!(read_group(state_group_refcount_key(old_group)), Some(2));
        assert_eq!(read_group(state_group_refcount_key(new_group)), Some(1));

        // Repeating the same repoint must not move either counter again.
        let old = pyo3::Python::attach(|py| {
            repoint_event_state_group(py, event_id.to_owned(), new_group)
        })
        .expect("idempotent repoint");
        assert_eq!(old, Some(new_group));
        assert_eq!(read_group(state_group_refcount_key(old_group)), Some(2));
        assert_eq!(read_group(state_group_refcount_key(new_group)), Some(1));

        // A previously unmapped event only adds a reference to its new group.
        let missing_event_id = "$repoint-atomic-missing";
        let old = pyo3::Python::attach(|py| {
            repoint_event_state_group(py, missing_event_id.to_owned(), 73)
        })
        .expect("insert repoint");
        assert_eq!(old, None);
        assert_eq!(
            read_group(event_to_state_group_key(missing_event_id)),
            Some(73)
        );
        assert_eq!(read_group(state_group_refcount_key(73)), Some(1));

        // A malformed refcount must abort the whole rewrite rather than being
        // treated as zero and silently resetting the counter.
        let corrupt_event_id = "$repoint-atomic-corrupt";
        batch_put_impl(vec![
            (
                event_to_state_group_key(corrupt_event_id),
                74i64.to_be_bytes().to_vec(),
            ),
            (state_group_refcount_key(74), vec![1, 2, 3]),
        ])
        .expect("seed corrupt refcount");
        let result = pyo3::Python::attach(|py| {
            repoint_event_state_group(py, corrupt_event_id.to_owned(), 75)
        });
        assert!(result.is_err());
        assert_eq!(
            read_group(event_to_state_group_key(corrupt_event_id)),
            Some(74)
        );
    }

    /// Force a counter write between the repoint's versioned read and commit.
    /// The first commit must be stale, and the helper must retry the whole operation.
    #[test]
    fn repoint_event_state_group_retries_stale_counter_commits() {
        ensure_open();
        let (old_group, new_group): (i64, i64) = (81, 82);
        let event_id = "$repoint-race-one";
        let collection = kv_room_id();
        batch_put_impl(vec![
            (
                event_to_state_group_key(event_id),
                old_group.to_be_bytes().to_vec(),
            ),
            (
                state_group_refcount_key(old_group),
                1i64.to_be_bytes().to_vec(),
            ),
        ])
        .expect("seed mapping and old refcount");

        let (staged_tx, staged_rx) = std::sync::mpsc::channel::<()>();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
        *REPOINT_TEST_HOOK.lock().expect("test hook lock") = Some(RepointTestHook {
            event_id: event_id.to_owned(),
            staged: staged_tx,
            resume: resume_rx,
        });
        let event_id_owned = event_id.to_owned();
        let worker = std::thread::spawn(move || {
            pyo3::Python::attach(|py| repoint_event_state_group(py, event_id_owned, new_group))
        });

        // The repoint has read and staged both counters, but cannot publish
        // yet. If the worker exits before staging (so the hook never fires),
        // report its result instead of blocking the test forever.
        if staged_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .is_err()
        {
            drop(resume_tx);
            let result = worker.join().expect("worker panicked before staging");
            panic!("repoint finished without staging a commit: {result:?}");
        }
        let pools = pools().expect("pools");
        let database = pools.shared_database.as_ref().expect("shared database");
        let target_node = kv_node_id(&state_group_refcount_key(new_group));
        let writer = database.begin_transaction();
        let writer_result = writer
            .increment_counters(ShardType::State, collection, &[(target_node, 1)])
            .map(|_| ())
            .and_then(|()| writer.commit());
        // Always let the repoint resume, so a failed competing write cannot
        // leave the worker blocked.
        resume_tx.send(()).expect("resume the repoint");
        writer_result.expect("concurrent writer commits first");

        assert_eq!(
            worker.join().expect("join").expect("repoint"),
            Some(old_group)
        );
        let read = |key: Vec<u8>| -> i64 {
            let record = state_db()
                .expect("state db")
                .get_read_committed(&collection, &[kv_node_id(&key)])
                .expect("read")
                .remove(0)
                .expect("present");
            i64::from_be_bytes(record.bytes.as_ref().try_into().unwrap())
        };
        assert_eq!(read(event_to_state_group_key(event_id)), new_group);
        assert_eq!(read(state_group_refcount_key(old_group)), 0);
        assert_eq!(read(state_group_refcount_key(new_group)), 2);
    }
}

#[cfg(test)]
mod hamt_node_batch_tests {
    use super::auth_chain_closure_tests::ensure_open;
    use super::*;
    use crate::database::hamt_store::node_key;
    use crate::state_hamt::room_hamt_prefix_raw;

    #[test]
    fn get_many_raw_groups_rooms_reorders_and_drops_tombstones() {
        ensure_open();
        let room_a = "!batch-a:example.org";
        let room_b = "!batch-b:example.org";
        let prefix_a = room_hamt_prefix_raw(room_a, false).expect("prefix a");
        let prefix_b = room_hamt_prefix_raw(room_b, false).expect("prefix b");

        let a1 = [0xA1_u8; 32];
        let a2 = [0xA2_u8; 32];
        let a_tombstone = [0xA3_u8; 32];
        let b1 = [0xB1_u8; 32];
        let b2 = [0xB2_u8; 32];
        let missing = [0xFF_u8; 32];

        pyo3::Python::attach(|py| {
            put_state_hamt_nodes(
                py,
                prefix_a.to_vec(),
                vec![
                    (a1.to_vec(), b"node-a1".to_vec()),
                    (a2.to_vec(), b"node-a2".to_vec()),
                    (a_tombstone.to_vec(), Vec::new()),
                ],
            )
            .expect("write room a nodes");
            put_state_hamt_nodes(
                py,
                prefix_b.to_vec(),
                vec![
                    (b1.to_vec(), b"node-b1".to_vec()),
                    (b2.to_vec(), b"node-b2".to_vec()),
                ],
            )
            .expect("write room b nodes");
        });

        let store = MtxdbStore {
            engine: state_db().expect("state pool"),
        };
        let keys = [
            node_key(&prefix_a, &a1),
            node_key(&prefix_b, &b1),
            node_key(&prefix_a, &missing),
            node_key(&prefix_a, &a_tombstone),
            node_key(&prefix_b, &b2),
            node_key(&prefix_a, &a2),
        ];
        let key_refs = keys.iter().map(Vec::as_slice).collect::<Vec<_>>();
        let fetched = store.get_many_raw(&key_refs).expect("batch read");

        assert_eq!(
            fetched,
            vec![
                Some(b"node-a1".to_vec()),
                Some(b"node-b1".to_vec()),
                None,
                None,
                Some(b"node-b2".to_vec()),
                Some(b"node-a2".to_vec()),
            ]
        );
    }
}
