//! Event adjacency (`prev_events`, `auth_events`) in mtxdb's CSR store.
//!
//! One `CsrAdjacency` per room, addressed by the room's 16-byte collection id
//! (`CsrAdjacency::for_collection`). Edges are recorded with the event and read
//! back through short ids:
//!
//! - backward (`prev_of`): the event's `prev_events`;
//! - forward (`children_of`): the events naming it in `prev_events`, a point
//!   read of the maintained reverse row;
//! - auth (`auth_targets_batch`): direct `auth_events` as short ids, from which
//!   callers build auth closures. No reverse rows are kept for these.
//!
//! Every event has an auth row. A rejected event has no `prev` row: rows never
//! change, so an empty one would collide if the event were later accepted.
//!
//! Reads find a room from an event id through the event locator. The State-pool
//! locator is a hint: `event_json_put` publishes the authoritative one with the
//! body, and `adjacency_put` publishes the event's own room plus a provisional
//! room for `prev` references to events whose bodies have not arrived yet. Auth
//! references publish nothing, because auth reads already name the room. A
//! reference never overrides an event's own room, and a cross-room reference
//! stays in the referencing event's room graph like it did in SQL; room-scoped
//! traversals still cannot cross into the other room.
//!
//! CSR rows are immutable once written. Retention deletes leave them; a room
//! purge drops the room's whole scope (`adjacency_purge_room`).

use std::collections::{HashMap, HashSet};

use mtxdb::csr_adjacency::{AppendDurability, CsrAdjacency, EventEdges, AUTH};
use mtxdb::edge_log::EdgeLog;
use mtxdb::short_id::GraphReader;
use mtxdb::{NodeData, NodeId, StorageEngine};
use pyo3::prelude::*;

use super::mtxdb_syn::{
    csr_reader, csr_writer, drop_auth_closures, event_body_rooms, event_dag_room_id,
    event_locator_collection_id, event_node_id, flush_adjacency_tails_io, is_retryable_contention,
    map_read_storage_error, mark_adjacency_tail_dirty, opened_read_only, state_db,
    EVENT_LOCATOR_WRITE_LOCK,
};

/// One event's adjacency row as the caller supplies it:
/// `(room_id, event_id, prev, auth)`. `prev` is `None` for a rejected event,
/// whose `prev` edges are left unrecorded.
type PutRow = (String, String, Option<Vec<String>>, Vec<String>);

fn adjacency_for(room_collection: &[u8; 16]) -> CsrAdjacency {
    CsrAdjacency::for_collection(room_collection)
}

/// Stage one State-pool locator: `event_id -> room collection`.
fn write_locator(
    locators: &mut HashMap<[u8; 16], HashMap<NodeId, NodeData>>,
    event_id: &str,
    room_collection: &[u8; 16],
) {
    let identity = event_node_id(event_id);
    locators
        .entry(event_locator_collection_id(&identity))
        .or_default()
        .insert(
            identity,
            NodeData::new(bytes::Bytes::copy_from_slice(room_collection)),
        );
}

/// Resolve each event id's room collection through its locator; `None` when no
/// locator exists.
fn resolve_rooms(event_ids: &[String]) -> PyResult<Vec<Option<[u8; 16]>>> {
    let engine = state_db()?;
    let node_ids: Vec<NodeId> = event_ids.iter().map(|id| event_node_id(id)).collect();
    let mut by_collection: HashMap<[u8; 16], Vec<(usize, NodeId)>> = HashMap::new();
    for (position, node_id) in node_ids.iter().enumerate() {
        by_collection
            .entry(event_locator_collection_id(node_id))
            .or_default()
            .push((position, *node_id));
    }
    let mut rooms: Vec<Option<[u8; 16]>> = vec![None; event_ids.len()];
    for (collection, ids) in by_collection {
        let only_ids: Vec<NodeId> = ids.iter().map(|(_, id)| *id).collect();
        // Read-only workers hold an open-time index; refresh on a miss so
        // locators for events the writer appended after this worker opened
        // resolve instead of reporting the event absent.
        let mut found = engine
            .get_read_committed(&collection, &only_ids)
            .map_err(map_read_storage_error)?;
        if opened_read_only() && found.iter().any(Option::is_none) {
            engine.refresh_collection(&collection).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "mtxdb refresh event locator error: {e}"
                ))
            })?;
            found = engine
                .get_read_committed(&collection, &only_ids)
                .map_err(map_read_storage_error)?;
        }
        for ((position, _), value) in ids.into_iter().zip(found) {
            if let Some(data) = value {
                if let Ok(room) = <[u8; 16]>::try_from(data.bytes.as_ref()) {
                    rooms[position] = Some(room);
                }
            }
        }
    }
    Ok(rooms)
}

/// Record events' `prev_events` and `auth_events`.
///
/// Rows are `(room_id, event_id, prev_event_ids, auth_event_ids)`; a repeated
/// identical row is a no-op. A `None` prev list records no `prev` row, so a later
/// call can still supply it.
#[pyfunction]
#[pyo3(signature = (rows, durable = true))]
pub fn adjacency_put(py: Python<'_>, rows: Vec<PutRow>, durable: bool) -> PyResult<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let database = csr_writer()?;
    py.detach(|| {
        // An event row has exactly one room. A prev reference may name an
        // event from another room: SQL kept those edges and room-scoped
        // traversals filtered them out, so the CSR row keeps them too. A
        // reference must never decide a room, though; it may only supply a
        // provisional locator when nothing else has.
        let mut event_rooms: HashMap<String, String> = HashMap::new();
        for row in &rows {
            match event_rooms.entry(row.1.clone()) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(row.0.clone());
                }
                std::collections::hash_map::Entry::Occupied(entry) if entry.get() != &row.0 => {
                    return Err(pyo3::exceptions::PyValueError::new_err(format!(
                        "event {} is persisted in multiple rooms",
                        row.1
                    )));
                }
                std::collections::hash_map::Entry::Occupied(_) => {}
            }
        }

        // The State locator update is a read-modify-write, and threads in this
        // writer process persist different rooms concurrently while mtxdb
        // releases the GIL. Hold the same process lock the EventDag locator
        // writes use from the reads below through publishing the assignments,
        // so a reference cannot overwrite the room a real body just assigned.
        // Cross-process writers are excluded by the single events writer.
        let locator_guard = EVENT_LOCATOR_WRITE_LOCK.lock().map_err(|_| {
            pyo3::exceptions::PyRuntimeError::new_err("event locator lock poisoned")
        })?;

        let mut event_ids: Vec<String> = Vec::new();
        for row in &rows {
            event_ids.push(row.1.clone());
            event_ids.extend(row.2.iter().flatten().cloned());
        }
        event_ids.sort_unstable();
        event_ids.dedup();
        let state_rooms = resolve_rooms(&event_ids)?;
        let state_rooms: HashMap<String, Option<[u8; 16]>> =
            event_ids.iter().cloned().zip(state_rooms).collect();
        let body_rooms = event_body_rooms(&event_ids)?;
        let body_rooms: HashMap<String, Option<[u8; 16]>> =
            event_ids.iter().cloned().zip(body_rooms).collect();

        // A body already stored in another room is a duplicate event id, not a
        // cross-room reference. Reject it before publishing a locator: the
        // persist will fail on the body anyway, and overwriting the locator
        // first would corrupt later adjacency lookups for the real event.
        for (event_id, room_id) in &event_rooms {
            if let Some(Some(body_room)) = body_rooms.get(event_id) {
                if *body_room != event_dag_room_id(room_id) {
                    return Err(pyo3::exceptions::PyValueError::new_err(format!(
                        "event {event_id} already belongs to another room"
                    )));
                }
            }
        }

        let mut locators: HashMap<[u8; 16], HashMap<NodeId, NodeData>> = HashMap::new();
        // An event's own row decides its room, even over a locator that a
        // reference to the same id published earlier.
        for (event_id, room_id) in &event_rooms {
            write_locator(&mut locators, event_id, &event_dag_room_id(room_id));
        }
        // References only fill a missing locator. A body locator is
        // authoritative, so it may also correct a reference's bad guess; the
        // first reference in the batch wins a tie.
        let mut seen_references: HashSet<String> = HashSet::new();
        for row in &rows {
            for event_id in row.2.iter().flatten() {
                if event_rooms.contains_key(event_id) || !seen_references.insert(event_id.clone()) {
                    continue;
                }
                if let Some(Some(body_room)) = body_rooms.get(event_id) {
                    if state_rooms.get(event_id).copied().flatten() != Some(*body_room) {
                        write_locator(&mut locators, event_id, body_room);
                    }
                } else if state_rooms.get(event_id).copied().flatten().is_none() {
                    write_locator(&mut locators, event_id, &event_dag_room_id(&row.0));
                }
            }
        }

        let engine = state_db()?;
        for (collection, pairs) in locators {
            let pairs: Vec<(NodeId, NodeData)> = pairs.into_iter().collect();
            engine.put_many(&collection, &pairs).map_err(|e| {
                let message = format!("mtxdb locator put error: {e}");
                if is_retryable_contention(&e) {
                    pyo3::exceptions::PyBlockingIOError::new_err(message)
                } else {
                    pyo3::exceptions::PyRuntimeError::new_err(message)
                }
            })?;
        }
        // Publish the assignments before appending edge rows, so the lock is
        // not held across a durable CSR write. A reader that sees a locator
        // first only misses the adjacency row; the SQL COMMIT still follows
        // both writes.
        drop(locator_guard);

        let mut by_room: HashMap<String, Vec<&PutRow>> = HashMap::new();
        for row in &rows {
            by_room.entry(row.0.clone()).or_default().push(row);
        }
        for (room_id, room_rows) in &by_room {
            let room_collection = event_dag_room_id(room_id);
            let prevs: Vec<Option<Vec<&str>>> = room_rows
                .iter()
                .map(|r| {
                    r.2.as_ref()
                        .map(|prev| prev.iter().map(String::as_str).collect())
                })
                .collect();
            let auths: Vec<Vec<&str>> = room_rows
                .iter()
                .map(|r| r.3.iter().map(String::as_str).collect())
                .collect();
            let records: Vec<EventEdges<'_>> = room_rows
                .iter()
                .enumerate()
                .map(|(i, r)| EventEdges {
                    event_id: &r.1,
                    prev: prevs[i].as_deref(),
                    auth: &auths[i],
                    relation: None,
                })
                .collect();
            // Every edge write goes through the edge log: the log entry is
            // journaled with the WAL, so a crash that loses the unsynced CSR
            // tail is repaired by `recover_edge_log` at the next open.
            adjacency_for(&room_collection)
                .record_edges(
                    &database,
                    Some(&EdgeLog::new()),
                    &records,
                    if durable {
                        AppendDurability::Durable
                    } else {
                        AppendDurability::Deferred
                    },
                )
                .map_err(|e| {
                    let message = format!("mtxdb adjacency record error: {e}");
                    if is_retryable_contention(&e) {
                        pyo3::exceptions::PyBlockingIOError::new_err(message)
                    } else {
                        pyo3::exceptions::PyRuntimeError::new_err(message)
                    }
                })?;
            mark_adjacency_tail_dirty();
        }
        Ok(())
    })
}

/// `prev_events` of each event: `(event_id, Some(prev_ids))`, or `None` when the
/// event has no recorded adjacency.
#[pyfunction]
#[allow(clippy::type_complexity)]
pub fn adjacency_get_prev(
    py: Python<'_>,
    event_ids: Vec<String>,
) -> PyResult<Vec<(String, Option<Vec<String>>)>> {
    py.detach(|| {
        let rooms = resolve_rooms(&event_ids)?;
        let graph = csr_reader()?;
        {
            let graph = &graph;
            let mut out = Vec::with_capacity(event_ids.len());
            for (event_id, room) in event_ids.iter().zip(&rooms) {
                let prev = match room {
                    Some(room) => adjacency_for(room)
                        .prev_of(graph, event_id)
                        .map_err(map_read_storage_error)?,
                    None => None,
                };
                out.push((event_id.clone(), prev));
            }
            Ok(out)
        }
    })
}

/// Events naming each id in their `prev_events`: `(event_id, Some(child_ids))`,
/// or `None` when nothing is recorded for the id.
#[pyfunction]
#[allow(clippy::type_complexity)]
pub fn adjacency_get_children(
    py: Python<'_>,
    event_ids: Vec<String>,
) -> PyResult<Vec<(String, Option<Vec<String>>)>> {
    py.detach(|| {
        let rooms = resolve_rooms(&event_ids)?;
        let graph = csr_reader()?;
        {
            let graph = &graph;
            let mut out = Vec::with_capacity(event_ids.len());
            for (event_id, room) in event_ids.iter().zip(&rooms) {
                let children = match room {
                    Some(room) => children_of(graph, &adjacency_for(room), event_id)
                        .map_err(map_read_storage_error)?,
                    None => None,
                };
                out.push((event_id.clone(), children));
            }
            Ok(out)
        }
    })
}

fn children_of<R: GraphReader + ?Sized>(
    graph: &R,
    adjacency: &CsrAdjacency,
    event_id: &str,
) -> Result<Option<Vec<String>>, mtxdb::storage::StorageError> {
    let Some(short) = adjacency.short_id(graph, event_id)? else {
        return Ok(None);
    };
    let Some(children) = adjacency.children_of(graph, short)? else {
        return Ok(None);
    };
    adjacency
        .resolve_event_ids(graph, &children)?
        .into_iter()
        .map(|id| {
            id.ok_or_else(|| {
                mtxdb::storage::StorageError::Corrupt("child does not resolve".to_owned())
            })
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}

/// The room-scoped short id of each event, or `None` for one the room's graph
/// has never recorded or referenced.
#[pyfunction]
pub fn adjacency_short_ids(
    py: Python<'_>,
    room_id: String,
    event_ids: Vec<String>,
) -> PyResult<Vec<Option<u32>>> {
    py.detach(|| {
        let ids: Vec<&str> = event_ids.iter().map(String::as_str).collect();
        adjacency_for(&event_dag_room_id(&room_id))
            .short_ids(&csr_reader()?, &ids)
            .map_err(map_read_storage_error)
    })
}

/// The event id of each room-scoped short id, or `None` for an unknown one.
#[pyfunction]
pub fn adjacency_event_ids(
    py: Python<'_>,
    room_id: String,
    short_ids: Vec<u32>,
) -> PyResult<Vec<Option<String>>> {
    py.detach(|| {
        adjacency_for(&event_dag_room_id(&room_id))
            .resolve_event_ids(&csr_reader()?, &short_ids)
            .map_err(map_read_storage_error)
    })
}

/// The direct auth events of each short id. An event with no auth events has an
/// empty list; `None` means its auth events were never recorded.
#[pyfunction]
pub fn adjacency_get_auth(
    py: Python<'_>,
    room_id: String,
    short_ids: Vec<u32>,
) -> PyResult<Vec<Option<Vec<u32>>>> {
    py.detach(|| {
        adjacency_for(&event_dag_room_id(&room_id))
            .auth_targets_batch(&csr_reader()?, &short_ids)
            .map_err(map_read_storage_error)
    })
}

/// The events in the room that name `event_id` in their `auth_events`.
///
/// No reverse rows are kept, so this reads every auth row in the room. It is for
/// offline repair, not for request handling.
#[pyfunction]
pub fn adjacency_scan_auth_children(
    py: Python<'_>,
    room_id: String,
    event_id: String,
) -> PyResult<Vec<String>> {
    py.detach(|| {
        let adjacency = adjacency_for(&event_dag_room_id(&room_id));
        let graph = csr_reader()?;
        let Some(short) = adjacency
            .short_id(&graph, &event_id)
            .map_err(map_read_storage_error)?
        else {
            return Ok(Vec::new());
        };
        let children: Vec<u32> = adjacency
            .reverse_family(&graph, AUTH)
            .map_err(map_read_storage_error)?
            .children_of(short)
            .map(|edges| edges.iter().map(|edge| edge.target).collect())
            .unwrap_or_default();
        Ok(adjacency
            .resolve_event_ids(&graph, &children)
            .map_err(map_read_storage_error)?
            .into_iter()
            .flatten()
            .collect())
    })
}

/// Drop a room's whole adjacency scope (room purge).
#[pyfunction]
pub fn adjacency_purge_room(py: Python<'_>, room_id: String) -> PyResult<()> {
    let database = csr_writer()?;
    py.detach(|| {
        let collection = event_dag_room_id(&room_id);
        // Events recorded after this get new short ids, so stored closures over
        // the old ones must not outlive them.
        drop_auth_closures(&collection)?;
        adjacency_for(&collection).purge(&database).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("mtxdb adjacency purge error: {e}"))
        })?;
        // Make the tombstone durable and prune the edge log now. Entries still
        // in the log for this room would be replayed after the tombstone by a
        // later recovery and bring the purged room's edges back.
        mark_adjacency_tail_dirty();
        flush_adjacency_tails_io(&database).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!(
                "mtxdb adjacency purge flush error: {e}"
            ))
        })
    })
}

pub fn register_module(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(adjacency_put, m)?)?;
    m.add_function(wrap_pyfunction!(adjacency_get_prev, m)?)?;
    m.add_function(wrap_pyfunction!(adjacency_get_children, m)?)?;
    m.add_function(wrap_pyfunction!(adjacency_short_ids, m)?)?;
    m.add_function(wrap_pyfunction!(adjacency_event_ids, m)?)?;
    m.add_function(wrap_pyfunction!(adjacency_get_auth, m)?)?;
    m.add_function(wrap_pyfunction!(adjacency_scan_auth_children, m)?)?;
    m.add_function(wrap_pyfunction!(adjacency_purge_room, m)?)?;
    Ok(())
}
