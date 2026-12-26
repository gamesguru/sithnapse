/*
 * This file is licensed under the Affero General Public License (AGPL) version 3.
 *
 * Copyright (C) 2026 Element Creations Ltd
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * See the GNU Affero General Public License for more details:
 * <https://www.gnu.org/licenses/agpl-3.0.html>.
 *
 */

//! A queue that lets mtxdb log without waiting for Python.
//!
//! mtxdb can report a problem while it holds a database lock. Writing to
//! Python's log needs the GIL, and the thread that has the GIL may be waiting
//! for that same lock, so writing there could stop both threads for good.
//! Instead, [`push`] only stores the message, and a separate thread, which holds
//! no database locks, passes it on to Python.
//!
//! The thread starts with the first message. [`register`] makes Python write out
//! what is waiting before it forks and when it exits.

use std::{
    collections::VecDeque,
    io::Write as _,
    mem,
    sync::{Condvar, Mutex, MutexGuard, OnceLock, PoisonError},
    thread,
    time::Duration,
};

use pyo3::prelude::*;

/// How many messages can wait. Any more are counted and dropped, because
/// waiting for space could block mtxdb.
const CAPACITY: usize = 1024;

/// How long a fork or an exit waits for the messages to be written.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(5);

/// A log message, with all of its text already formatted.
pub struct Message {
    pub level: log::Level,
    pub target: &'static str,
    pub module_path: Option<&'static str>,
    pub file: Option<&'static str>,
    pub line: Option<u32>,
    pub text: String,
}

impl Message {
    /// Write to the installed `log` logger. This can wait for the GIL.
    pub fn write_to_log(&self) {
        log::logger().log(
            &log::Record::builder()
                .level(self.level)
                .target(self.target)
                .module_path(self.module_path)
                .file(self.file)
                .line(self.line)
                .args(format_args!("{}", self.text))
                .build(),
        );
    }

    /// Write to stderr, for when Python's log cannot be used.
    fn write_to_stderr(&self) {
        let _ = writeln!(
            std::io::stderr().lock(),
            "{}: {}: {}",
            self.target,
            self.level,
            self.text
        );
    }
}

struct State {
    messages: VecDeque<Message>,
    /// Messages dropped since the last time that was reported.
    dropped: u64,
    has_writer: bool,
    /// The writer has taken a message and has not finished writing it.
    writing: bool,
    /// Python is exiting, so nothing more may be passed to it.
    closed: bool,
}

impl State {
    fn has_work(&self) -> bool {
        !self.messages.is_empty() || self.dropped > 0
    }
}

struct Queue {
    state: Mutex<State>,
    work_added: Condvar,
    work_done: Condvar,
    write: fn(&Message),
}

impl Queue {
    const fn new(write: fn(&Message)) -> Self {
        Queue {
            state: Mutex::new(State {
                messages: VecDeque::new(),
                dropped: 0,
                has_writer: false,
                writing: false,
                closed: false,
            }),
            work_added: Condvar::new(),
            work_done: Condvar::new(),
            write,
        }
    }

    /// Never held while a message is being written.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn push(&'static self, message: Message) {
        let mut state = self.lock();
        if state.closed {
            drop(state);
            message.write_to_stderr();
            return;
        }
        if state.messages.len() >= CAPACITY {
            state.dropped += 1;
            return;
        }
        state.messages.push_back(message);
        let start_writer = !mem::replace(&mut state.has_writer, true);
        drop(state);

        if !start_writer {
            self.work_added.notify_one();
        } else if thread::Builder::new()
            .name("mtxdb-log".to_owned())
            .spawn(move || self.run_writer())
            .is_err()
        {
            let mut state = self.lock();
            state.has_writer = false;
            Self::write_waiting_to_stderr(state);
        }
    }

    fn run_writer(&self) {
        /// If writing panics, lets the next message start a new writer.
        struct OnExit<'a>(&'a Queue);
        impl Drop for OnExit<'_> {
            fn drop(&mut self) {
                let mut state = self.0.lock();
                state.has_writer = false;
                state.writing = false;
                self.0.work_done.notify_all();
            }
        }
        let _on_exit = OnExit(self);

        loop {
            let message = self.next_message();
            (self.write)(&message);
        }
    }

    /// Wait for the next message. Dropped messages are reported after the ones
    /// that were waiting ahead of them.
    fn next_message(&self) -> Message {
        let mut state = self.lock();
        state.writing = false;
        if !state.has_work() {
            self.work_done.notify_all();
        }
        let mut state = self
            .work_added
            .wait_while(state, |state| !state.has_work())
            .unwrap_or_else(PoisonError::into_inner);
        state.writing = true;
        state.messages.pop_front().unwrap_or_else(|| {
            let dropped = mem::take(&mut state.dropped);
            Message {
                level: log::Level::Warn,
                target: "mtxdb",
                module_path: None,
                file: None,
                line: None,
                text: format!("{dropped} log messages were lost because too many were waiting"),
            }
        })
    }

    /// Wait until everything has been written, or for `timeout`.
    fn wait_until_written(&self, timeout: Duration) -> MutexGuard<'_, State> {
        let (state, _) = self
            .work_done
            .wait_timeout_while(self.lock(), timeout, |state| {
                state.has_writer && (state.writing || state.has_work())
            })
            .unwrap_or_else(PoisonError::into_inner);
        state
    }

    fn flush(&self, timeout: Duration) {
        drop(self.wait_until_written(timeout));
    }

    /// Flush, then send anything left, and all later messages, to stderr.
    fn close(&self, timeout: Duration) {
        let mut state = self.wait_until_written(timeout);
        // Under the same lock, so that no message can reach the writer between
        // the wait and this.
        state.closed = true;
        Self::write_waiting_to_stderr(state);
    }

    fn write_waiting_to_stderr(mut state: MutexGuard<'_, State>) {
        let waiting = mem::take(&mut state.messages);
        drop(state);
        for message in waiting {
            message.write_to_stderr();
        }
    }
}

/// The queue of one process. A forked child cannot use its parent's: the writer
/// thread is not copied, and another thread may have held the lock at the time.
/// So the child adds its own, which only needs reads of values already set.
struct ProcessQueue {
    process_id: OnceLock<u32>,
    queue: Queue,
    child: OnceLock<Box<ProcessQueue>>,
}

impl ProcessQueue {
    const fn new() -> Self {
        ProcessQueue {
            process_id: OnceLock::new(),
            queue: Queue::new(Message::write_to_log),
            child: OnceLock::new(),
        }
    }
}

fn current_queue() -> &'static Queue {
    static FIRST: ProcessQueue = ProcessQueue::new();

    let process_id = std::process::id();
    let mut current = &FIRST;
    while *current.process_id.get_or_init(|| process_id) != process_id {
        current = current.child.get_or_init(|| Box::new(ProcessQueue::new()));
    }
    &current.queue
}

/// Store a message for the writer thread. This never waits for Python.
pub fn push(message: Message) {
    current_queue().push(message);
}

// Both functions below are called by Python with the GIL held. They release it,
// because the writer needs it to finish.

#[pyfunction]
fn flush_before_fork(py: Python<'_>) {
    py.detach(|| current_queue().flush(FLUSH_TIMEOUT));
}

/// Write out waiting messages before the process exits, and send any later ones
/// to stderr. This runs at a normal exit. Call it before `os._exit`, which skips
/// that.
#[pyfunction]
pub fn close_mtxdb_log(py: Python<'_>) {
    py.detach(|| current_queue().close(FLUSH_TIMEOUT));
}

/// Write out waiting messages before Python forks and when it exits. When
/// Synapse daemonizes, the parent leaves without running its exit functions, so
/// its messages have to be written before the fork.
///
/// Call this when the module loads. Python runs both kinds of function in
/// reverse order, so ours then runs after exit functions that use the database,
/// and before `logging` takes its own lock for the fork.
pub fn register(py: Python<'_>) -> PyResult<()> {
    let before = [("before", wrap_pyfunction!(flush_before_fork, py)?)];
    let os = py.import("os")?;
    if os.hasattr("register_at_fork")? {
        os.call_method(
            "register_at_fork",
            (),
            Some(&pyo3::types::IntoPyDict::into_py_dict(before, py)?),
        )?;
    }
    py.import("atexit")?
        .call_method1("register", (wrap_pyfunction!(close_mtxdb_log, py)?,))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    const TEST_TIMEOUT: Duration = Duration::from_secs(30);

    fn message(text: impl Into<String>) -> Message {
        Message {
            level: log::Level::Error,
            target: "mtxdb::test",
            module_path: None,
            file: None,
            line: None,
            text: text.into(),
        }
    }

    fn new_queue(write: fn(&Message)) -> &'static Queue {
        Box::leak(Box::new(Queue::new(write)))
    }

    #[test]
    fn a_blocked_writer_does_not_block_push_and_lost_messages_are_counted() {
        static GATE: Mutex<()> = Mutex::new(());
        static WRITTEN: Mutex<Vec<String>> = Mutex::new(Vec::new());
        let queue = new_queue(|message| {
            let _open = GATE.lock().unwrap();
            WRITTEN.lock().unwrap().push(message.text.clone());
        });

        let closed_gate = GATE.lock().unwrap();
        queue.push(message("first"));
        // Wait for the writer to take it, so the queue itself is empty.
        while !queue.lock().writing {
            thread::yield_now();
        }
        for index in 0..CAPACITY + 3 {
            queue.push(message(index.to_string()));
        }
        assert!(WRITTEN.lock().unwrap().is_empty());
        drop(closed_gate);
        queue.flush(TEST_TIMEOUT);

        let mut expected = vec!["first".to_owned()];
        expected.extend((0..CAPACITY).map(|index| index.to_string()));
        expected.push("3 log messages were lost because too many were waiting".to_owned());
        assert_eq!(*WRITTEN.lock().unwrap(), expected);
    }

    #[test]
    fn a_closed_queue_no_longer_uses_the_writer() {
        static WRITTEN: Mutex<Vec<String>> = Mutex::new(Vec::new());
        let queue = new_queue(|message| WRITTEN.lock().unwrap().push(message.text.clone()));

        queue.push(message("before"));
        queue.close(TEST_TIMEOUT);
        queue.push(message("after"));
        queue.flush(TEST_TIMEOUT);

        assert_eq!(*WRITTEN.lock().unwrap(), ["before"]);
        assert!(!queue.lock().has_work());
    }

    #[test]
    fn a_new_writer_starts_after_one_panics() {
        static WRITTEN: Mutex<Vec<String>> = Mutex::new(Vec::new());
        static PANICKED: AtomicBool = AtomicBool::new(false);
        let queue = new_queue(|message| {
            assert!(
                PANICKED.swap(true, Ordering::SeqCst),
                "expected by the test"
            );
            WRITTEN.lock().unwrap().push(message.text.clone());
        });

        queue.push(message("lost to the panic"));
        queue.flush(TEST_TIMEOUT);
        queue.push(message("second"));
        queue.flush(TEST_TIMEOUT);

        assert_eq!(*WRITTEN.lock().unwrap(), ["second"]);
    }
}
