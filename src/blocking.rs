// Portions of this file are adapted from Granian (https://github.com/emmett-framework/granian)
// Copyright 2021 Giovanni Barillari
// Licensed under the BSD 3-Clause License
// See: https://github.com/emmett-framework/granian/blob/master/LICENSE

use crossbeam_channel as channel;
use pyo3::prelude::*;
use std::{
    sync::{atomic, Arc},
    thread, time,
};

pub(crate) struct BlockingTask {
    inner: Box<dyn FnOnce(Python) + Send + 'static>,
}

impl BlockingTask {
    #[inline]
    pub fn new<T>(inner: T) -> BlockingTask
    where
        T: FnOnce(Python) + Send + 'static,
    {
        Self {
            inner: Box::new(inner),
        }
    }

    #[inline(always)]
    pub fn run(self, py: Python) {
        (self.inner)(py);
    }
}

pub(crate) enum BlockingRunner {
    Empty,
    Mono(BlockingRunnerMono),
    Pool(BlockingRunnerPool),
}

impl BlockingRunner {
    pub fn new(max_threads: usize, idle_timeout: u64) -> Self {
        match max_threads {
            0 => Self::Empty,
            1 => Self::Mono(BlockingRunnerMono::new()),
            _ => Self::Pool(BlockingRunnerPool::new(max_threads, idle_timeout)),
        }
    }

    #[inline]
    pub fn run<T>(&self, task: T) -> Result<(), channel::SendError<BlockingTask>>
    where
        T: FnOnce(Python) + Send + 'static,
    {
        match self {
            Self::Mono(runner) => runner.run(task),
            Self::Pool(runner) => runner.run(task),
            Self::Empty => Ok(()),
        }
    }
}

pub(crate) struct BlockingRunnerMono {
    queue: channel::Sender<BlockingTask>,
}

impl BlockingRunnerMono {
    pub fn new() -> Self {
        let (qtx, qrx) = channel::unbounded();
        let ret = Self { queue: qtx };
        thread::spawn(move || blocking_worker(qrx));

        ret
    }

    #[inline]
    pub fn run<T>(&self, task: T) -> Result<(), channel::SendError<BlockingTask>>
    where
        T: FnOnce(Python) + Send + 'static,
    {
        self.queue.send(BlockingTask::new(task))
    }
}

pub(crate) struct BlockingRunnerPool {
    queue: channel::Sender<BlockingTask>,
    tq: channel::Receiver<BlockingTask>,
    threads: Arc<atomic::AtomicUsize>,
    tmax: usize,
    idle_timeout: time::Duration,
}

impl BlockingRunnerPool {
    pub fn new(max_threads: usize, idle_timeout: u64) -> Self {
        let (qtx, qrx) = channel::unbounded();
        let ret = Self {
            queue: qtx,
            tq: qrx.clone(),
            // Reserve the first slot before the base worker is scheduled.
            threads: Arc::new(1.into()),
            tmax: max_threads,
            idle_timeout: time::Duration::from_secs(idle_timeout),
        };

        // always spawn the first thread
        thread::spawn(move || blocking_worker(qrx));

        ret
    }

    #[inline(always)]
    fn spawn_thread(&self) {
        // Reserve capacity before asking the OS to schedule a new thread.
        // Incrementing inside the new thread lets concurrent submitters all
        // observe a stale worker count and exceed the configured tmax.
        if self
            .threads
            .fetch_update(
                atomic::Ordering::AcqRel,
                atomic::Ordering::Relaxed,
                |current| (current < self.tmax).then_some(current + 1),
            )
            .is_err()
        {
            return;
        }

        let queue = self.tq.clone();
        let thread_count = Arc::clone(&self.threads);
        let timeout = self.idle_timeout;
        if let Err(error) = thread::Builder::new()
            .name("robyn-python-worker".to_owned())
            .spawn(move || {
                blocking_worker_idle(queue, timeout);
                thread_count.fetch_sub(1, atomic::Ordering::AcqRel);
            })
        {
            // Release the reserved slot if the OS could not create the worker.
            self.threads.fetch_sub(1, atomic::Ordering::AcqRel);
            log::error!("Failed to spawn Python worker thread: {error}");
        }
    }

    #[inline]
    pub fn run<T>(&self, task: T) -> Result<(), channel::SendError<BlockingTask>>
    where
        T: FnOnce(Python) + Send + 'static,
    {
        self.queue.send(BlockingTask::new(task))?;
        if self.queue.len() > 1 {
            self.spawn_thread();
        }
        Ok(())
    }
}

fn blocking_worker(queue: channel::Receiver<BlockingTask>) {
    Python::attach(|py| {
        while let Ok(task) = py.detach(|| queue.recv()) {
            task.run(py);
        }
    });
}

fn blocking_worker_idle(queue: channel::Receiver<BlockingTask>, timeout: time::Duration) {
    Python::attach(|py| {
        while let Ok(task) = py.detach(|| queue.recv_timeout(timeout)) {
            task.run(py);
        }
    });
}
