use std::sync::mpsc::{self, SyncSender, TrySendError};

use crate::worker::{Job, Worker};

#[derive(Debug)]
pub enum SubmitError {
    QueueFull,
    PoolDisconnected,
}

pub struct PoolConfig {
    pub number_of_threads: usize,
    pub queue_cap: usize,
}

pub struct ThreadPool {
    number_of_threads: usize,
    workers: Vec<Worker>,
    sender: Option<SyncSender<Job>>,
}

impl ThreadPool {
    // Only prepares the pool. No threads are running yet.
    pub fn new(config: PoolConfig) -> Self {
        assert!(config.number_of_threads > 0);
        assert!(config.queue_cap > 0);

        // Create bounded queue.
        let (sender, _receiver) = mpsc::sync_channel::<Job>(config.queue_cap);

        Self {
            number_of_threads: config.number_of_threads,
            workers: Vec::with_capacity(config.number_of_threads),
            sender: Some(sender),
        }
    }

    // Starts the workers. Body to be decided.
    pub fn spawn_threads(&mut self) {
        // Calling it twice must not create extra workers.
        if !self.workers.is_empty() {
            return;
        }

        todo!("spawn {} workers", self.number_of_threads);
    }

    // Submit a job without blocking if the queue is full.
    pub fn execute<F>(&self, job: F) -> Result<(), SubmitError>
    where
        F: FnOnce() + Send + 'static,
    {
        let job: Job = Box::new(job);

        let sender = self
            .sender
            .as_ref()
            .ok_or(SubmitError::PoolDisconnected)?;

        match sender.try_send(job) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err(SubmitError::QueueFull),
            Err(TrySendError::Disconnected(_)) => Err(SubmitError::PoolDisconnected),
        }
    }
}

// Graceful shutdown.
impl Drop for ThreadPool {
    fn drop(&mut self) {
        // Close the sending side.
        // Workers will finish buffered jobs, then recv() returns Err.
        drop(self.sender.take());

        // Wait for all worker threads to finish.
        for worker in self.workers.drain(..) {
            println!("Shutting down worker {}", worker.id);

            if worker.thread.join().is_err() {
                eprintln!("Worker {} panicked", worker.id);
            }
        }
    }
}
