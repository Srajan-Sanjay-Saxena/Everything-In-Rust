use std::sync::{
    mpsc::{self, Receiver, SyncSender, TrySendError},
    Arc, Mutex,
};

use crate::worker::{Job, Worker};

#[derive(Debug)]
pub enum SubmitError {
    QueueFull,
    PoolDisconnected,
    NotStarted,
}

pub struct PoolConfig {
    pub number_of_threads: usize,
    pub queue_cap: usize,
}

pub struct ThreadPool {
    config: PoolConfig,
    workers: Vec<Worker>,
    // None until spawn_threads() creates the queue.
    sender: Option<SyncSender<Job>>,
}

impl ThreadPool {
    // Only prepares the pool. No queue and no threads exist yet.
    pub fn new(config: PoolConfig) -> Self {
        assert!(config.number_of_threads > 0);
        assert!(config.queue_cap > 0);

        Self {
            workers: Vec::with_capacity(config.number_of_threads),
            config,
            sender: None,
        }
    }

    // Creates the bounded queue and starts the workers.
    // The receiver is never stored in the pool. The workers own it.
    pub fn spawn_threads(&mut self) {
        // Calling it twice must not create extra workers.
        if !self.workers.is_empty() {
            return;
        }

        let (sender, receiver) = mpsc::sync_channel::<Job>(self.config.queue_cap);

        // std::sync::mpsc has one Receiver.
        // Arc + Mutex allows multiple workers to share it.
        let receiver = Arc::new(Mutex::new(receiver));

        for id in 0..self.config.number_of_threads {
            self.workers.push(Worker::new(id, Arc::clone(&receiver)));
        }

        self.sender = Some(sender);
    }

    // Submit a job without blocking if the queue is full.
    // The returned Receiver yields the job's result once a worker finishes it.
    pub fn execute<F, T>(&self, executor: F) -> Result<Receiver<T>, SubmitError>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let (result_tx, result_rx) = mpsc::channel::<T>();

        // The worker only sees a plain FnOnce(). The result channel
        // is captured inside this closure.
        let job: Job = Box::new(move || {
            let result = executor();
            // The caller may have dropped the receiver. That is fine.
            let _ = result_tx.send(result);
        });

        let sender = self
            .sender
            .as_ref()
            .ok_or(SubmitError::NotStarted)?;

        match sender.try_send(job) {
            Ok(()) => Ok(result_rx),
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
