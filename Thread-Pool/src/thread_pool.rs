use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{
    mpsc::{self, Receiver, SyncSender, TrySendError},
    Arc, Mutex,
};

use crate::job::Job;
use crate::worker::Worker;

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
    next_job_id: AtomicU64,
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
            next_job_id: AtomicU64::new(0),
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
        let id = self.next_job_id.fetch_add(1, Ordering::Relaxed);
        let job = Job::new(
            id,
            Box::new(move || {
                let result = executor();
                // The caller may have dropped the receiver. That is fine.
                let _ = result_tx.send(result);
            }),
        );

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

        // Wait for all worker threads to finish. Receiving a job's result does
        // not mean its worker is done: the worker still records the job status
        // and runs its shutdown code. See the note at the top of main.rs.
        for worker in self.workers.drain(..) {
            println!("Shutting down worker {}", worker.id);

            if worker.thread.join().is_err() {
                eprintln!("Worker {} panicked", worker.id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn panicking_job_does_not_kill_the_pool() {
        let mut pool = ThreadPool::new(PoolConfig {
            number_of_threads: 1,
            queue_cap: 4,
        });
        pool.spawn_threads();

        let bad = pool.execute(|| -> i32 { panic!("boom") }).unwrap();
        let good = pool.execute(|| 7).unwrap();

        assert!(bad.recv().is_err());
        assert_eq!(good.recv().unwrap(), 7);
    }
}
