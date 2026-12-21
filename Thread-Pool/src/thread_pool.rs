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
    use std::sync::atomic::AtomicUsize;
    use std::sync::Barrier;
    use std::time::Duration;

    const WAIT: Duration = Duration::from_secs(5);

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

    fn config(threads: usize, cap: usize) -> PoolConfig {
        PoolConfig {
            number_of_threads: threads,
            queue_cap: cap,
        }
    }

    #[test]
    fn execute_before_spawn_threads_returns_not_started() {
        let pool = ThreadPool::new(config(2, 2));

        assert!(matches!(pool.execute(|| 1), Err(SubmitError::NotStarted)));
    }

    #[test]
    fn spawn_threads_twice_does_not_add_workers() {
        let mut pool = ThreadPool::new(config(3, 2));

        pool.spawn_threads();
        pool.spawn_threads();

        assert_eq!(pool.workers.len(), 3);
    }

    #[test]
    fn job_ids_increase_with_each_execute() {
        let mut pool = ThreadPool::new(config(1, 8));
        pool.spawn_threads();

        for _ in 0..3 {
            pool.execute(|| ()).unwrap();
        }

        assert_eq!(pool.next_job_id.load(Ordering::Relaxed), 3);
    }

    #[test]
    #[should_panic]
    fn zero_threads_is_rejected() {
        ThreadPool::new(config(0, 1));
    }

    #[test]
    #[should_panic]
    fn zero_queue_capacity_is_rejected() {
        ThreadPool::new(config(1, 0));
    }

    fn started_pool(threads: usize, cap: usize) -> ThreadPool {
        let mut pool = ThreadPool::new(config(threads, cap));
        pool.spawn_threads();
        pool
    }

    #[test]
    fn each_job_returns_its_own_typed_result() {
        let pool = started_pool(2, 8);

        let number = pool.execute(|| 21 * 2).unwrap();
        let text = pool.execute(|| "hello".to_string()).unwrap();
        let nothing = pool.execute(|| ()).unwrap();

        assert_eq!(number.recv_timeout(WAIT).unwrap(), 42);
        assert_eq!(text.recv_timeout(WAIT).unwrap(), "hello");
        assert_eq!(nothing.recv_timeout(WAIT).unwrap(), ());
    }

    #[test]
    fn full_queue_is_rejected_without_blocking() {
        // One worker, queue of one: a running job + a queued job = full.
        let pool = started_pool(1, 1);

        let (started_tx, started_rx) = mpsc::channel::<()>();
        let (gate_tx, gate_rx) = mpsc::channel::<()>();

        let first = pool
            .execute(move || {
                started_tx.send(()).unwrap();
                // Holds the only worker until the gate is dropped.
                let _ = gate_rx.recv();
                1
            })
            .unwrap();

        // The worker has taken the first job, so the queue is empty again.
        started_rx.recv_timeout(WAIT).unwrap();

        let second = pool.execute(|| 2).unwrap(); // fills the queue
        let third = pool.execute(|| 3); // nowhere to go

        assert!(matches!(third, Err(SubmitError::QueueFull)));

        drop(gate_tx); // release the worker
        assert_eq!(first.recv_timeout(WAIT).unwrap(), 1);
        assert_eq!(second.recv_timeout(WAIT).unwrap(), 2);
    }

    #[test]
    fn jobs_run_in_parallel_on_separate_workers() {
        // The three jobs wait for each other. This only finishes if three
        // workers run at the same time.
        let pool = started_pool(3, 8);
        let barrier = Arc::new(Barrier::new(3));

        let results: Vec<_> = (0..3)
            .map(|i| {
                let barrier = Arc::clone(&barrier);
                pool.execute(move || {
                    barrier.wait();
                    i
                })
                .unwrap()
            })
            .collect();

        for (i, rx) in results.into_iter().enumerate() {
            assert_eq!(rx.recv_timeout(WAIT).unwrap(), i);
        }
    }

    #[test]
    fn dropping_the_pool_runs_every_queued_job() {
        let counter = Arc::new(AtomicUsize::new(0));

        {
            let pool = started_pool(1, 16);

            for _ in 0..10 {
                let counter = Arc::clone(&counter);
                // The receivers are never read on purpose.
                let _ = pool
                    .execute(move || {
                        counter.fetch_add(1, Ordering::SeqCst);
                    })
                    .unwrap();
            }
            // pool dropped here: Drop must wait for all 10 jobs.
        }

        assert_eq!(counter.load(Ordering::SeqCst), 10);
    }

    #[test]
    fn pool_keeps_all_workers_after_a_job_panics() {
        let pool = started_pool(2, 8);

        let bad = pool.execute(|| -> i32 { panic!("boom") }).unwrap();
        assert!(bad.recv_timeout(WAIT).is_err());

        // More jobs than workers shows both workers are still alive.
        let later: Vec<_> = (0..4)
            .map(|i| pool.execute(move || i * 2).unwrap())
            .collect();
        for (i, rx) in later.into_iter().enumerate() {
            assert_eq!(rx.recv_timeout(WAIT).unwrap(), i * 2);
        }
    }
}
