use std::sync::{mpsc::Receiver, Arc, Mutex};
use std::thread::{self, JoinHandle};

use crate::job::Job;

// One Worker represents one actual OS thread.
pub struct Worker {
    pub id: usize,
    pub thread: JoinHandle<()>,
}

impl Worker {
    pub fn new(id: usize, receiver: Arc<Mutex<Receiver<Job>>>) -> Self {
        let thread = thread::spawn(move || {
            loop {
                // Receive one job from the shared queue.
                let message = {
                    let receiver = receiver.lock().unwrap();
                    receiver.recv()
                };

                match message {
                    Ok(job) => {
                        let job_id = job.id();
                        println!("Worker {id} received job {job_id}");

                        // IMPORTANT: execute outside the Mutex lock.
                        let (status, total) = job.run();

                        println!("Worker {id} finished job {job_id}: {status:?} after {total:?}");
                    }

                    Err(_) => {
                        println!("Worker {id} shutting down");
                        break;
                    }
                }
            }
        });

        Self { id, thread }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;

    fn queue(cap: usize) -> (mpsc::SyncSender<Job>, Arc<Mutex<Receiver<Job>>>) {
        let (tx, rx) = mpsc::sync_channel::<Job>(cap);
        (tx, Arc::new(Mutex::new(rx)))
    }

    #[test]
    fn worker_runs_every_job_then_exits_when_queue_closes() {
        let (tx, rx) = queue(8);
        let worker = Worker::new(0, rx);
        let counter = Arc::new(AtomicUsize::new(0));

        for id in 0..3 {
            let counter = Arc::clone(&counter);
            let job = Job::new(
                id,
                Box::new(move || {
                    counter.fetch_add(1, Ordering::SeqCst);
                }),
            );
            tx.send(job).unwrap();
        }

        // Closing the queue is what makes the worker's loop end.
        drop(tx);
        worker.thread.join().unwrap();

        assert_eq!(counter.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn worker_keeps_running_after_a_job_panics() {
        let (tx, rx) = queue(8);
        let worker = Worker::new(0, rx);
        let counter = Arc::new(AtomicUsize::new(0));

        tx.send(Job::new(0, Box::new(|| panic!("boom")))).unwrap();

        let counter_in_job = Arc::clone(&counter);
        tx.send(Job::new(
            1,
            Box::new(move || {
                counter_in_job.fetch_add(1, Ordering::SeqCst);
            }),
        ))
        .unwrap();

        drop(tx);
        // join() is Ok only if the worker thread itself did not panic.
        assert!(worker.thread.join().is_ok());
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }
}
