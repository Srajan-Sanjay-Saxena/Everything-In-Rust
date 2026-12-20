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
