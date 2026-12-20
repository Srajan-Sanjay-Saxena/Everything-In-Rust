use std::sync::{mpsc::Receiver, Arc, Mutex};
use std::thread::{self, JoinHandle};

// Every submitted job is a one-time executable closure.
pub type Job = Box<dyn FnOnce() + Send + 'static>;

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
                        println!("Worker {id} received a job");

                        // IMPORTANT: execute outside the Mutex lock.
                        job();

                        println!("Worker {id} completed a job");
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
