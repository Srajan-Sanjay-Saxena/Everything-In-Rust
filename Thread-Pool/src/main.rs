// Q: We block on rx.recv() for every job, so every job is already done.
//    Why does the pool still join() the worker threads in Drop?
//
// A: Receiving a result only means the closure finished. The worker thread
//    is still alive and has work left to do:
//      - after sending the result, Job::run records the status and
//        finished_at, and the worker logs it;
//      - after the queue closes, the worker runs its shutdown code
//        (logging, cleanup) before its thread returns.
//    When main returns, the process exits and kills any thread still running.
//    Without join(), that code could be cut off. join() blocks until each
//    worker's closure has fully returned, so when drop() finishes, every
//    accepted job has run and every worker has cleaned up.
//    Jobs whose Receiver was dropped or never read are covered the same way.

mod job;
mod thread_pool; // declare the module (loads thread_pool.rs)
mod worker;
use std::thread;
use std::time::Duration;
use thread_pool::*; // import everything public from it

fn main() {
    let mut pool = ThreadPool::new(PoolConfig {
        number_of_threads: 3,
        queue_cap: 5,
    });
    pool.spawn_threads();

    let mut handles = Vec::new();

    for i in 0..8 {
        let result = pool.execute(move || {
            println!(
                "Executing task {i} on thread {:?}",
                thread::current().id()
            );

            thread::sleep(Duration::from_secs(2));

            i * 10
        });

        match result {
            Ok(rx) => {
                println!("Task {i} submitted");
                handles.push((i, rx));
            }

            Err(SubmitError::QueueFull) => {
                println!("Task {i} rejected: queue full");
            }

            Err(SubmitError::PoolDisconnected) => {
                println!("Thread pool disconnected");
            }

            Err(SubmitError::NotStarted) => {
                println!("Thread pool not started: call spawn_threads()");
            }
        }
    }

    println!("Main thread finished submitting jobs");

    // Wait for each accepted job's result.
    for (i, rx) in handles {
        match rx.recv() {
            Ok(value) => println!("Task {i} result: {value}"),
            Err(_) => println!("Task {i} result lost"),
        }
    }
}
