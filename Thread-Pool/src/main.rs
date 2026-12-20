mod worker;
mod thread_pool; // declare the module (loads thread_pool.rs)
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
