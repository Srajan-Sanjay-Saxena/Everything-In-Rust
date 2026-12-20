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

    for i in 0..8 {
        let result = pool.execute(move || {
            println!(
                "Executing task {i} on thread {:?}",
                thread::current().id()
            );

            thread::sleep(Duration::from_secs(2));

            println!("Task {i} finished");
        });

        match result {
            Ok(()) => println!("Task {i} submitted"),

            Err(SubmitError::QueueFull) => {
                println!("Task {i} rejected: queue full");
            }

            Err(SubmitError::PoolDisconnected) => {
                println!("Thread pool disconnected");
            }
        }
    }

    println!("Main thread finished submitting jobs");
}
