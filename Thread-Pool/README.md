# Thread-Pool

A fixed-size thread pool in Rust using only `std`.

## Design

- `PoolConfig { number_of_threads, queue_cap }` configures the pool.
- `ThreadPool::new(config)` stores the thread count, allocates the worker `Vec`, and creates a bounded `sync_channel` for jobs.
- `ThreadPool::spawn_threads()` is where workers get started.
- `ThreadPool::execute(job)` submits a `FnOnce` job with `try_send`. It never blocks and returns `SubmitError::QueueFull` when the queue is full.
- `Worker` (own module, `worker.rs`) owns one OS thread that pulls jobs off the shared queue.
- `Drop` closes the sender, lets workers drain the queue, then joins every thread.

## Layout

```
src/
  main.rs         demo
  thread_pool.rs  PoolConfig, ThreadPool, SubmitError
  worker.rs       Job type, Worker
```

## Status

Work in progress. `spawn_threads` is still a `todo!()`.

Planned: let the submitter get a job's result back through a per-job result channel.
