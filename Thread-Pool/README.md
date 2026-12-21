# Thread-Pool

A fixed-size thread pool in Rust using only `std`.

## Design

- `PoolConfig { number_of_threads, queue_cap }` configures the pool.
- `ThreadPool::new(config)` stores the `PoolConfig` and allocates the worker `Vec` with that capacity. It starts nothing.
- `ThreadPool::spawn_threads()` creates the bounded `sync_channel`, stores the sender, and starts one worker per thread. The workers own the receiver. Calling it twice does nothing. `execute` before it returns `SubmitError::NotStarted`.
- `ThreadPool::execute(f)` takes `FnOnce() -> T`, submits it with `try_send`, and returns `Receiver<T>` for the result. It never blocks and returns `SubmitError::QueueFull` when the queue is full.
- `Job` (own module, `job.rs`) holds an id, the executor closure (with the result sender inside it), and a shared `Arc<Mutex<JobInfo>>` with `status` (`Added`, `Processing`, `Failed`, `Success`), `created_at` and `finished_at`. A panic in the closure is caught and marks the job `Failed`.
- `Worker` (own module, `worker.rs`) owns one OS thread that pulls jobs off the shared queue.
- `Drop` closes the sender, lets workers drain the queue, then joins every thread.

Full explanation of every component and why it was built this way: [DESIGN.md](DESIGN.md).

## Layout

```
src/
  main.rs         demo
  thread_pool.rs  PoolConfig, ThreadPool, SubmitError
  job.rs          Job, JobInfo, JobStatus
  worker.rs       Worker
```

## Status

Complete. `JobInfo` is tracked per job but not exposed through `execute` yet.
