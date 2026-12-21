# Thread-Pool: design and reasoning

This document explains what each part of the pool is, which Rust tools it uses, and why it was built that way. It uses only the standard library.

## 1. What problem a thread pool solves

Spawning one OS thread per task is expensive and unbounded. A thousand tasks means a thousand threads. A pool starts a fixed number of worker threads once. Tasks wait in a queue, and workers take them one at a time.

This pool adds three things on top of the basic design:

- A **bounded queue**, so a flood of tasks is refused instead of eating memory.
- A **result channel per job**, so the submitter can get the return value back.
- **Job tracking**: an id, a status and timestamps for every job.

## 2. Files

```
src/
  main.rs         demo and explanatory notes
  thread_pool.rs  PoolConfig, ThreadPool, SubmitError, Drop, tests
  job.rs          Job, JobInfo, JobStatus
  worker.rs       Worker
```

Each type lives in its own module so every file has one job. `main.rs` declares them with `mod job; mod worker; mod thread_pool;`.

## 3. How a job flows

```
caller                    ThreadPool                  Worker thread
  |                           |                            |
  | execute(closure) -------> |                            |
  |                           | make result channel (tx,rx)|
  |                           | wrap closure + tx into Job |
  |                           | try_send(job) ---queue---> |
  | <---- Receiver<T> ------- |                            | recv() takes job
  |                           |                            | job.run()
  | rx.recv() blocks ...      |                            |   status = Processing
  |                           |                            |   run closure
  | <------------------------------ result via tx -------- |   status = Success/Failed
```

1. `execute` creates a fresh `mpsc::channel::<T>()` for this job.
2. It wraps the user's closure and the result sender into one plain closure: run the user's code, then send the result.
3. It builds a `Job` with a new id and puts it on the bounded queue with `try_send`.
4. It returns the result `Receiver<T>` to the caller straight away.
5. A worker takes the job off the queue and runs it. The result goes to the caller through the channel.

## 4. Components

### 4.1 `PoolConfig`

```rust
pub struct PoolConfig { pub number_of_threads: usize, pub queue_cap: usize }
```

The settings are grouped in one struct. `ThreadPool::new` takes the struct, so adding a setting later does not change the function signature. `ThreadPool` stores the whole config as one field.

### 4.2 `ThreadPool`

Fields:

| Field | Type | Why |
| --- | --- | --- |
| `config` | `PoolConfig` | Thread count and queue capacity. |
| `workers` | `Vec<Worker>` | Owns the worker threads so `Drop` can join them. Allocated with `Vec::with_capacity(number_of_threads)`. |
| `next_job_id` | `AtomicU64` | Hands out unique job ids. `execute` takes `&self`, so the counter must change without `&mut`. An atomic does that with no lock. |
| `sender` | `Option<SyncSender<Job>>` | The sending end of the job queue. It is `None` before `spawn_threads`, and `Drop` takes it out to close the queue. |

The pool does not store the receiver. The workers own it.

**`new(config)`** only stores the config and allocates the `Vec`. It starts nothing and creates no queue. This lets the caller decide when the workers start.

**`spawn_threads(&mut self)`** is where everything starts:

1. If workers already exist, it returns. Calling it twice does nothing.
2. It creates the bounded queue with `mpsc::sync_channel(queue_cap)`.
3. It wraps the receiver in `Arc<Mutex<_>>`.
4. It starts one `Worker` per thread, giving each a clone of the `Arc`.
5. It stores the sender.

**`execute(&self, executor)`**:

```rust
pub fn execute<F, T>(&self, executor: F) -> Result<Receiver<T>, SubmitError>
where F: FnOnce() -> T + Send + 'static, T: Send + 'static
```

- `FnOnce`: a job runs exactly once, so it may consume what it captures.
- `Send`: the closure moves to another thread.
- `'static`: the closure must not borrow from the caller's stack, since the caller may return before the job runs.
- `T: Send + 'static`: the result is sent back across threads.

It uses `try_send`, not `send`. `try_send` never blocks. If the queue is full, the caller gets `Err(QueueFull)` immediately and can retry, drop the task or slow down. This is back-pressure.

**`SubmitError`**:

- `QueueFull`: the queue is at capacity.
- `PoolDisconnected`: the workers are gone.
- `NotStarted`: `spawn_threads` has not been called yet, so there is no queue.

**`Drop`** (graceful shutdown):

1. `drop(self.sender.take())` closes the queue.
2. Workers finish the jobs already queued. When the queue is empty, `recv()` returns `Err`.
3. `worker.thread.join()` waits for each worker to finish.

### 4.3 `Worker`

```rust
pub struct Worker { pub id: usize, pub thread: JoinHandle<()> }
```

One `Worker` is one OS thread. The thread runs a loop:

```rust
let message = { let receiver = receiver.lock().unwrap(); receiver.recv() };
match message {
    Ok(job) => { job.run(); }
    Err(_)  => break,
}
```

- The receiver is behind `Arc<Mutex<Receiver<Job>>>`. `std::sync::mpsc` allows only one `Receiver` (multi-producer, single-consumer). To let several workers read from one queue, they share it through a `Mutex`, and `Arc` gives each worker its own handle.
- The lock is taken only to call `recv()`, in its own block. The block ends before the job runs, so the guard is dropped. **Jobs run outside the lock.** If the job ran while the lock was held, only one job could run at a time and the pool would be sequential.
- `Err(_)` from `recv()` means the queue is closed and empty. The worker prints its shutdown message and `break`s, and the thread ends.

### 4.4 `Job`

```rust
pub struct Job {
    id: JobId,
    executor: Box<dyn FnOnce() + Send + 'static>,
    info: Arc<Mutex<JobInfo>>,
}
```

**Why `executor` is a plain `FnOnce()` and not a typed struct:** different jobs return different types (`i32`, `String`, `()`). The queue holds one type, `Job`. If `Job` stored a `Sender<T>`, `Job` itself would need a `T`, and jobs with different `T` could not share a queue. So the result `Sender<T>` is captured inside the closure in `execute`, and the type is erased behind `Box<dyn FnOnce()>`. The caller keeps the typed `Receiver<T>`.

**`JobInfo`** holds the live state:

- `id`
- `status: JobStatus`
- `created_at: SystemTime`
- `finished_at: Option<SystemTime>`, which is `None` until the job ends.

It sits behind `Arc<Mutex<_>>` so a handle can later be read from another thread while the worker updates it.

**`JobStatus`**: `Added` (queued), `Processing` (a worker is running it), `Success`, `Failed` (the closure panicked).

**`Job::run(self)`**:

1. Sets the status to `Processing`. The lock is held only for that statement.
2. Runs the closure inside `catch_unwind(AssertUnwindSafe(...))`. A panic is caught here, so the worker thread survives and keeps taking jobs. This is what makes `Failed` possible.
3. In a short block, sets the final status and `finished_at`, and computes the total time. The block drops the lock guard immediately.

The closure is never run while a lock is held, so a slow job cannot block anyone who reads its status.

If a job panics, the result sender inside it is dropped without sending. The caller's `rx.recv()` then returns `Err` instead of hanging forever.

## 5. Why each tool was chosen

| Tool | Where | Why |
| --- | --- | --- |
| `thread::spawn` | `Worker` | Fixed set of OS threads, started once. |
| `mpsc::sync_channel` | job queue | Bounded, so the queue cannot grow without limit. |
| `try_send` | `execute` | Never blocks the submitter. A full queue becomes an error. |
| `mpsc::channel` | per-job result | One-shot path from the worker back to the submitter. |
| `Arc<Mutex<Receiver>>` | workers | `mpsc` has a single receiver, and the workers must share it. |
| `Box<dyn FnOnce() + Send>` | `Job` | Stores closures of different types in one queue. |
| `AtomicU64` | job ids | Unique ids from `&self` with no lock. |
| `Arc<Mutex<JobInfo>>` | `Job` | Shared status that outside code can read later. |
| `catch_unwind` | `Job::run` | One panicking job cannot kill a worker. |
| `Option<SyncSender>` + `take()` | `Drop` | `Drop` only has `&mut self`, so `take()` moves the sender out so it can be dropped. |
| `JoinHandle::join` | `Drop` | Waits until every worker has fully finished. |

## 6. Shutdown and why `join` is still needed

A channel closes when every sender is dropped. Rust has no `close()` for `std::sync::mpsc`. `Drop` takes the one sender out of its `Option` and drops it. Workers then drain what is queued, see `recv()` return `Err`, and exit their loops.

Receiving a job's result does not mean its worker is done. After the closure sends the result, `Job::run` still records the status and `finished_at`, and the worker still runs its shutdown code after the loop. When `main` returns, the process exits and kills any thread still running. `join()` makes `drop` wait until every worker's closure has returned. When `drop` finishes, every accepted job has run and no worker threads remain.

`workers.drain(..)` is used because `join()` takes the `JoinHandle` by value, and `Drop` only has `&mut self`. `drain(..)` moves each `Worker` out of the `Vec`.

## 7. Known limits

- Idle workers take turns on one `Mutex<Receiver>`. Pools like `rayon` or `crossbeam` use work stealing or a multi-consumer channel to avoid that.
- `JobInfo` is tracked, but `execute` returns only the result `Receiver<T>`. A read-only handle for reading the status is a possible extension, possibly with `RwLock` so many readers can read at once while only the worker writes.
- A job that panics does not return the panic message. The caller sees `Err` from `recv()`.
- The pool cannot be resized, and queued jobs cannot be cancelled.

## 8. Tests

- `panicking_job_does_not_kill_the_pool`: a job that panics gives `Err` on its receiver, and the next job on the same single worker still runs.

Run with `cargo test`. Run the demo with `cargo run`.
