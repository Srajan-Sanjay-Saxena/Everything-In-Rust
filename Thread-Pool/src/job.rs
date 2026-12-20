use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

pub type JobId = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobStatus {
    Added,
    Processing,
    Failed,
    Success,
}

// Shared view of a job. Wrapped in Arc<Mutex<..>> so it can be read
// from outside the worker while the job runs.
#[derive(Debug)]
pub struct JobInfo {
    #[allow(dead_code)] // read by outside observers later
    pub id: JobId,
    pub status: JobStatus,
    pub created_at: SystemTime,
    pub finished_at: Option<SystemTime>,
}

pub struct Job {
    id: JobId,
    // The user's closure plus the result sender. The sender lives inside
    // the closure, so Job does not depend on the result type T.
    executor: Box<dyn FnOnce() + Send + 'static>,
    info: Arc<Mutex<JobInfo>>,
}

impl Job {
    pub fn new(id: JobId, executor: Box<dyn FnOnce() + Send + 'static>) -> Self {
        let info = Arc::new(Mutex::new(JobInfo {
            id,
            status: JobStatus::Added,
            created_at: SystemTime::now(),
            finished_at: None,
        }));

        Self { id, executor, info }
    }

    pub fn id(&self) -> JobId {
        self.id
    }

    // Handle for reading the job's status from another thread.
    #[allow(dead_code)]
    pub fn info(&self) -> Arc<Mutex<JobInfo>> {
        Arc::clone(&self.info)
    }

    // Runs the job. A panic inside the executor is caught, so the worker
    // thread survives and the job is marked Failed.
    // Returns the final status and the time since the job was created.
    pub fn run(self) -> (JobStatus, Duration) {
        self.info.lock().unwrap().status = JobStatus::Processing;

        let outcome = catch_unwind(AssertUnwindSafe(self.executor));

        let status = if outcome.is_ok() {
            JobStatus::Success
        } else {
            JobStatus::Failed
        };

        // The lock guard is dropped at the end of this block.
        let total = {
            let mut info = self.info.lock().unwrap();
            let finished_at = SystemTime::now();
            info.status = status;
            info.finished_at = Some(finished_at);

            finished_at
                .duration_since(info.created_at)
                .unwrap_or_default()
        };

        (status, total)
    }
}
