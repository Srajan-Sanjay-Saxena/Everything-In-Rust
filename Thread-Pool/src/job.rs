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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn new_job_starts_as_added() {
        let job = Job::new(7, Box::new(|| {}));
        let info = job.info();
        let info = info.lock().unwrap();

        assert_eq!(job.id(), 7);
        assert_eq!(info.id, 7);
        assert_eq!(info.status, JobStatus::Added);
        assert!(info.finished_at.is_none());
    }

    #[test]
    fn run_executes_the_closure_and_marks_success() {
        let ran = Arc::new(AtomicBool::new(false));
        let ran_in_job = Arc::clone(&ran);

        let job = Job::new(
            1,
            Box::new(move || ran_in_job.store(true, Ordering::SeqCst)),
        );
        let info = job.info();

        let (status, _) = job.run();

        assert!(ran.load(Ordering::SeqCst));
        assert_eq!(status, JobStatus::Success);

        let info = info.lock().unwrap();
        assert_eq!(info.status, JobStatus::Success);
        assert!(info.finished_at.is_some());
        assert!(info.finished_at.unwrap() >= info.created_at);
    }

    #[test]
    fn run_marks_a_panicking_job_as_failed() {
        let job = Job::new(2, Box::new(|| panic!("boom")));
        let info = job.info();

        let (status, _) = job.run();

        assert_eq!(status, JobStatus::Failed);

        let info = info.lock().unwrap();
        assert_eq!(info.status, JobStatus::Failed);
        assert!(info.finished_at.is_some());
    }
}
