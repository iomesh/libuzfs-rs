use super::coroutine::CoroutineFuture;
use super::coroutine_c::enter_background_rt;
use crate::bindings::sys;
use dashmap::{mapref::entry::Entry, DashMap};
use libc::c_void;
use once_cell::sync::OnceCell;
use std::ffi::CStr;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{oneshot, Semaphore};
use tokio::time::{sleep_until, Instant};
use tokio_util::sync::CancellationToken;
use tokio_util::task::{task_tracker::TaskTrackerToken, TaskTracker};

static TASKQ_KEY: OnceCell<u32> = OnceCell::new();
static NEXT_TASK_ID: AtomicU64 = AtomicU64::new(1);

type Callback = unsafe extern "C" fn(*mut c_void);

struct Task {
    waiters: Vec<oneshot::Sender<bool>>,
    _token: TaskTrackerToken,
    cancel_token: CancellationToken,
}

impl Task {
    fn new(tracker: TaskTrackerToken) -> Self {
        Self {
            waiters: Vec::new(),
            _token: tracker,
            cancel_token: CancellationToken::new(),
        }
    }

    fn subscribe(&mut self) -> oneshot::Receiver<bool> {
        let (tx, rx) = oneshot::channel();
        self.waiters.push(tx);
        rx
    }

    fn finish(self, cancelled: bool) {
        for waiter in self.waiters {
            let _ = waiter.send(cancelled);
        }
    }
}

struct TaskQueue {
    tracker: TaskTracker,
    task_map: Arc<DashMap<u64, Task>>,
    concurrency_permits: Arc<Semaphore>,
}

impl TaskQueue {
    fn new(name: &str, max_concurrency: i32) -> Box<Self> {
        assert!(max_concurrency > 0, "invalid concurrency for {name}");
        let tracker = TaskTracker::new();
        // A closed tracker still accepts tokens, but wakes all waiters at zero.
        tracker.close();
        Box::new(Self {
            tracker,
            task_map: Arc::new(DashMap::new()),
            concurrency_permits: Arc::new(Semaphore::new(max_concurrency as usize)),
        })
    }

    async fn execute(tq: usize, func: Callback, arg: usize) {
        let key = *TASKQ_KEY.get_or_init(|| CoroutineFuture::create_key(None));
        let mut coroutine = CoroutineFuture::new(func, arg);
        coroutine.set_specific(key, tq as *mut c_void);
        coroutine.await;
    }

    // ZIO and dbuf entries need queue-wide draining only. Register before
    // spawning so even work that hasn't reached the semaphore is counted.
    fn dispatch_ent(&self, func: Option<Callback>, arg: *mut c_void) {
        let token = self.tracker.token();
        let permits = self.concurrency_permits.clone();
        let tq = self as *const _ as usize;
        let arg = arg as usize;
        tokio::spawn(async move {
            let _token = token;
            let _permit = permits.acquire().await.unwrap();
            Self::execute(tq, func.unwrap(), arg).await;
        });
    }

    fn dispatch(&self, func: Option<Callback>, arg: *mut c_void) -> u64 {
        self.enqueue(func.unwrap(), arg as usize, None)
    }

    fn delay_dispatch(&self, func: Option<Callback>, arg: *mut c_void, timeout: Duration) -> u64 {
        // The submitting runtime may not have a timer driver. Use the same
        // long-lived runtime as the ZFS background threads for delayed work.
        let _guard = enter_background_rt();
        self.enqueue(func.unwrap(), arg as usize, Some(Instant::now() + timeout))
    }

    fn enqueue(&self, func: Callback, arg: usize, deadline: Option<Instant>) -> u64 {
        let id = NEXT_TASK_ID.fetch_add(1, Relaxed);
        let tq = self as *const _ as usize;
        let permits = self.concurrency_permits.clone();
        let tasks = self.task_map.clone();
        // Publish the handle under the same shard lock used to claim or cancel
        // this task. No map guard may be held across an await.
        let token = self
            .task_map
            .entry(id)
            .or_insert(Task::new(self.tracker.token()))
            .cancel_token
            .clone();
        tokio::spawn(async move {
            let fut = async {
                if let Some(deadline) = deadline {
                    sleep_until(deadline).await;
                }
                permits.acquire().await.unwrap()
            };

            let cancelled = if let Some(_permit) = token.run_until_cancelled(fut).await {
                Self::execute(tq, func, arg).await;
                false
            } else {
                true
            };
            tasks.remove(&id).unwrap().1.finish(cancelled);
        });
        id
    }

    async fn wait_id(&self, id: u64) {
        let waiter = self.task_map.get_mut(&id).map(|mut task| task.subscribe());
        if let Some(waiter) = waiter {
            let _ = waiter.await;
        }
    }

    async fn cancel_task(&self, id: u64) -> i32 {
        let waiter = match self.task_map.entry(id) {
            Entry::Vacant(_) => return libc::ENOENT,
            Entry::Occupied(mut entry) => {
                entry.get().cancel_token.cancel();
                entry.get_mut().subscribe()
            }
        };
        // A running callback owns its C argument until it returns.
        if waiter.await.unwrap() {
            0
        } else {
            libc::EBUSY
        }
    }

    async fn wait(&self) {
        while !self.tracker.is_empty() {
            self.tracker.wait().await;
        }
    }
}

pub(crate) unsafe extern "C" fn taskq_create(
    tq_name: *const libc::c_char,
    nthreads: i32,
) -> *mut c_void {
    let tq_name = CStr::from_ptr(tq_name);
    let tq = TaskQueue::new(&tq_name.to_string_lossy(), nthreads);
    Box::into_raw(tq) as *mut _
}

pub(crate) unsafe extern "C" fn taskq_dispatch(
    tq: *const c_void,
    func: Option<unsafe extern "C" fn(arg1: *mut c_void)>,
    arg: *mut c_void,
    flag: u32,
) -> u64 {
    let tq = &*(tq as *const TaskQueue);
    if flag & sys::UZFS_TASKQ_NO_ID != 0 {
        tq.dispatch_ent(func, arg);
        return 0;
    }
    tq.dispatch(func, arg)
}

pub(crate) unsafe extern "C" fn taskq_delay_dispatch(
    tq: *const c_void,
    func: Option<unsafe extern "C" fn(arg1: *mut c_void)>,
    arg: *mut c_void,
    timeout: *const sys::timespec,
) -> u64 {
    let timeout = &*timeout;
    let timeout = Duration::new(timeout.tv_sec as u64, timeout.tv_nsec as u32);
    let tq = &*(tq as *const TaskQueue);
    tq.delay_dispatch(func, arg, timeout)
}

pub(crate) unsafe extern "C" fn taskq_is_member(_: *const c_void, _: u64) -> i32 {
    unreachable!("taskq_is_member not supported");
}

pub(crate) unsafe extern "C" fn taskq_of_curthread() -> *mut c_void {
    let tq_key = *TASKQ_KEY.get_or_init(|| CoroutineFuture::create_key(None));
    CoroutineFuture::tls_coroutine().get_specific(tq_key)
}

pub(crate) unsafe extern "C" fn taskq_wait(tq: *const c_void) {
    let tq = &*(tq as *const TaskQueue);
    if !tq.tracker.is_empty() {
        CoroutineFuture::poll_until_ready(tq.wait());
    }
}

pub(crate) unsafe extern "C" fn taskq_destroy(tq: *const c_void) {
    taskq_wait(tq);
    drop(Box::from_raw(tq as *mut TaskQueue));
}

pub(crate) unsafe extern "C" fn taskq_wait_id(tq: *const c_void, id: u64) {
    let tq = &*(tq as *const TaskQueue);
    CoroutineFuture::poll_until_ready(tq.wait_id(id));
}

pub(crate) unsafe extern "C" fn taskq_cancel_id(tq: *const c_void, id: u64) -> i32 {
    let tq = &*(tq as *const TaskQueue);
    CoroutineFuture::poll_until_ready(tq.cancel_task(id))
}

pub(crate) unsafe extern "C" fn taskq_is_empty(tq: *const c_void) -> i32 {
    let tq = &*(tq as *const TaskQueue);
    tq.tracker.is_empty() as i32
}

pub(crate) unsafe extern "C" fn taskq_nalloc(tq: *const c_void) -> i32 {
    let tq = &*(tq as *const TaskQueue);
    tq.tracker.len() as i32
}
