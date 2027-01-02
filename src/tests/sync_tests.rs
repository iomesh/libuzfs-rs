use crate::bindings::sys::*;
use crate::context::coroutine::CoroutineFuture;
use crate::context::coroutine_c::{co_sched_yield, co_sleep};
use crate::sync::sync_c::{
    co_cond_broadcast, co_cond_destroy, co_cond_wait, co_mutex_destroy, co_mutex_lock,
    co_mutex_unlock, co_rw_lock_read, co_rw_lock_write, co_rw_unlock,
};
use libc::c_void;
use rand::Rng;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio_test::{assert_pending, assert_ready, task};

struct LockedValue {
    lock: Mutex,
    value: i32,
}

unsafe extern "C" fn mutex_worker(arg: *mut c_void) {
    let value = &mut *(arg as *mut LockedValue);
    co_mutex_lock(&mut value.lock);
    value.value += 1;
    co_mutex_unlock(&mut value.lock);
}

#[tokio::test(flavor = "multi_thread")]
async fn mutex_test() {
    let concurrency = 256;
    for _ in 0..10000 {
        let mut value = LockedValue {
            lock: Mutex::new(),
            value: 0,
        };
        let mut handles = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            let coroutine = CoroutineFuture::new(mutex_worker, &mut value as *mut _ as usize);
            handles.push(tokio::spawn(coroutine));
        }

        for handle in handles {
            handle.await.unwrap();
        }
        assert_eq!(value.value, concurrency as i32);
    }
}

struct RwlockedValue {
    lock: RwLock,
    value: i32,
}

unsafe extern "C" fn rwlock_reader(arg: *mut c_void) {
    let value = &mut *(arg as *mut RwlockedValue);
    co_rw_lock_read(&mut value.lock);
    let orig_val = value.value;
    let duration = timespec {
        tv_sec: 0,
        tv_nsec: 1000000,
    };
    co_sleep(&duration);
    assert_eq!(orig_val, value.value);
    co_rw_unlock(&mut value.lock);
}

unsafe extern "C" fn rwlock_writer(arg: *mut c_void) {
    let value = &mut *(arg as *mut RwlockedValue);
    co_rw_lock_write(&mut value.lock);
    value.value += 1;
    co_rw_unlock(&mut value.lock);
}

#[tokio::test(flavor = "multi_thread")]
async fn rwlock_test() {
    let concurrency = 1024;
    for _ in 0..100 {
        let mut value = RwlockedValue {
            lock: RwLock::new(),
            value: 0,
        };
        let mut handles = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            let coroutine = CoroutineFuture::new(rwlock_writer, &mut value as *mut _ as usize);
            handles.push(tokio::spawn(coroutine));

            let coroutine = CoroutineFuture::new(rwlock_reader, &mut value as *mut _ as usize);
            handles.push(tokio::spawn(coroutine));
        }

        for handle in handles {
            handle.await.unwrap();
        }
        assert_eq!(value.value, concurrency as i32);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rwlock_upgrade_downgrade_test() {
    // Go through the C entry points to check callback registration and
    // the conversion between EBUSY and ZFS's boolean return value.
    extern "C" {
        fn rw_tryupgrade(lock: *mut RwLock) -> i32;
        fn rw_downgrade(lock: *mut RwLock);
    }

    struct Case {
        lock: RwLock,
        queue_writer: bool,
    }

    unsafe extern "C" fn owner(arg: *mut c_void) {
        let case = arg.cast::<Case>();
        let lock = std::ptr::addr_of_mut!((*case).lock);
        co_rw_lock_read(lock);
        assert_eq!(rw_tryupgrade(lock), 0);
        co_sched_yield();

        // The other reader has left. We still hold our original read lock.
        assert_eq!(rw_tryupgrade(lock), 1);
        assert!((*lock).write_held());
        co_sched_yield();

        rw_downgrade(lock);
        assert!(!(*lock).write_held());
        assert!((*lock).read_held());
        if (*case).queue_writer {
            assert_eq!(rw_tryupgrade(lock), 0);
        }
        co_sched_yield();
        co_rw_unlock(lock);
    }

    unsafe extern "C" fn reader(arg: *mut c_void) {
        co_rw_lock_read(arg.cast());
        co_rw_unlock(arg.cast());
    }

    unsafe extern "C" fn writer(arg: *mut c_void) {
        co_rw_lock_write(arg.cast());
        co_rw_unlock(arg.cast());
    }

    crate::uzfs_env_init().await;
    for queue_writer in [false, true] {
        let mut case = Case {
            lock: RwLock::new(),
            queue_writer,
        };
        let mut holder = task::spawn(CoroutineFuture::new(
            owner,
            std::ptr::addr_of_mut!(case) as usize,
        ));
        let arg = std::ptr::addr_of_mut!(case.lock) as usize;
        case.lock.read();
        assert_pending!(holder.poll());
        unsafe { case.lock.unlock() };
        assert_pending!(holder.poll());

        // Poll explicitly to put both readers to sleep before downgrading.
        let mut readers = [(); 2].map(|_| task::spawn(CoroutineFuture::new(reader, arg)));
        for r in &mut readers {
            assert_pending!(r.poll());
        }
        let mut queued = queue_writer.then(|| task::spawn(CoroutineFuture::new(writer, arg)));
        if let Some(w) = &mut queued {
            assert_pending!(w.poll());
            assert!(!case.lock.try_read());
            assert!(!case.lock.try_write());
        }
        assert_pending!(holder.poll());
        if let Some(w) = &mut queued {
            assert!(!w.is_woken());
            assert!(readers.iter().all(|r| !r.is_woken()));
            assert_ready!(holder.poll());
            assert!(w.is_woken());
            assert_ready!(w.poll());
        }
        for r in &mut readers {
            assert!(r.is_woken());
            assert_ready!(r.poll());
        }
        if !queue_writer {
            assert!(case.lock.read_held());
            assert_ready!(holder.poll());
        }
        assert!(!case.lock.read_held());
        unsafe { case.lock.destroy() };
    }
    crate::uzfs_env_fini().await;
}

struct BlockQueue {
    mutex: Mutex,
    cv_pop: CondVar,
    cv_push: CondVar,
    queue: Vec<u64>,
    capacity: usize,
}

impl BlockQueue {
    pub fn new(capacity: usize) -> Self {
        Self {
            mutex: Mutex::new(),
            cv_pop: CondVar {
                futex: Futex::new(0),
            },
            cv_push: CondVar {
                futex: Futex::new(0),
            },
            queue: Vec::with_capacity(capacity),
            capacity,
        }
    }

    pub unsafe fn pop(&mut self) -> u64 {
        co_mutex_lock(&mut self.mutex);
        while self.queue.is_empty() {
            co_cond_wait(&mut self.cv_pop, &mut self.mutex);
        }

        let res = self.queue.pop().unwrap();
        if self.queue.len() + 1 == self.capacity {
            co_cond_broadcast(&mut self.cv_push);
        }
        co_mutex_unlock(&mut self.mutex);

        res
    }

    pub unsafe fn push(&mut self, value: u64) {
        co_mutex_lock(&mut self.mutex);
        while self.queue.len() >= self.capacity {
            assert_eq!(self.queue.len(), self.capacity);
            co_cond_wait(&mut self.cv_push, &mut self.mutex);
        }

        self.queue.push(value);
        if self.queue.len() == 1 {
            co_cond_broadcast(&mut self.cv_pop);
        }
        co_mutex_unlock(&mut self.mutex);
    }
}

impl Drop for BlockQueue {
    fn drop(&mut self) {
        unsafe {
            co_mutex_destroy(&mut self.mutex);
            co_cond_destroy(&mut self.cv_pop);
            co_cond_destroy(&mut self.cv_push);
        }
    }
}

struct BlockQueueTest {
    bq: BlockQueue,
    sum_producer: AtomicU64,
    sum_consumer: AtomicU64,
    // same for producers and consumers
    nops_per_worker: usize,
}

unsafe extern "C" fn block_queue_consumer(queue: *mut c_void) {
    let bq_test = (queue as *mut BlockQueueTest).as_mut().unwrap();
    for _ in 0..bq_test.nops_per_worker {
        let value = bq_test.bq.pop();
        bq_test.sum_producer.fetch_add(value, Ordering::Relaxed);
    }
}

unsafe extern "C" fn block_queue_producer(queue: *mut c_void) {
    let bq_test = (queue as *mut BlockQueueTest).as_mut().unwrap();
    for _ in 0..bq_test.nops_per_worker {
        let value = rand::thread_rng().gen_range(1..(1 << 20));
        bq_test.bq.push(value);
        bq_test.sum_consumer.fetch_add(value, Ordering::Relaxed);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn block_queue_test() {
    let workers = 32;
    let queue_capacity = 20;
    let nops_per_worker = 1 << 10;

    let mut bq_test = BlockQueueTest {
        bq: BlockQueue::new(queue_capacity),
        sum_consumer: AtomicU64::new(0),
        sum_producer: AtomicU64::new(0),
        nops_per_worker,
    };

    let mut handles = Vec::new();
    for _ in 0..workers {
        let coroutine = CoroutineFuture::new(block_queue_producer, &mut bq_test as *mut _ as usize);
        handles.push(tokio::spawn(coroutine));

        let coroutine = CoroutineFuture::new(block_queue_consumer, &mut bq_test as *mut _ as usize);
        handles.push(tokio::spawn(coroutine));
    }

    for handle in handles {
        handle.await.unwrap();
    }

    assert_eq!(
        bq_test.sum_consumer.load(Ordering::Relaxed),
        bq_test.sum_producer.load(Ordering::Relaxed)
    );
}
