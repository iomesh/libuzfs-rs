use std::{
    io::{Error, ErrorKind, Result},
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[cfg(any(test, feature = "local-loop-no-multihost"))]
use std::os::{fd::AsRawFd, unix::fs::FileTypeExt};

#[cfg(test)]
use std::{
    fs::{File, OpenOptions},
    os::{fd::RawFd, unix::fs::FileExt},
};

use crc32fast::Hasher;
use tokio::{
    sync::{Mutex, Notify},
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
use super::scsi::RECORD_OFFSET;
use super::scsi::{AlignedScsiBuffer, ScsiDevFile, RECORD_SIZE};

const MAX_HOSTID_LEN: usize = 128;

const MULTIHOST_VERSION: u64 = 1;

const MULTIHOST_MAGIC: &[u8; 8] = b"MULTHST\0";

const UPDATE_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, PartialEq, Eq)]
struct Record {
    hostid: String,
    timestamp: u64,
    active: bool,
}

impl Record {
    fn decode(mut buffer: &[u8]) -> Result<Option<Self>> {
        buffer = &buffer[..RECORD_SIZE];

        if buffer.iter().all(|byte| *byte == 0) {
            return Ok(None);
        }

        let expected_checksum = u32::from_be_bytes(buffer[..4].try_into().unwrap());
        let mut hasher = Hasher::new();
        hasher.update(&buffer[4..]);
        let checksum = hasher.finalize();
        if checksum != expected_checksum {
            return Err(Error::new(ErrorKind::InvalidData, "invalid checksum"));
        }

        buffer = &buffer[4..];
        if &buffer[..8] != MULTIHOST_MAGIC {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "invalid multihost magic",
            ));
        }

        buffer = &buffer[8..];
        let version = u64::from_be_bytes(buffer[..8].try_into().unwrap());
        if version != MULTIHOST_VERSION {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "invalid multihost version",
            ));
        }

        buffer = &buffer[8..];
        let timestamp = u64::from_be_bytes(buffer[..8].try_into().unwrap());
        buffer = &buffer[8..];
        let active = u32::from_be_bytes(buffer[..4].try_into().unwrap()) != 0;
        buffer = &buffer[4..];
        let name_len = u32::from_be_bytes(buffer[..4].try_into().unwrap());
        if name_len > MAX_HOSTID_LEN as u32 {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "hostid length exceeds maximum",
            ));
        }

        buffer = &buffer[4..];
        let hostid = String::from_utf8(buffer[..name_len as usize].to_vec())
            .map_err(|e| Error::new(ErrorKind::InvalidData, e))?;

        Ok(Some(Self {
            hostid,
            timestamp,
            active,
        }))
    }

    fn encode_to(&self, mut buffer: &mut [u8]) {
        debug_assert!(buffer.len() >= RECORD_SIZE);
        buffer = &mut buffer[..RECORD_SIZE];

        let mut offset = 4;
        buffer[offset..offset + 8].copy_from_slice(MULTIHOST_MAGIC);
        offset += 8;

        buffer[offset..offset + 8].copy_from_slice(&MULTIHOST_VERSION.to_be_bytes());
        offset += 8;

        buffer[offset..offset + 8].copy_from_slice(&self.timestamp.to_be_bytes());
        offset += 8;

        let active: u32 = if self.active { 1 } else { 0 };
        buffer[offset..offset + 4].copy_from_slice(&active.to_be_bytes());
        offset += 4;

        let name_len = self.hostid.len() as u32;
        buffer[offset..offset + 4].copy_from_slice(&name_len.to_be_bytes());
        offset += 4;

        buffer[offset..(offset + name_len as usize)].copy_from_slice(self.hostid.as_bytes());

        let mut hasher = Hasher::new();
        hasher.update(&buffer[4..]);
        let checksum = hasher.finalize();
        buffer[0..4].copy_from_slice(&checksum.to_be_bytes());
    }
}

#[cfg(test)]
struct FileLockGuard {
    fd: RawFd,
}

#[cfg(test)]
impl FileLockGuard {
    fn acquire(file: &File, operation: libc::c_int) -> Result<Self> {
        let fd = file.as_raw_fd();
        if unsafe { libc::flock(fd, operation) } < 0 {
            Err(Error::last_os_error())
        } else {
            Ok(Self { fd })
        }
    }
}

#[cfg(test)]
impl Drop for FileLockGuard {
    fn drop(&mut self) {
        let _ = unsafe { libc::flock(self.fd, libc::LOCK_UN) };
    }
}

#[cfg(test)]
struct TestFileDevice {
    file: File,
}

#[cfg(test)]
impl TestFileDevice {
    fn new(path: &str) -> Result<Self> {
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() < RECORD_OFFSET + RECORD_SIZE as u64 {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "file device is too small for the multihost record",
            ));
        }
        Ok(Self { file })
    }

    fn read_exact_at(&self, mut buffer: &mut [u8], mut offset: u64) -> Result<()> {
        while !buffer.is_empty() {
            match self.file.read_at(buffer, offset) {
                Ok(0) => return Err(Error::from(ErrorKind::UnexpectedEof)),
                Ok(read) => {
                    buffer = &mut buffer[read..];
                    offset += read as u64;
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn write_all_at(&self, mut buffer: &[u8], mut offset: u64) -> Result<()> {
        while !buffer.is_empty() {
            match self.file.write_at(buffer, offset) {
                Ok(0) => return Err(Error::from(ErrorKind::WriteZero)),
                Ok(written) => {
                    buffer = &buffer[written..];
                    offset += written as u64;
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn read_block(&self) -> Result<AlignedScsiBuffer> {
        let _guard = FileLockGuard::acquire(&self.file, libc::LOCK_SH)?;
        let mut transfer = AlignedScsiBuffer::new(RECORD_SIZE * 2);
        self.read_exact_at(transfer.slice_mut_from(0, RECORD_SIZE), RECORD_OFFSET)?;
        Ok(transfer)
    }

    fn compare_and_write_block(&self, transfer: AlignedScsiBuffer) -> Result<()> {
        let _guard = FileLockGuard::acquire(&self.file, libc::LOCK_EX)?;
        let mut current = [0_u8; RECORD_SIZE];
        self.read_exact_at(&mut current, RECORD_OFFSET)?;
        if current != transfer.slice_from(0, RECORD_SIZE) {
            return Err(Error::other("caw failed"));
        }
        self.write_all_at(transfer.slice_from(RECORD_SIZE, RECORD_SIZE), RECORD_OFFSET)
    }
}

enum MultihostDevice {
    Scsi(ScsiDevFile),
    #[cfg(test)]
    File(TestFileDevice),
}

#[cfg(feature = "local-loop-no-multihost")]
fn loop_query_error(error: Error) -> Result<bool> {
    match error.raw_os_error() {
        Some(libc::ENOTTY | libc::EINVAL) => Ok(false),
        _ => Err(error),
    }
}

#[cfg(feature = "local-loop-no-multihost")]
async fn is_loop_backed(path: &str) -> Result<bool> {
    let file = tokio::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .await?;
    if !file.metadata().await?.file_type().is_block_device() {
        return Ok(false);
    }

    // SAFETY: loop_info64 is an integer/byte-array Linux UAPI structure. The
    // live File owns the descriptor, and the writable output covers that type.
    let mut info: super::aio::loop_info64 = unsafe { std::mem::zeroed() };
    let result = unsafe {
        libc::ioctl(
            file.as_raw_fd(),
            super::aio::LOOP_GET_STATUS64 as libc::c_ulong,
            &mut info,
        )
    };
    match result {
        0 => Ok(true),
        value if value < 0 => loop_query_error(Error::last_os_error()),
        _ => Err(Error::new(
            ErrorKind::InvalidData,
            "unexpected loop status query result",
        )),
    }
}

impl MultihostDevice {
    async fn new(path: &str) -> Result<Option<Self>> {
        // With this feature enabled, a positive loop query selects the local
        // development exception before the test-only regular-file fallback.
        // Neither production nor test builds create a record or writer then.
        #[cfg(feature = "local-loop-no-multihost")]
        if is_loop_backed(path).await? {
            return Ok(None);
        }
        if let Some(file) = ScsiDevFile::new(path).await? {
            return Ok(Some(Self::Scsi(file)));
        }

        #[cfg(test)]
        {
            return Ok(Some(Self::File(TestFileDevice::new(path)?)));
        }

        #[cfg(not(test))]
        Ok(None)
    }

    fn logical_block_size(&self) -> usize {
        match self {
            Self::Scsi(file) => file.logical_block_size,
            #[cfg(test)]
            Self::File(_) => RECORD_SIZE,
        }
    }

    async fn read_block(&self) -> Result<AlignedScsiBuffer> {
        match self {
            Self::Scsi(file) => file.sg_read_block().await,
            #[cfg(test)]
            Self::File(file) => file.read_block(),
        }
    }

    async fn compare_and_write_block(&self, transfer: AlignedScsiBuffer) -> Result<()> {
        match self {
            Self::Scsi(file) => file.sg_compare_and_write_block(transfer).await,
            #[cfg(test)]
            Self::File(file) => file.compare_and_write_block(transfer),
        }
    }
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}

struct Checker {
    hostid: String,
    file: Option<MultihostDevice>,
    path: String,
    import_delay: Duration,
    fail_delay: Box<dyn Fn() -> Duration + Send + Sync>,
}

impl Checker {
    async fn new(
        hostid: String,
        path: &str,
        import_delay: Duration,
        fail_delay: Box<dyn Fn() -> Duration + Send + Sync>,
    ) -> Result<Self> {
        if hostid.len() > MAX_HOSTID_LEN {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "hostid length exceeds maximum",
            ));
        }

        let file = MultihostDevice::new(path).await?;

        Ok(Self {
            hostid,
            file,
            path: path.to_string(),
            import_delay,
            fail_delay,
        })
    }

    async fn check(mut self) -> Result<Option<Writer>> {
        let Some(file) = self.file.take() else {
            return Ok(None);
        };

        let mut transfer = file.read_block().await?;
        let record = Record::decode(transfer.slice_from(0, RECORD_SIZE))?;

        if let Some(mut record) = record {
            let last_update_elapsed = Duration::from_nanos(now().saturating_sub(record.timestamp));
            let import_wait = self.import_delay.saturating_sub(last_update_elapsed);

            let before = Instant::now();
            while before.elapsed() < import_wait {
                if !record.active || record.hostid == self.hostid {
                    break;
                }

                println!("current record: {:?}, waiting, path: {}", record, self.path);

                sleep(UPDATE_INTERVAL).await;
                let current_transfer = file.read_block().await?;
                // its safe to unwrap here because record will not be changed from Some to None
                let current_record =
                    Record::decode(current_transfer.slice_from(0, RECORD_SIZE))?.unwrap();
                if current_record != record {
                    return Err(Error::other(format!(
                        "record compare failed, expect: {record:?}, actual: {current_record:?}"
                    )));
                }

                transfer = current_transfer;
                record = current_record;
            }
        }

        let record = Record {
            hostid: self.hostid.clone(),
            timestamp: now(),
            active: true,
        };
        let logical_block_size = file.logical_block_size();
        record.encode_to(transfer.slice_mut_from(logical_block_size, logical_block_size));

        file.compare_and_write_block(transfer).await?;

        Ok(Some(Writer {
            hostid: self.hostid,
            file,
            path: self.path.clone(),
            last_record: record,
            fail_delay: self.fail_delay,
        }))
    }
}

struct Writer {
    hostid: String,
    file: MultihostDevice,
    path: String,
    last_record: Record,
    fail_delay: Box<dyn Fn() -> Duration + Send + Sync>,
}

impl Writer {
    async fn write_record(&mut self, active: bool) -> Result<()> {
        let lbs = self.file.logical_block_size();
        let mut buffer = AlignedScsiBuffer::new(lbs * 2);
        self.last_record.encode_to(buffer.slice_mut_from(0, lbs));

        let record = Record {
            hostid: self.hostid.clone(),
            timestamp: now(),
            active,
        };
        record.encode_to(buffer.slice_mut_from(lbs, lbs));

        let res = self.file.compare_and_write_block(buffer).await;
        match res {
            Err(err) => {
                if err.kind() == ErrorKind::Other {
                    let buffer = self.file.read_block().await?;
                    let actual_record = Record::decode(buffer.slice_from(0, RECORD_SIZE))?.unwrap();

                    if actual_record.hostid != self.hostid {
                        eprintln!("hostid not match! actual record: {actual_record:?}, hostid: {}, path: {}", self.hostid, self.path);
                        std::process::abort();
                    }

                    self.last_record = actual_record;
                }
                Err(err)
            }
            Ok(()) => {
                self.last_record = record;
                Ok(())
            }
        }
    }

    async fn update_record(mut self, token: CancellationToken, notify: Arc<Notify>) {
        let mut last_success = Instant::now();
        let fut = async {
            loop {
                let now = Instant::now();
                let fail_delay = (self.fail_delay)();
                let Some(remained) = fail_delay.checked_sub(now - last_success) else {
                    eprintln!(
                        "failed to update record for host {} after {:?}, path: {}",
                        self.hostid, fail_delay, self.path
                    );
                    std::process::abort();
                };

                let res = timeout(remained, self.write_record(true)).await;
                match res {
                    Ok(Ok(_)) => {
                        last_success = now;
                        sleep(UPDATE_INTERVAL).await;
                    }
                    Err(_) => {
                        eprintln!(
                            "failed to update record for host {} after {:?}, path: {}",
                            self.hostid, fail_delay, self.path
                        );
                        std::process::abort();
                    }
                    Ok(Err(err)) => {
                        eprintln!(
                            "failed to update record for host {}: {err}, path: {}",
                            self.hostid, self.path
                        );
                    }
                }
            }
        };

        token.run_until_cancelled(fut).await;
        let _ = self.write_record(false).await;
        notify.notify_one();
    }
}

pub(crate) struct MultiHostProtector {
    notify: Mutex<Option<Arc<Notify>>>,
    token: CancellationToken,
}

impl MultiHostProtector {
    pub(crate) async fn new(
        hostid: String,
        path: &str,
        import_delay: Duration,
        fail_delay: Box<dyn Fn() -> Duration + Send + Sync>,
    ) -> Result<Self> {
        let checker = Checker::new(hostid, path, import_delay, fail_delay).await?;
        let token = CancellationToken::new();
        let Some(writer) = checker.check().await? else {
            return Ok(Self {
                notify: Mutex::new(None),
                token,
            });
        };

        let notify = Arc::new(Notify::new());

        let token2 = token.clone();
        let notify2 = notify.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(writer.update_record(token2, notify2));
        });

        Ok(Self {
            notify: Mutex::new(Some(notify)),
            token,
        })
    }

    pub async fn exit(&self) {
        self.token.cancel();
        if let Some(notify) = self.notify.lock().await.take() {
            notify.notified().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;

    #[cfg(feature = "local-loop-no-multihost")]
    #[test]
    fn local_loop_query_error_classification() {
        assert_eq!(std::mem::size_of::<super::super::aio::loop_info64>(), 232);
        for code in [libc::ENOTTY, libc::EINVAL] {
            assert!(!loop_query_error(Error::from_raw_os_error(code)).unwrap());
        }
        for code in [
            libc::EPERM,
            libc::EACCES,
            libc::EIO,
            libc::EAGAIN,
            libc::EINTR,
            libc::EBADF,
        ] {
            assert_eq!(
                loop_query_error(Error::from_raw_os_error(code))
                    .unwrap_err()
                    .raw_os_error(),
                Some(code)
            );
        }
        assert!(loop_query_error(Error::other("unclassified query failure")).is_err());
    }

    #[tokio::test]
    async fn local_loop_regular_file_keeps_test_protection() {
        let file = tempfile::NamedTempFile::new().unwrap();
        file.as_file()
            .set_len(RECORD_OFFSET + RECORD_SIZE as u64)
            .unwrap();
        let path = file.path().to_str().unwrap();
        #[cfg(feature = "local-loop-no-multihost")]
        assert!(!is_loop_backed(path).await.unwrap());
        assert!(matches!(
            MultihostDevice::new(path).await.unwrap(),
            Some(MultihostDevice::File(_))
        ));
        let checker = checker(path).await.unwrap();
        assert!(checker.file.is_some());
        let writer = checker.check().await.unwrap().unwrap();
        let record = Record::decode(
            writer
                .file
                .read_block()
                .await
                .unwrap()
                .slice_from(0, RECORD_SIZE),
        )
        .unwrap()
        .unwrap();
        assert_eq!(record.hostid, "owned-loop-test");
        assert!(record.active);
    }

    async fn checker(path: &str) -> Result<Checker> {
        Checker::new(
            "owned-loop-test".to_owned(),
            path,
            Duration::ZERO,
            Box::new(|| Duration::from_secs(2)),
        )
        .await
    }

    fn owned_device() -> String {
        let path = std::env::var("UZFS_LOCAL_LOOP_TEST_DEVICE")
            .expect("runner must supply an owned synthetic block device");
        let expected: u64 = std::env::var("UZFS_LOCAL_LOOP_TEST_RDEV")
            .expect("runner must supply its verified rdev")
            .parse()
            .unwrap();
        let metadata = std::fs::metadata(&path).unwrap();
        assert!(metadata.file_type().is_block_device());
        assert_eq!(metadata.rdev(), expected);
        path
    }

    #[cfg(feature = "local-loop-no-multihost")]
    #[tokio::test]
    #[ignore = "requires a runner-owned loop or single-target dm-linear device"]
    async fn local_loop_owned_device_skips_product_protection() {
        let path = owned_device();
        // Reject an accidentally supplied non-loop device before any claim.
        assert!(is_loop_backed(&path).await.unwrap());
        assert!(MultihostDevice::new(&path).await.unwrap().is_none());
        let checker = checker(&path).await.unwrap();
        assert!(checker.file.is_none());
        assert!(checker.check().await.unwrap().is_none());
        let protector = MultiHostProtector::new(
            "owned-loop-test".to_owned(),
            &path,
            Duration::ZERO,
            Box::new(|| Duration::from_secs(2)),
        )
        .await
        .unwrap();
        assert!(protector.notify.lock().await.is_none());
        protector.exit().await;
    }

    async fn assert_scsi_rejected(path: &str) {
        let expected = ScsiDevFile::new(path).await.err().unwrap();
        let selected = MultihostDevice::new(path).await.err().unwrap();
        let checker_error = checker(path).await.err().unwrap();
        let protector_error = MultiHostProtector::new(
            "owned-loop-test".to_owned(),
            path,
            Duration::ZERO,
            Box::new(|| Duration::from_secs(2)),
        )
        .await
        .err()
        .unwrap();
        for error in [selected, checker_error, protector_error] {
            assert_eq!(error.raw_os_error(), expected.raw_os_error());
            assert_eq!(error.kind(), expected.kind());
            assert_eq!(error.to_string(), expected.to_string());
        }
    }

    #[cfg(not(feature = "local-loop-no-multihost"))]
    #[tokio::test]
    #[ignore = "requires a runner-owned loop or single-target dm-linear device"]
    async fn local_loop_owned_device_keeps_scsi_error_without_feature() {
        let path = owned_device();
        assert_scsi_rejected(&path).await;
    }

    #[tokio::test]
    #[ignore = "requires the runner-owned dm device already fenced to an error target"]
    async fn local_loop_fenced_device_keeps_scsi_error() {
        let path = owned_device();
        #[cfg(feature = "local-loop-no-multihost")]
        assert!(!is_loop_backed(&path).await.unwrap());
        assert_scsi_rejected(&path).await;
    }
}
