use super::UzfsTestEnv;
use crate::bindings::sys::timespec;
use crate::get_uzfs_stats;
use crate::metrics::stats::show_stat;
use crate::uzfs_env_fini;
use crate::uzfs_env_init;
use crate::Dataset;
use crate::DatasetType;
use crate::InodeType;
use crate::KvSetOption;
use crate::MultihostConfig;
use crate::UzfsDentry;
use crate::MAX_RESERVED_SIZE;
use dashmap::DashMap;
use nix::sys::wait::waitpid;
use nix::sys::wait::WaitStatus;
use nix::unistd::fork;
use nix::unistd::ForkResult;
use nix::unistd::Pid;
use petgraph::algo::is_cyclic_directed;
use petgraph::prelude::DiGraph;
use rand::distributions::Alphanumeric;
use rand::rngs::StdRng;
use rand::thread_rng;
use rand::Rng;
use rand::SeedableRng;
use std::collections::{BTreeMap, HashMap};
use std::ffi::CString;
use std::io::ErrorKind;
use std::process::abort;
use std::process::exit;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::sleep;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_pool_import_export_test() {
    const POOLS: usize = 4;
    const ROUNDS: usize = 3;

    uzfs_env_init().await;
    let barrier = Arc::new(tokio::sync::Barrier::new(POOLS));
    let mut workers = tokio::task::JoinSet::new();
    for id in 0..POOLS {
        let barrier = barrier.clone();
        workers.spawn(async move {
            let env = UzfsTestEnv::new(100 * 1024 * 1024);
            let name = format!("parallel-pool-{id}/ds");
            for round in 0..=ROUNDS {
                let ds = Dataset::init(
                    &name,
                    env.get_dev_path(),
                    DatasetType::Meta,
                    4096,
                    round != 0,
                    None,
                )
                .await
                .unwrap();
                let mut sb = ds.get_superblock_inode_handle().await.unwrap();
                if round > 0 {
                    let marker = ds.get_kvattr(&sb, "marker").await.unwrap();
                    assert_eq!(marker, format!("{id}-{}", round - 1).as_bytes());
                }
                if round < ROUNDS {
                    ds.set_kvattr(
                        &mut sb,
                        "marker",
                        format!("{id}-{round}").as_bytes(),
                        KvSetOption::HighPriority as u32,
                    )
                    .await
                    .unwrap();
                }
                ds.release_inode_handle(&mut sb).await;

                // In one round, pair even pools' next import with odd pools'
                // export. Otherwise start all exports, then all imports together.
                let mixed = round == 1;
                if !mixed || id % 2 == 1 {
                    barrier.wait().await;
                }
                ds.close().await.unwrap();
                if !mixed || id % 2 == 0 {
                    barrier.wait().await;
                }
            }
        });
    }
    while let Some(result) = workers.join_next().await {
        result.unwrap();
    }
    uzfs_env_fini().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_same_pool_import_test() {
    uzfs_env_init().await;
    let env = UzfsTestEnv::new(100 * 1024 * 1024);
    let open = |formatted| {
        Dataset::init(
            "same-pool-import/ds",
            env.get_dev_path(),
            DatasetType::Meta,
            4096,
            formatted,
            None,
        )
    };
    open(false).await.unwrap().close().await.unwrap();

    // Keep the winner open until both imports have returned.
    let winner = match tokio::join!(open(true), open(true)) {
        (Ok(ds), Err(err)) | (Err(err), Ok(ds)) => {
            assert_eq!(err.raw_os_error(), Some(libc::EEXIST));
            ds
        }
        _ => panic!("expected exactly one successful import"),
    };
    winner.close().await.unwrap();
    open(true).await.unwrap().close().await.unwrap();
    uzfs_env_fini().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn uzfs_test() {
    let rwobj;
    let mut gen;
    let tmp_ino;
    let tmp_name = "tmp_dir";
    let s = String::from("Hello uzfs!");
    let t = vec![b'H', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    let file_ino;
    let file_gen;
    let dir_ino;
    let dir_gen;
    let num;
    let mut txg;
    let key = "acl";
    let value = "root,admin";
    let file_name = "fileA";
    let reserved = vec![1; 128];

    let dsname = "uzfs-test/ds";
    uzfs_env_init().await;
    let uzfs_test_env = UzfsTestEnv::new(100 * 1024 * 1024);

    {
        Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Meta,
            4096,
            false,
            None,
        )
        .await
        .unwrap()
        .close()
        .await
        .unwrap();

        for _ in 0..10 {
            Dataset::init(
                dsname,
                uzfs_test_env.get_dev_path(),
                DatasetType::Meta,
                4096,
                false,
                None,
            )
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        }

        let ds = Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Meta,
            0,
            false,
            None,
        )
        .await
        .unwrap();

        let mut sb_hdl = ds.get_superblock_inode_handle().await.unwrap();
        let last_txg = ds.get_last_synced_txg();

        txg = ds
            .set_kvattr(
                &mut sb_hdl,
                key,
                value.as_bytes(),
                KvSetOption::HighPriority as u32,
            )
            .await
            .unwrap();
        assert!(txg > last_txg);

        let value_read = ds.get_kvattr(&sb_hdl, key).await.unwrap();
        assert_eq!(value_read.as_slice(), value.as_bytes());
        ds.wait_synced().await;

        let mut tmp_hdl = ds.create_inode(InodeType::DIR).await.unwrap();
        (tmp_ino, gen) = (tmp_hdl.ino, tmp_hdl.gen);
        ds.release_inode_handle(&mut tmp_hdl).await;
        let err = ds
            .get_inode_handle(tmp_ino, gen + 1, false)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound);

        txg = ds
            .create_dentry(&mut sb_hdl, tmp_name, tmp_ino)
            .await
            .unwrap();
        ds.wait_synced().await;
        assert!(ds.get_last_synced_txg() >= txg);

        let tmp_dentry_data_read = ds.lookup_dentry(&sb_hdl, tmp_name).await.unwrap();
        ds.release_inode_handle(&mut sb_hdl).await;
        assert_eq!(tmp_ino, tmp_dentry_data_read);

        num = ds.list_object().await.unwrap();
        let objs;
        (objs, gen) = ds.create_objects(1).await.unwrap();

        rwobj = objs[0];
        let mut rwobj_hdl = ds.get_inode_handle(rwobj, gen, true).await.unwrap();
        assert_eq!(ds.get_object_attr(&rwobj_hdl).await.unwrap().size, 0);
        assert_eq!(ds.get_object_attr(&rwobj_hdl).await.unwrap().gen, gen);
        assert_eq!(ds.list_object().await.unwrap(), num + 1);

        let doi = ds.stat_object(rwobj).await.unwrap();
        Dataset::dump_object_doi(rwobj, doi);

        let data = s.as_bytes();
        let size = s.len() as u64;
        ds.write_object(&rwobj_hdl, 0, true, vec![data])
            .await
            .unwrap();
        assert_eq!(ds.get_object_attr(&rwobj_hdl).await.unwrap().size, size);
        assert_eq!(ds.read_object(&rwobj_hdl, 0, size).await.unwrap(), data);
        assert_eq!(
            ds.read_object(&rwobj_hdl, 0, size + 10).await.unwrap(),
            data
        );
        assert!(ds
            .read_object(&rwobj_hdl, size, size)
            .await
            .unwrap()
            .is_empty());

        // offset must be 0 for truncate
        assert!(ds
            .truncate_object(&mut rwobj_hdl, 1, size - 1)
            .await
            .is_err());
        ds.truncate_object(&mut rwobj_hdl, 0, 1).await.unwrap();
        assert_eq!(ds.get_object_attr(&rwobj_hdl).await.unwrap().size, 1);
        assert_eq!(ds.read_object(&rwobj_hdl, 0, size).await.unwrap().len(), 1);

        // extend size via truncate
        ds.truncate_object(&mut rwobj_hdl, 0, size).await.unwrap();
        assert_eq!(ds.get_object_attr(&rwobj_hdl).await.unwrap().size, size);
        assert_eq!(ds.read_object(&rwobj_hdl, 0, size).await.unwrap(), t);
        ds.release_inode_handle(&mut rwobj_hdl).await;

        let mut file_hdl = ds.create_inode(InodeType::FILE).await.unwrap();
        let mut dir_hdl = ds.create_inode(InodeType::DIR).await.unwrap();
        (file_ino, file_gen) = (file_hdl.ino, file_hdl.gen);
        (dir_ino, dir_gen) = (dir_hdl.ino, dir_hdl.gen);

        txg = ds
            .create_dentry(&mut dir_hdl, file_name, file_ino)
            .await
            .unwrap();
        let dentry_data_read = ds.lookup_dentry(&dir_hdl, file_name).await.unwrap();
        assert_eq!(file_ino, dentry_data_read);
        ds.wait_synced().await;
        assert!(ds.get_last_synced_txg() >= txg);

        let (dentries, done) = ds.iterate_dentry(&dir_hdl, 0, 4096).await.unwrap();

        // TODO(hping): verify dentry content
        assert_eq!(dentries.len(), 1);
        assert!(done);

        assert_eq!(ds.list_object().await.unwrap(), num + 3);

        _ = ds.set_attr(&mut file_hdl, &reserved).await.unwrap();

        let attr = ds.get_attr(&file_hdl).await.unwrap();
        assert_eq!(attr.reserved, reserved);

        _ = ds
            .set_kvattr(
                &mut file_hdl,
                key,
                value.as_bytes(),
                KvSetOption::HighPriority as u32,
            )
            .await
            .unwrap();

        let value_read = ds.get_kvattr(&file_hdl, key).await.unwrap();
        assert_eq!(value_read.as_slice(), value.as_bytes());

        ds.release_inode_handle(&mut file_hdl).await;
        ds.release_inode_handle(&mut dir_hdl).await;
        assert_eq!(ds.list_object().await.unwrap(), num + 3);

        let (objs, gen) = ds.create_objects(1).await.unwrap();
        let mut obj_hdl = ds.get_inode_handle(objs[0], gen, true).await.unwrap();
        let size = 1 << 18;
        let mut data = Vec::<u8>::with_capacity(size);
        data.resize(size, 1);
        ds.write_object(&obj_hdl, 0, false, vec![&data])
            .await
            .unwrap();
        ds.write_object(&obj_hdl, (size * 2) as u64, false, vec![&data])
            .await
            .unwrap();
        ds.wait_synced().await;
        assert!(!ds
            .object_has_hole_in_range(&obj_hdl, 0, size as u64)
            .await
            .unwrap());
        assert!(ds
            .object_has_hole_in_range(&obj_hdl, size as u64, size as u64 * 2)
            .await
            .unwrap());
        ds.delete_object(&mut obj_hdl).await.unwrap();
        ds.release_inode_handle(&mut obj_hdl).await;

        println!("{:?}", get_uzfs_stats().await);

        ds.close().await.unwrap();
    }

    println!("{:?}", get_uzfs_stats().await);

    {
        let ds = Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Meta,
            4096,
            false,
            None,
        )
        .await
        .unwrap();

        assert!(ds.get_last_synced_txg() >= txg);
        assert_eq!(ds.list_object().await.unwrap(), num + 3);

        let mut sb_hdl = ds.get_superblock_inode_handle().await.unwrap();
        let value_read = ds.get_kvattr(&sb_hdl, key).await.unwrap();
        assert_eq!(value_read.as_slice(), value.as_bytes());

        let tmp_dentry_data_read = ds.lookup_dentry(&sb_hdl, tmp_name).await.unwrap();
        ds.release_inode_handle(&mut sb_hdl).await;
        assert_eq!(tmp_ino, tmp_dentry_data_read);

        let mut rwobj_hdl = ds.get_inode_handle(rwobj, gen, true).await.unwrap();

        let size = s.len() as u64;
        assert_eq!(ds.get_object_attr(&rwobj_hdl).await.unwrap().size, size);
        assert_eq!(ds.read_object(&rwobj_hdl, 0, size).await.unwrap(), t);
        assert_eq!(ds.read_object(&rwobj_hdl, 0, size + 10).await.unwrap(), t);
        assert!(ds
            .read_object(&rwobj_hdl, size, size)
            .await
            .unwrap()
            .is_empty());

        ds.delete_object(&mut rwobj_hdl).await.unwrap();
        ds.release_inode_handle(&mut rwobj_hdl).await;

        assert_eq!(ds.list_object().await.unwrap(), num + 2);

        let mut dir_hdl = ds.get_inode_handle(dir_ino, dir_gen, false).await.unwrap();
        let dentry_data_read = ds.lookup_dentry(&dir_hdl, file_name).await.unwrap();
        assert_eq!(file_ino, dentry_data_read);

        let (detries, done) = ds.iterate_dentry(&dir_hdl, 0, 4096).await.unwrap();
        assert_eq!(detries.len(), 1);
        assert!(done);

        _ = ds.delete_dentry(&mut dir_hdl, file_name).await.unwrap();

        let (detries, done) = ds.iterate_dentry(&dir_hdl, 0, 4096).await.unwrap();
        assert_eq!(detries.len(), 0);
        assert!(done);

        let mut file_hdl = ds
            .get_inode_handle(file_ino, file_gen, false)
            .await
            .unwrap();
        let attr = ds.get_attr(&file_hdl).await.unwrap();
        assert_eq!(attr.reserved, reserved);

        let value_read = ds.get_kvattr(&file_hdl, key).await.unwrap();
        assert_eq!(value_read.as_slice(), value.as_bytes());

        txg = ds.remove_kvattr(&mut file_hdl, key).await.unwrap();
        ds.wait_synced().await;
        assert!(ds.get_last_synced_txg() >= txg);

        _ = ds.delete_inode(&mut dir_hdl, InodeType::DIR).await.unwrap();
        txg = ds
            .delete_inode(&mut file_hdl, InodeType::FILE)
            .await
            .unwrap();
        ds.wait_synced().await;
        assert!(ds.get_last_synced_txg() >= txg);
        ds.release_inode_handle(&mut file_hdl).await;
        ds.release_inode_handle(&mut dir_hdl).await;

        assert_eq!(ds.list_object().await.unwrap(), num);
        ds.close().await.unwrap();
    }

    {
        let ds = Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Meta,
            4096,
            false,
            None,
        )
        .await
        .unwrap();

        let mut ino_hdl = ds.create_inode(InodeType::FILE).await.unwrap();
        let keys = ds.list_kvattrs(&ino_hdl).await.unwrap();
        assert!(keys.is_empty());

        let total_kvs: usize = 4096;
        for i in 0..total_kvs {
            let key = i.to_string();
            let mut value: Vec<u8> = vec![];
            let value_size: usize = 256;
            value.resize_with(value_size, Default::default);

            ds.set_kvattr(
                &mut ino_hdl,
                key.as_str(),
                &value,
                KvSetOption::HighPriority as u32,
            )
            .await
            .unwrap();
            assert_eq!(ds.get_kvattr(&ino_hdl, &key).await.unwrap(), value);
        }

        let keys = ds.list_kvattrs(&ino_hdl).await.unwrap();
        assert_eq!(keys.len(), total_kvs);

        let mut numbers: Vec<usize> = Vec::<usize>::with_capacity(total_kvs);
        for key in keys {
            numbers.push(key.parse::<usize>().unwrap());
        }
        numbers.sort();

        let expect_vec: Vec<usize> = (0..total_kvs).collect();
        assert_eq!(numbers, expect_vec);

        ds.delete_inode(&mut ino_hdl, InodeType::FILE)
            .await
            .unwrap();
        ds.release_inode_handle(&mut ino_hdl).await;
        ds.close().await.unwrap();
    }
    uzfs_env_fini().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn uzfs_claim_test() {
    let ino;
    let dsname = "uzfs_claim_test/ds";
    let uzfs_test_env = UzfsTestEnv::new(100 * 1024 * 1024);
    uzfs_env_init().await;

    {
        let ds = Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Meta,
            4096,
            false,
            None,
        )
        .await
        .unwrap();

        let mut claim_ino_hdl = ds.create_inode(InodeType::DIR).await.unwrap();
        let (claim_ino, gen) = (claim_ino_hdl.ino, claim_ino_hdl.gen);
        ds.delete_inode(&mut claim_ino_hdl, InodeType::DIR)
            .await
            .unwrap();
        ds.release_inode_handle(&mut claim_ino_hdl).await;
        ds.claim_inode(claim_ino, 123456, InodeType::DIR)
            .await
            .unwrap();
        ds.get_inode_handle(claim_ino, gen, false)
            .await
            .unwrap_err();
        let mut claim_ino_hdl = ds.get_inode_handle(claim_ino, 123456, false).await.unwrap();
        ds.create_dentry(&mut claim_ino_hdl, "name", 0)
            .await
            .unwrap();
        ds.delete_inode(&mut claim_ino_hdl, InodeType::DIR)
            .await
            .unwrap();
        ds.release_inode_handle(&mut claim_ino_hdl).await;
        ds.claim_inode(claim_ino, 123456, InodeType::DIR)
            .await
            .unwrap();
        let mut claim_ino_hdl = ds.get_inode_handle(claim_ino, 123456, false).await.unwrap();
        ds.release_inode_handle(&mut claim_ino_hdl).await;
        let mut claim_ino_hdl = ds.get_inode_handle(claim_ino, 123456, false).await.unwrap();
        ds.release_inode_handle(&mut claim_ino_hdl).await;
        ds.close().await.unwrap();
    }

    {
        let ds = Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Meta,
            4096,
            false,
            None,
        )
        .await
        .unwrap();
        let mut ino_hdl = ds.create_inode(InodeType::DIR).await.unwrap();
        ino = ino_hdl.ino;
        ds.release_inode_handle(&mut ino_hdl).await;

        ds.wait_synced().await;
        ds.close().await.unwrap();
    }

    {
        let ds = Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Meta,
            4096,
            false,
            None,
        )
        .await
        .unwrap();

        // test claim when inode exists
        ds.claim_inode(ino, 0, InodeType::DIR).await.unwrap();

        let mut ino_hdl = ds.get_inode_handle(ino, u64::MAX, false).await.unwrap();

        ds.delete_inode(&mut ino_hdl, InodeType::DIR).await.unwrap();
        ds.release_inode_handle(&mut ino_hdl).await;
        ds.wait_synced().await;

        // test claim when inode doesn't exist
        ds.claim_inode(ino, 0, InodeType::DIR).await.unwrap();
        ds.close().await.unwrap();
    }

    {
        let ds = Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Meta,
            4096,
            false,
            None,
        )
        .await
        .unwrap();

        ds.claim_inode(12, 4, InodeType::DIR).await.unwrap();
        // claim again should be ok
        ds.claim_inode(12, 4, InodeType::DIR).await.unwrap();
        // claim conflicted should be ok, but get inode handle should be err
        ds.claim_inode(11, 3, InodeType::DIR).await.unwrap();
        let err = ds.get_inode_handle(11, 3, false).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound);
        ds.claim_inode(13, 3, InodeType::DIR).await.unwrap();
        let err = ds.get_inode_handle(13, 3, false).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound);

        // claim after deleting confilcted inode should be ok
        let mut ino_hdl = ds.get_inode_handle(12, 4, false).await.unwrap();
        ds.delete_inode(&mut ino_hdl, InodeType::DIR).await.unwrap();
        ds.release_inode_handle(&mut ino_hdl).await;
        ds.claim_inode(11, 3, InodeType::DIR).await.unwrap();
        let mut ino_hdl = ds.get_inode_handle(11, 3, false).await.unwrap();
        ds.delete_inode(&mut ino_hdl, InodeType::DIR).await.unwrap();
        ds.release_inode_handle(&mut ino_hdl).await;
        ds.claim_inode(13, 3, InodeType::DIR).await.unwrap();
        let mut ino_hdl = ds.get_inode_handle(13, 3, false).await.unwrap();
        ds.delete_inode(&mut ino_hdl, InodeType::DIR).await.unwrap();
        ds.release_inode_handle(&mut ino_hdl).await;

        ds.close().await.unwrap();
    }

    uzfs_env_fini().await;
}

#[test]
fn bonus_accounting_after_inode_delete_test() {
    // ARC counters are process-global. Run this case alone even when the
    // surrounding dataset tests are scheduled concurrently.
    const CHILD_ENV: &str = "UZFS_BONUS_ACCOUNTING_TEST_CHILD";
    if std::env::var_os(CHILD_ENV).is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::dataset_tests::bonus_accounting_after_inode_delete_test",
                "--nocapture",
            ])
            .env(CHILD_ENV, "1")
            .status()
            .unwrap();
        assert!(
            status.success(),
            "bonus accounting child test failed: {status}"
        );
        return;
    }

    tokio::runtime::Runtime::new().unwrap().block_on(async {
        uzfs_env_init().await;

        for (inode_type, kind) in [(InodeType::FILE, "file"), (InodeType::DIR, "directory")] {
            for release_after_sync in [false, true] {
                let before = bonus_accounted_bytes().await;
                let env = UzfsTestEnv::new(100 * 1024 * 1024);
                let ds = Dataset::init(
                    "bonus-accounting-test/ds",
                    env.get_dev_path(),
                    DatasetType::Meta,
                    0,
                    false,
                    None,
                )
                .await
                .unwrap();

                let mut handle = ds.create_inode(inode_type).await.unwrap();
                ds.wait_synced().await;
                ds.delete_inode(&mut handle, inode_type).await.unwrap();
                if release_after_sync {
                    // Deleted dnodes reset their slot count while these handles
                    // still hold the original two-slot bonus allocations.
                    ds.wait_synced().await;
                }
                ds.release_inode_handle(&mut handle).await;
                ds.wait_synced().await;
                ds.close().await.unwrap();

                assert_eq!(
                    bonus_accounted_bytes().await,
                    before,
                    "bonus accounting must return to its initial value after \
                     deleting a {kind} inode \
                     (release_after_sync={release_after_sync})"
                );
            }
        }

        uzfs_env_fini().await;
    });
}

async fn bonus_accounted_bytes() -> u64 {
    let stats = show_stat("zfs/misc/arcstats").await.unwrap();
    stats
        .lines()
        .find_map(|line| {
            let mut fields = line.split_whitespace();
            (fields.next() == Some("bonus_size")).then(|| fields.last().unwrap().parse().unwrap())
        })
        .expect("ARC statistics must expose bonus_size")
}

/*
#[tokio::test(flavor = "multi_thread")]
async fn meta_dnode_empty_leaf_reclaimed_test() {
    const CLAIMED_INO: u64 = 320;
    const CLAIMED_GEN: u64 = 7;

    let dsname = "meta_dnode_empty_leaf_reclaimed_test/ds";
    let uzfs_test_env = UzfsTestEnv::new(100 * 1024 * 1024);
    uzfs_env_init().await;

    let ds = Dataset::init(
        dsname,
        uzfs_test_env.get_dev_path(),
        DatasetType::Meta,
        0,
        false,
        None,
    )
    .await
    .unwrap();

    ds.wait_synced().await;
    let initial_refd_bytes = ds.space().await.0;

    // Object 320 starts a meta-dnode L0 block beyond the initial objects.
    ds.claim_inode(CLAIMED_INO, CLAIMED_GEN, InodeType::FILE)
        .await
        .unwrap();
    let mut claimed = ds
        .get_inode_handle(CLAIMED_INO, CLAIMED_GEN, false)
        .await
        .unwrap();
    ds.wait_synced().await;

    let allocated_refd_bytes = ds.space().await.0;
    assert!(
        allocated_refd_bytes > initial_refd_bytes,
        "claiming a dnode in a new L0 block must increase referenced space"
    );

    ds.delete_inode(&mut claimed, InodeType::FILE)
        .await
        .unwrap();
    ds.release_inode_handle(&mut claimed).await;
    ds.wait_synced().await;

    assert_eq!(
        ds.space().await.0,
        initial_refd_bytes,
        "an all-zero meta-dnode L0 block must be compressed to a hole"
    );

    ds.close().await.unwrap();
    uzfs_env_fini().await;
}*/

#[tokio::test(flavor = "multi_thread")]
async fn uzfs_zap_iterator_test() {
    let dsname = "uzfs_zap_iterator_test/ds";
    let uzfs_test_env = UzfsTestEnv::new(4 << 30);
    uzfs_env_init().await;

    let ds = Arc::new(
        Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Meta,
            4096,
            false,
            None,
        )
        .await
        .unwrap(),
    );

    let (zap_obj, _) = ds.zap_create().await.unwrap();
    let num_adders = 128;
    let num_ops_per_adder = 20000;

    let ds_remover = ds.clone();
    let remover_handle = tokio::task::spawn(async move {
        let mut total_ops = num_adders * num_ops_per_adder;
        let mut ino_hdl = ds_remover
            .get_inode_handle(zap_obj, u64::MAX, false)
            .await
            .unwrap();
        while total_ops > 0 {
            let kvs = ds_remover.zap_list(zap_obj, usize::MAX).await.unwrap();
            let len = kvs.len();

            let tasks = kvs
                .chunks(1024)
                .map(|chunk| {
                    let ds = ds_remover.clone();
                    let chunk = chunk.to_vec();
                    tokio::spawn(async move {
                        for (key, _) in chunk {
                            ds.zap_remove(zap_obj, key).await.unwrap();
                        }
                    })
                })
                .collect::<Vec<_>>();

            for task in tasks {
                task.await.unwrap();
            }
            total_ops -= len;
            while !ds_remover.zap_compact(zap_obj, 128).await.unwrap() {}
        }
        ds_remover.release_inode_handle(&mut ino_hdl).await;
    });

    let mut adder_handles = vec![];
    for i in 0..num_adders {
        let adder_idx = i;
        let ds_adder = ds.clone();
        adder_handles.push(tokio::task::spawn(async move {
            for j in 0..num_ops_per_adder {
                let name = format!("{}_{}fghkjsghj", adder_idx, j);
                ds_adder
                    .zap_add(zap_obj, &name, name.as_bytes())
                    .await
                    .unwrap();
            }
        }));
    }

    for adder_handle in adder_handles {
        adder_handle.await.unwrap();
    }

    remover_handle.await.unwrap();
    ds.close().await.unwrap();
    uzfs_env_fini().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn uzfs_zap_compact_test() {
    let dsname = "uzfs_zap_compact_test/ds";
    let uzfs_test_env = UzfsTestEnv::new(100 * 1024 * 1024);
    uzfs_env_init().await;

    let ds = Dataset::init(
        dsname,
        uzfs_test_env.get_dev_path(),
        DatasetType::Meta,
        4096,
        false,
        None,
    )
    .await
    .unwrap();

    let (zap_obj, _) = ds.zap_create().await.unwrap();
    let entry_count = 2048;
    let value = vec![0xab; 256];
    let mut keys = Vec::with_capacity(entry_count);

    let mut ino_hdl = ds.get_inode_handle(zap_obj, u64::MAX, false).await.unwrap();

    for i in 0..entry_count {
        let key = format!("compact-entry-{i:04}");
        ds.zap_add(zap_obj, &key, &value).await.unwrap();
        keys.push(key);
    }

    ds.wait_synced().await;

    let attr = ds.get_attr(&ino_hdl).await.unwrap();
    println!("attr after add: {:?}", attr);

    assert_eq!(
        ds.zap_list(zap_obj, usize::MAX).await.unwrap().len(),
        entry_count
    );

    let keys = ds.zap_list(zap_obj, entry_count - 3).await.unwrap();

    for (key, _) in keys {
        ds.zap_remove(zap_obj, &key).await.unwrap();
    }
    let attr = ds.get_attr(&ino_hdl).await.unwrap();
    println!("attr after remove: {:?}", attr);

    ds.zap_compact(zap_obj, 128).await.unwrap();
    ds.wait_synced().await;
    let attr = ds.get_attr(&ino_hdl).await.unwrap();
    println!("attr after compact1: {:?}", attr);
    let keys = ds.zap_list(zap_obj, 3).await.unwrap();

    for (key, _) in keys {
        ds.zap_remove(zap_obj, &key).await.unwrap();
    }
    ds.zap_compact(zap_obj, 128).await.unwrap();
    ds.wait_synced().await;
    let attr = ds.get_attr(&ino_hdl).await.unwrap();
    println!("attr after compact2: {:?}", attr);
    assert!(ds.zap_list(zap_obj, usize::MAX).await.unwrap().is_empty());

    ds.zap_compact(zap_obj, 128).await.unwrap();

    ds.zap_add(zap_obj, "after-compact", b"still-usable")
        .await
        .unwrap();
    let entries = ds.zap_list(zap_obj, usize::MAX).await.unwrap();
    assert_eq!(
        entries,
        vec![("after-compact".to_string(), b"still-usable".to_vec())]
    );

    ds.release_inode_handle(&mut ino_hdl).await;

    ds.close().await.unwrap();
    uzfs_env_fini().await;
}

fn is_transient_zap_concurrency_error(err: &std::io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(libc::ENOENT) | Some(libc::EBUSY) | Some(libc::EOVERFLOW)
    ) || err.kind() == ErrorKind::NotFound
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn uzfs_zap_concurrent_scan_remove_insert_compact_test() {
    let dsname = "uzfs_zap_concurrent_scan_remove_insert_compact_test/ds";
    let uzfs_test_env = UzfsTestEnv::new(512 * 1024 * 1024);
    uzfs_env_init().await;

    let ds = Arc::new(
        Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Meta,
            4096,
            false,
            None,
        )
        .await
        .unwrap(),
    );

    let (zap_obj, _) = ds.zap_create().await.unwrap();
    let value = vec![0x5a; 256];

    for i in 0..4096 {
        let key = format!("seed-{i:05}");
        ds.zap_add(zap_obj, &key, &value).await.unwrap();
    }
    ds.wait_synced().await;

    let stop = Arc::new(AtomicBool::new(false));

    let scanner = {
        let ds = ds.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            for iter in 0..1024 {
                match ds.zap_list(zap_obj, 512).await {
                    Ok(entries) => {
                        for (key, value) in entries {
                            assert!(
                                key.starts_with("seed-")
                                    || key.starts_with("insert-")
                                    || key.starts_with("final-"),
                                "unexpected key from zap scan: {key}",
                            );
                            assert_eq!(value.len(), 256);
                        }
                    }
                    Err(err) if is_transient_zap_concurrency_error(&err) => {}
                    Err(err) => panic!("zap scan failed: {err:?}"),
                }

                if stop.load(Ordering::SeqCst) && iter >= 128 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
    };

    let compactor = {
        let ds = ds.clone();
        let stop = stop.clone();
        tokio::spawn(async move {
            while !stop.load(Ordering::SeqCst) {
                match ds.zap_compact(zap_obj, 1).await {
                    Ok(_) => {}
                    Err(err) if is_transient_zap_concurrency_error(&err) => {}
                    Err(err) => panic!("zap compact failed: {err:?}"),
                }
                tokio::task::yield_now().await;
            }
        })
    };

    let inserter = {
        let ds = ds.clone();
        let value = value.clone();
        tokio::spawn(async move {
            for round in 0..96 {
                for i in 0..64 {
                    let key = format!("insert-{round:03}-{i:03}");
                    ds.zap_add(zap_obj, &key, &value).await.unwrap();
                }
                tokio::task::yield_now().await;
            }
        })
    };

    let remover = {
        let ds = ds.clone();
        tokio::spawn(async move {
            for _ in 0..96 {
                let entries = match ds.zap_list(zap_obj, 256).await {
                    Ok(entries) => entries,
                    Err(err) if is_transient_zap_concurrency_error(&err) => {
                        tokio::task::yield_now().await;
                        continue;
                    }
                    Err(err) => panic!("zap remover scan failed: {err:?}"),
                };

                for (key, _) in entries.into_iter().take(128) {
                    match ds.zap_remove(zap_obj, &key).await {
                        Ok(_) => {}
                        Err(err) if is_transient_zap_concurrency_error(&err) => {}
                        Err(err) => panic!("zap remove failed for {key}: {err:?}"),
                    }
                }
                tokio::task::yield_now().await;
            }
        })
    };

    inserter.await.unwrap();
    remover.await.unwrap();
    stop.store(true, Ordering::SeqCst);
    scanner.await.unwrap();
    compactor.await.unwrap();

    while !ds.zap_compact(zap_obj, 16).await.unwrap() {}

    for i in 0..128 {
        let key = format!("final-{i:03}");
        ds.zap_add(zap_obj, &key, &value).await.unwrap();
    }

    let entries = ds.zap_list(zap_obj, usize::MAX).await.unwrap();
    assert!(entries.iter().any(|(key, _)| key.starts_with("final-")));
    for (key, value) in entries {
        assert!(
            key.starts_with("seed-") || key.starts_with("insert-") || key.starts_with("final-"),
            "unexpected key after concurrent zap operations: {key}",
        );
        assert_eq!(value.len(), 256);
    }

    ds.close().await.unwrap();
    uzfs_env_fini().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
async fn uzfs_zap_random_concurrent_compact_stress_test() {
    let dsname = "uzfs_zap_random_concurrent_compact_stress_test/ds";
    let uzfs_test_env = UzfsTestEnv::new(2 * 1024 * 1024 * 1024);
    uzfs_env_init().await;

    let ds = Arc::new(
        Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Meta,
            4096,
            false,
            None,
        )
        .await
        .unwrap(),
    );

    let (zap_obj, _) = ds.zap_create().await.unwrap();
    let seed_entries = 8192;
    let random_keyspace = 32768;

    for i in 0..seed_entries {
        let key = format!("stress-seed-{i:05}");
        let value = vec![(i & 0xff) as u8; 96 + (i % 256) as usize];
        ds.zap_add(zap_obj, &key, &value).await.unwrap();
    }
    ds.wait_synced().await;

    let stop = Arc::new(AtomicBool::new(false));
    let mut workers = Vec::new();

    for worker_id in 0..24 {
        let ds = ds.clone();
        workers.push(tokio::spawn(async move {
            let mut rng = StdRng::seed_from_u64(0x5a50_0000 + worker_id);

            for op_idx in 0..2500 {
                let choice = rng.gen_range(0..100);
                if choice < 35 {
                    let key = format!("stress-insert-{worker_id:02}-{op_idx:05}");
                    let len = rng.gen_range(32..768);
                    let value = vec![(worker_id as u8) ^ (op_idx as u8); len];
                    match ds.zap_add(zap_obj, &key, &value).await {
                        Ok(_) => {}
                        Err(err) if is_transient_zap_concurrency_error(&err) => {}
                        Err(err) => panic!("random zap add failed for {key}: {err:?}"),
                    }
                } else if choice < 60 {
                    let entries = match ds.zap_list(zap_obj, rng.gen_range(1..=64)).await {
                        Ok(entries) => entries,
                        Err(err) if is_transient_zap_concurrency_error(&err) => {
                            tokio::task::yield_now().await;
                            continue;
                        }
                        Err(err) => panic!("random remove scan failed: {err:?}"),
                    };

                    for (key, _) in entries {
                        match ds.zap_remove(zap_obj, &key).await {
                            Ok(_) => {}
                            Err(err) if is_transient_zap_concurrency_error(&err) => {}
                            Err(err) => panic!("random zap remove failed for {key}: {err:?}"),
                        }
                    }
                } else if choice < 80 {
                    let key = format!("stress-update-{:05}", rng.gen_range(0..random_keyspace));
                    let len = rng.gen_range(16..512);
                    let value = vec![choice as u8; len];
                    match ds.zap_update(zap_obj, &key, &value).await {
                        Ok(_) => {}
                        Err(err) if is_transient_zap_concurrency_error(&err) => {}
                        Err(err) => panic!("random zap update failed for {key}: {err:?}"),
                    }
                } else {
                    match ds.zap_list(zap_obj, rng.gen_range(1..1024)).await {
                        Ok(entries) => {
                            for (key, value) in entries {
                                assert!(
                                    key.starts_with("stress-") || key.starts_with("final-"),
                                    "unexpected random stress key: {key}",
                                );
                                assert!(!value.is_empty());
                            }
                        }
                        Err(err) if is_transient_zap_concurrency_error(&err) => {}
                        Err(err) => panic!("random zap scan failed: {err:?}"),
                    }
                }

                if op_idx % 32 == 0 {
                    tokio::task::yield_now().await;
                }
            }
        }));
    }

    for scanner_id in 0..8 {
        let ds = ds.clone();
        let stop = stop.clone();
        workers.push(tokio::spawn(async move {
            let mut rng = StdRng::seed_from_u64(0x5a51_0000 + scanner_id);

            while !stop.load(Ordering::SeqCst) {
                match ds.zap_list(zap_obj, rng.gen_range(1..2048)).await {
                    Ok(entries) => {
                        for (key, value) in entries {
                            assert!(
                                key.starts_with("stress-") || key.starts_with("final-"),
                                "unexpected key during random scan: {key}",
                            );
                            assert!(!value.is_empty());
                        }
                    }
                    Err(err) if is_transient_zap_concurrency_error(&err) => {}
                    Err(err) => panic!("background random zap scan failed: {err:?}"),
                }
                tokio::task::yield_now().await;
            }
        }));
    }

    for compactor_id in 0..4 {
        let ds = ds.clone();
        let stop = stop.clone();
        workers.push(tokio::spawn(async move {
            let mut rng = StdRng::seed_from_u64(0x5a52_0000 + compactor_id);

            while !stop.load(Ordering::SeqCst) {
                match ds.zap_compact(zap_obj, rng.gen_range(1..=64)).await {
                    Ok(_) => {}
                    Err(err) if is_transient_zap_concurrency_error(&err) => {}
                    Err(err) => panic!("background random zap compact failed: {err:?}"),
                }
                tokio::task::yield_now().await;
            }
        }));
    }

    for worker in workers.drain(..24) {
        worker.await.unwrap();
    }
    stop.store(true, Ordering::SeqCst);
    for worker in workers {
        worker.await.unwrap();
    }

    for _ in 0..256 {
        if ds.zap_compact(zap_obj, 64).await.unwrap() {
            break;
        }
    }

    let final_value = vec![0xcd; 384];
    for i in 0..512 {
        let key = format!("final-{i:04}");
        ds.zap_add(zap_obj, &key, &final_value).await.unwrap();
    }

    let entries = ds.zap_list(zap_obj, usize::MAX).await.unwrap();
    let final_count = entries
        .iter()
        .filter(|(key, value)| key.starts_with("final-") && value.as_slice() == final_value)
        .count();
    assert_eq!(final_count, 512);

    ds.close().await.unwrap();
    uzfs_env_fini().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn uzfs_expand_test() {
    let dsname = "uzfs_expand_test/ds";
    let uzfs_test_env = UzfsTestEnv::new(100 * 1024 * 1024);
    uzfs_env_init().await;

    let ds = Arc::new(
        Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Data,
            4096,
            false,
            None,
        )
        .await
        .unwrap(),
    );

    let io_workers = 10;
    let size = 20 << 20;
    let block_size = 1 << 18;
    let mut workers = Vec::new();
    for _ in 0..io_workers {
        let ds_clone = ds.clone();
        workers.push(tokio::task::spawn(async move {
            let buf = vec![123_u8; block_size];
            let mut offset = 0;
            let (objs, gen) = ds_clone.create_objects(1).await.unwrap();
            let mut obj_hdl = ds_clone.get_inode_handle(objs[0], gen, true).await.unwrap();
            while offset < size {
                while ds_clone
                    .write_object(&obj_hdl, offset, false, vec![&buf])
                    .await
                    .is_err()
                {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                offset += block_size as u64;
            }
            ds_clone.release_inode_handle(&mut obj_hdl).await;
        }));
    }

    let ds_expander = ds.clone();
    let expander = tokio::task::spawn(async move {
        let mut cur_size = 100 << 20;
        let target_size = 400 << 20;
        let incr_size = 20 << 20;
        while cur_size < target_size {
            tokio::time::sleep(Duration::from_secs(2)).await;
            cur_size += incr_size;
            uzfs_test_env.set_dev_size(cur_size);
            ds_expander.expand().await.unwrap();
        }
        uzfs_test_env
    });

    let _ = expander.await.unwrap();

    for worker in workers {
        worker.await.unwrap();
    }

    ds.close().await.unwrap();
    uzfs_env_fini().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn uzfs_rangelock_test() {
    let dsname = "uzfs_rangelock_test/ds";
    let uzfs_test_env = UzfsTestEnv::new(100 * 1024 * 1024);
    uzfs_env_init().await;

    let ds = Arc::new(
        Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Data,
            4096,
            false,
            None,
        )
        .await
        .unwrap(),
    );

    let (objs, gen) = ds.create_objects(1).await.unwrap();
    let obj = objs[0];

    let num_writers = 10;
    let max_file_size = 1 << 24;
    let write_size = 1 << 12;
    let num_writes_per_writer = 1 << 12;
    let version = Arc::new(AtomicU16::new(1));
    let num_readers = 5;

    let write_offsets = Arc::new(DashMap::new());

    let mut handles = Vec::<JoinHandle<()>>::with_capacity(num_readers + num_writers);

    for _ in 0..num_writers {
        let ds_clone = ds.clone();
        let version_clone = version.clone();
        let write_offsets_clone = write_offsets.clone();
        handles.push(tokio::task::spawn(async move {
            let mut obj_hdl = ds_clone.get_inode_handle(obj, gen, true).await.unwrap();
            for _ in 0..num_writes_per_writer {
                let offset = rand::thread_rng().gen_range(0..(max_file_size - write_size));
                let my_version = version_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                write_offsets_clone.insert(my_version, offset);

                let mut buf_u16 = Vec::<u16>::with_capacity(write_size);
                buf_u16.resize(write_size, my_version);
                let buf_u8 = unsafe { buf_u16.align_to::<u8>().1 };
                ds_clone
                    .write_object(&obj_hdl, offset as u64 * 2, false, vec![buf_u8])
                    .await
                    .unwrap();
            }
            ds_clone.release_inode_handle(&mut obj_hdl).await;
        }));
    }

    let read_size = 1 << 12;
    let num_reads_per_reader = 1 << 14;
    for _ in 0..num_readers {
        let ds_clone = ds.clone();
        let write_offsets_clone = write_offsets.clone();
        handles.push(tokio::task::spawn(async move {
            let mut obj_hdl = ds_clone.get_inode_handle(obj, gen, true).await.unwrap();
            for _ in 0..num_reads_per_reader {
                let offset = rand::thread_rng().gen_range(0..(max_file_size - read_size));
                let data_u8 = ds_clone
                    .read_object(&obj_hdl, offset as u64 * 2, read_size as u64)
                    .await
                    .unwrap();
                let data_u16 = unsafe { data_u8.align_to::<u16>().1 };

                // thread 1 a writes [l1, r1] with 1, thread 2 writes [l2, r2] with 2,
                // if the two intervals have common elements and some element is 1, thread 1 must writes after thread2,
                // so we can draw an edge from 1 to 2 in the dependency graph, no circle in this graph means writes are atomic
                let mut version_node_map = HashMap::new();
                let mut graph = DiGraph::new();
                for version in data_u16 {
                    if *version == 0 {
                        continue;
                    }

                    let off = *write_offsets_clone.get(version).unwrap();
                    if !version_node_map.contains_key(version) {
                        version_node_map.insert(*version, (graph.add_node(()), off));
                    }
                }

                // add edges to dependency_graph
                for (idx, version) in data_u16.iter().enumerate() {
                    let version = *version;
                    if version == 0 {
                        continue;
                    }

                    let node = version_node_map.get(&version).unwrap().0;
                    for (other_node, off) in version_node_map.values() {
                        if *other_node == node {
                            continue;
                        }

                        // current node written after other node, add an edge
                        if *off <= idx + offset && idx + offset < write_size + *off {
                            graph.update_edge(node, *other_node, ());
                        }
                    }
                }

                assert!(!is_cyclic_directed(&graph));
            }
            ds_clone.release_inode_handle(&mut obj_hdl).await;
        }));
    }

    for handle in handles {
        handle.await.unwrap();
    }

    ds.close().await.unwrap();
    uzfs_env_fini().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uzfs_attr_spill_test() {
    uzfs_env_init().await;
    test_attr_spill(DatasetType::Meta).await;
    test_attr_spill(DatasetType::Data).await;
    uzfs_env_fini().await;
}

async fn test_attr_spill(kind: DatasetType) {
    // Values for single-character keys cost 44 bytes of XDR overhead.
    // Meta: 832 = 16 header + 8 gen + 184 reserved + 24 empty HP + 600 normal.
    // Data: 320 = 16 header + 32 fixed attrs + 192 HP + 80 normal.
    let (name, pad_len, limit, is_data) = match kind {
        DatasetType::Meta => ("attr-meta/ds", 556, 184, false),
        DatasetType::Data => ("attr-data/ds", 36, 148, true),
    };
    let env = UzfsTestEnv::new(100 << 20);
    let open = |import| {
        let kind = if is_data {
            DatasetType::Data
        } else {
            DatasetType::Meta
        };
        Dataset::init(name, env.get_dev_path(), kind, 4096, import, None)
    };
    let mut ds = open(false).await.unwrap();
    let mut inode = if is_data {
        let (objs, gen) = ds.create_objects(1).await.unwrap();
        ds.get_inode_handle(objs[0], gen, true).await.unwrap()
    } else {
        ds.create_inode(InodeType::FILE).await.unwrap()
    };
    let (ino, gen) = (inode.ino, inode.gen);
    let pad = vec![0xa5; pad_len];
    ds.set_kvattr(&mut inode, "a", &pad, KvSetOption::None as u32)
        .await
        .unwrap();
    ds.wait_synced().await;
    let inline_blocks = if is_data { 1 } else { 2 };
    // In a debug build, dirtying a spill block without its transaction
    // hold also trips dmu_tx_dirty_buf(). Exercise both first spills.
    let sizes = [
        limit - 8,
        limit - 1,
        limit,
        limit + 1,
        limit + 1,
        limit + 8,
        limit,
        if is_data { 1 } else { 0 },
        limit + 1,
    ];
    let mut spilled = false;
    for (step, len) in sizes.into_iter().enumerate() {
        let value = vec![step as u8 + 1; len];
        if is_data {
            ds.set_kvattr(&mut inode, "b", &value, KvSetOption::HighPriority as u32)
                .await
                .unwrap();
        } else {
            ds.set_attr(&mut inode, &value).await.unwrap();
        }
        ds.wait_synced().await;

        // Reimport after first spill, shrink, and spill again. This also
        // exercises updates to an existing spill with a fresh SA handle.
        if spilled != (len > limit) {
            spilled = len > limit;
            ds.release_inode_handle(&mut inode).await;
            ds.close().await.unwrap();
            ds = open(true).await.unwrap();
            inode = ds.get_inode_handle(ino, gen, is_data).await.unwrap();
        }
        let (blocks, stored_gen) = if is_data {
            let attr = ds.get_object_attr(&inode).await.unwrap();
            assert_eq!(attr.size, 0);
            assert_eq!(ds.get_kvattr(&inode, "b").await.unwrap(), value);
            (attr.blocks, attr.gen)
        } else {
            let attr = ds.get_attr(&inode).await.unwrap();
            assert_eq!(attr.reserved, value);
            (attr.blocks, attr.gen)
        };
        assert_eq!(stored_gen, gen);
        assert_eq!(ds.get_kvattr(&inode, "a").await.unwrap(), pad);
        if len > limit {
            assert!(
                blocks > inline_blocks,
                "{name} step {step}, len {len}: missing spill"
            );
        } else {
            assert_eq!(
                blocks, inline_blocks,
                "{name} step {step}, len {len}: unexpected spill"
            );
        }
    }
    ds.release_inode_handle(&mut inode).await;
    ds.close().await.unwrap();
}

async fn test_shared_inode_attrs(ds: &Arc<Dataset>) {
    const WORKERS: usize = 5;
    const ROUNDS: usize = 600;
    const RESERVED: [&[u8]; 3] = [&[], &[1; 7], &[2; MAX_RESERVED_SIZE]];
    const VALUES: [&[u8]; 4] = [&[3; 64], &[4; 8192], &[5; 6144], &[6; 512]];
    const TEMP: &[u8] = &[7; 128];
    const NORMAL: u32 = KvSetOption::None as u32;
    const HIGH: u32 = KvSetOption::HighPriority as u32;

    let mut inode = ds.create_inode(InodeType::DIR).await.unwrap();
    // Leave less than 4 KiB in the 64 KiB SA nvlist. The two larger
    // values go to ZAP, while the smaller ones fit in SA.
    for i in 0..8 {
        let pad: &[u8] = if i < 7 { &[0; 8192] } else { &[0; 4096] };
        ds.set_kvattr(&mut inode, format!("pad{i}"), pad, NORMAL)
            .await
            .unwrap();
    }
    ds.set_kvattr(&mut inode, "moving", VALUES[0], HIGH)
        .await
        .unwrap();

    // Each writer changes one attribute per round. The next round cannot
    // start until all readers have finished checking the current one.
    let barrier = Arc::new(tokio::sync::Barrier::new(WORKERS));
    let mut workers = tokio::task::JoinSet::new();
    for worker in 0..WORKERS {
        let ds = ds.clone();
        let barrier = barrier.clone();
        let mut h = ds
            .get_inode_handle(inode.ino, inode.gen, false)
            .await
            .unwrap();
        workers.spawn(async move {
            for round in 1..=ROUNDS {
                let reserved = RESERVED[round % RESERVED.len()];
                let value = VALUES[round % VALUES.len()];
                barrier.wait().await;
                match worker {
                    0 => {
                        ds.set_attr(&mut h, reserved).await.unwrap();
                    }
                    1 => {
                        ds.set_kvattr(&mut h, "moving", value, HIGH).await.unwrap();
                    }
                    2 if round % 2 == 1 => {
                        ds.set_kvattr(&mut h, "temp", TEMP, NORMAL).await.unwrap();
                    }
                    2 => {
                        ds.remove_kvattr(&mut h, "temp").await.unwrap();
                    }
                    _ => {
                        let attr = ds.get_attr(&h).await.unwrap();
                        assert_eq!(attr.gen, h.gen);
                        assert!(
                            attr.reserved == reserved
                                || attr.reserved == RESERVED[(round - 1) % RESERVED.len()],
                            "round {round}: invalid reserved data, length {}",
                            attr.reserved.len()
                        );
                        let kv = ds.get_kvattr(&h, "moving").await.unwrap();
                        assert!(
                            kv == value || kv == VALUES[(round - 1) % VALUES.len()],
                            "round {round}: invalid moving value, length {}",
                            kv.len()
                        );
                        match ds.get_kvattr(&h, "temp").await {
                            Ok(v) => assert_eq!(v, TEMP),
                            Err(e) => assert_eq!(e.kind(), ErrorKind::NotFound),
                        }
                    }
                }

                // Once all writes finish, the previous round's values are
                // no longer valid. The next round waits for these checks.
                barrier.wait().await;
                if worker == 3 {
                    assert_eq!(
                        ds.get_attr(&h).await.unwrap().reserved,
                        reserved,
                        "round {round}"
                    );
                    assert_eq!(
                        ds.get_kvattr(&h, "moving").await.unwrap(),
                        value,
                        "round {round}"
                    );
                    let temp = ds.get_kvattr(&h, "temp").await;
                    if round % 2 == 1 {
                        assert_eq!(temp.unwrap(), TEMP, "round {round}");
                    } else {
                        assert_eq!(
                            temp.unwrap_err().kind(),
                            ErrorKind::NotFound,
                            "round {round}"
                        );
                    }
                }
            }
            ds.release_inode_handle(&mut h).await;
        });
    }
    while let Some(result) = workers.join_next().await {
        result.unwrap();
    }

    assert_eq!(
        ds.get_attr(&inode).await.unwrap().reserved,
        RESERVED[ROUNDS % RESERVED.len()]
    );
    assert_eq!(
        ds.get_kvattr(&inode, "moving").await.unwrap(),
        VALUES[ROUNDS % VALUES.len()]
    );
    assert_eq!(
        ds.get_kvattr(&inode, "temp").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    ds.delete_inode(&mut inode, InodeType::DIR).await.unwrap();
    ds.release_inode_handle(&mut inode).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn uzfs_attr_test() {
    let dsname = "uzfs_attr_test/ds";
    let uzfs_test_env = UzfsTestEnv::new(100 * 1024 * 1024);
    uzfs_env_init().await;

    let ds = Arc::new(
        Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Meta,
            4096,
            false,
            None,
        )
        .await
        .unwrap(),
    );

    test_shared_inode_attrs(&ds).await;

    // In the first case the HP write causes the spill. In the second
    // case the normal value has already spilled before the HP write.
    for len in [512, 1024] {
        let mut inode = ds.create_inode(InodeType::DIR).await.unwrap();
        let normal = vec![1; len];
        let high = [2; 512];
        ds.set_kvattr(&mut inode, "name1", &normal, KvSetOption::None as u32)
            .await
            .unwrap();
        ds.set_kvattr(&mut inode, "name2", &high, KvSetOption::HighPriority as u32)
            .await
            .unwrap();
        assert_eq!(ds.get_kvattr(&inode, "name1").await.unwrap(), normal);
        assert_eq!(ds.get_kvattr(&inode, "name2").await.unwrap(), high);
        ds.remove_kvattr(&mut inode, "name1").await.unwrap();
        assert_eq!(
            ds.get_kvattr(&inode, "name1").await.unwrap_err().kind(),
            ErrorKind::NotFound
        );
        assert_eq!(ds.get_kvattr(&inode, "name2").await.unwrap(), high);
        assert_eq!(ds.list_kvattrs(&inode).await.unwrap(), ["name2"]);
        ds.delete_inode(&mut inode, InodeType::DIR).await.unwrap();
        ds.release_inode_handle(&mut inode).await;
    }

    let mut handles = Vec::new();
    for worker in 0..16 {
        let ds_cloned = ds.clone();
        handles.push(tokio::spawn(async move {
            // Ordered keys make the sequence of updates reproducible per worker.
            let mut rng = StdRng::seed_from_u64(worker);
            let mut kvs = BTreeMap::<String, Vec<u8>>::new();
            let inode_type = if worker % 2 == 0 {
                InodeType::DIR
            } else {
                InodeType::FILE
            };
            let mut ino_hdl = ds_cloned.create_inode(inode_type).await.unwrap();
            assert!(ds_cloned
                .get_attr(&ino_hdl)
                .await
                .unwrap()
                .reserved
                .is_empty());

            for round in 0..50 {
                let size = match round % 5 {
                    0 => MAX_RESERVED_SIZE,
                    1 => 0,
                    _ => rng.gen_range(1..MAX_RESERVED_SIZE),
                };
                let mut reserved = vec![0; size];
                rng.fill(reserved.as_mut_slice());
                ds_cloned.set_attr(&mut ino_hdl, &reserved).await.unwrap();
                assert_eq!(
                    ds_cloned.get_attr(&ino_hdl).await.unwrap().reserved,
                    reserved
                );

                for _ in 0..10 {
                    let new_key = kvs.is_empty() || rng.gen_bool(0.3);
                    let key = if new_key {
                        let key_size = rng.gen_range(1..256);
                        (&mut rng)
                            .sample_iter(&Alphanumeric)
                            .take(key_size)
                            .map(char::from)
                            .collect()
                    } else {
                        let index = rng.gen_range(0..kvs.len());
                        kvs.keys().nth(index).unwrap().clone()
                    };

                    let value = if new_key || rng.gen_bool(0.8) {
                        let mut value = vec![0; rng.gen_range(1..1024)];
                        rng.fill(value.as_mut_slice());
                        value
                    } else {
                        Vec::new()
                    };

                    if value.is_empty() {
                        ds_cloned.remove_kvattr(&mut ino_hdl, &key).await.unwrap();
                        kvs.remove(&key).unwrap();
                        assert_eq!(
                            ds_cloned
                                .get_kvattr(&ino_hdl, &key)
                                .await
                                .unwrap_err()
                                .kind(),
                            ErrorKind::NotFound
                        );
                    } else {
                        ds_cloned
                            .set_kvattr(
                                &mut ino_hdl,
                                &key,
                                &value,
                                KvSetOption::HighPriority as u32,
                            )
                            .await
                            .unwrap();
                        kvs.insert(key, value);
                    }

                    let mut stored_keys = ds_cloned.list_kvattrs(&ino_hdl).await.unwrap();
                    stored_keys.sort();
                    assert_eq!(
                        kvs.keys().collect::<Vec<_>>(),
                        stored_keys.iter().collect::<Vec<_>>(),
                        "worker {worker}, round {round}"
                    );

                    for (k, v) in &kvs {
                        let value = ds_cloned.get_kvattr(&ino_hdl, k).await.unwrap();
                        assert_eq!(*v, value);
                    }

                    assert_eq!(
                        ds_cloned.get_attr(&ino_hdl).await.unwrap().reserved,
                        reserved
                    );
                }
            }
            ds_cloned
                .delete_inode(&mut ino_hdl, inode_type)
                .await
                .unwrap();
            ds_cloned.release_inode_handle(&mut ino_hdl).await;
        }));
    }

    for handle in handles {
        handle.await.unwrap();
    }

    ds.close().await.unwrap();
    uzfs_env_fini().await;
}

async fn test_reduce_max(dsname: &str, dev_path: &str) {
    let ds = Dataset::init(dsname, dev_path, DatasetType::Data, 4096, false, None)
        .await
        .unwrap();
    let (objs, gen) = ds.create_objects(4).await.unwrap();

    let mut hdl0 = ds.get_inode_handle(objs[0], gen, true).await.unwrap();
    let mut hdl1 = ds.get_inode_handle(objs[1], gen, true).await.unwrap();
    let mut hdl2 = ds.get_inode_handle(objs[2], gen, true).await.unwrap();
    let mut hdl3 = ds.get_inode_handle(objs[3], gen, true).await.unwrap();

    // original max > blksize of obj0 > reduced max, but is not power of 2
    let data0 = vec![1; 3 << 9];
    ds.write_object(&hdl0, 0, false, vec![&data0])
        .await
        .unwrap();
    let obj_attr0 = ds.get_object_attr(&hdl0).await.unwrap();
    assert_eq!(obj_attr0.blksize, data0.len() as u32);
    // original max > blksize of obj1 > reduced max, is power of 2
    let data1 = vec![1; 4 << 9];
    ds.write_object(&hdl1, 0, false, vec![&data1])
        .await
        .unwrap();
    let blksize1 = ds.get_object_attr(&hdl1).await.unwrap().blksize;
    assert_eq!(blksize1, data1.len() as u32);
    // blksize of obj2 > original max > reduced max
    let data2 = vec![1; 9 << 9];
    ds.write_object(&hdl2, 0, false, vec![&data2])
        .await
        .unwrap();
    let blksize2 = ds.get_object_attr(&hdl2).await.unwrap().blksize;
    assert_eq!(blksize2, 4096);
    // original max > reduced max > blksize of obj3
    let data3 = vec![1; 1 << 9];
    ds.write_object(&hdl3, 0, false, vec![&data3])
        .await
        .unwrap();
    assert_eq!(
        ds.get_object_attr(&hdl3).await.unwrap().blksize,
        data3.len() as u32
    );
    ds.release_inode_handle(&mut hdl0).await;
    ds.release_inode_handle(&mut hdl1).await;
    ds.release_inode_handle(&mut hdl2).await;
    ds.release_inode_handle(&mut hdl3).await;
    ds.close().await.unwrap();

    let ds = Dataset::init(dsname, dev_path, DatasetType::Data, 1024, false, None)
        .await
        .unwrap();
    let mut hdl0 = ds.get_inode_handle(objs[0], gen, true).await.unwrap();
    let mut hdl1 = ds.get_inode_handle(objs[1], gen, true).await.unwrap();
    let mut hdl2 = ds.get_inode_handle(objs[2], gen, true).await.unwrap();
    let mut hdl3 = ds.get_inode_handle(objs[3], gen, true).await.unwrap();
    ds.write_object(&hdl0, data0.len() as u64, false, vec![&data0])
        .await
        .unwrap();
    assert_eq!(ds.get_object_attr(&hdl0).await.unwrap().blksize, 2048);
    ds.write_object(&hdl1, data1.len() as u64, false, vec![&data1])
        .await
        .unwrap();
    assert_eq!(ds.get_object_attr(&hdl1).await.unwrap().blksize, blksize1);
    ds.write_object(&hdl2, data2.len() as u64, false, vec![&data2])
        .await
        .unwrap();
    assert_eq!(ds.get_object_attr(&hdl2).await.unwrap().blksize, blksize2);
    ds.write_object(&hdl3, 0, false, vec![&data2])
        .await
        .unwrap();
    assert_eq!(ds.get_object_attr(&hdl3).await.unwrap().blksize, 1024);
    ds.release_inode_handle(&mut hdl0).await;
    ds.release_inode_handle(&mut hdl1).await;
    ds.release_inode_handle(&mut hdl2).await;
    ds.release_inode_handle(&mut hdl3).await;
    ds.close().await.unwrap();
}

async fn test_increase_max(dsname: &str, dev_path: &str) {
    let ds = Dataset::init(dsname, dev_path, DatasetType::Data, 1024, false, None)
        .await
        .unwrap();
    let (objs, gen) = ds.create_objects(3).await.unwrap();

    let mut hdl0 = ds.get_inode_handle(objs[0], gen, true).await.unwrap();
    let mut hdl1 = ds.get_inode_handle(objs[1], gen, true).await.unwrap();
    let mut hdl2 = ds.get_inode_handle(objs[2], gen, true).await.unwrap();
    // blksize of obj0 > increased max > original max
    let data0 = vec![1; 9 << 9];
    ds.write_object(&hdl0, 0, false, vec![&data0])
        .await
        .unwrap();
    assert_eq!(ds.get_object_attr(&hdl0).await.unwrap().blksize, 1024);
    // increased max > blksize of obj1 > original max
    let data1 = vec![1; 3 << 9];
    ds.write_object(&hdl1, 0, false, vec![&data1])
        .await
        .unwrap();
    assert_eq!(ds.get_object_attr(&hdl1).await.unwrap().blksize, 1024);
    // increased max > orignal max > blksize of obj2
    let data2 = vec![1; 1 << 9];
    ds.write_object(&hdl2, 0, false, vec![&data2])
        .await
        .unwrap();
    assert_eq!(ds.get_object_attr(&hdl2).await.unwrap().blksize, 512);
    ds.release_inode_handle(&mut hdl0).await;
    ds.release_inode_handle(&mut hdl1).await;
    ds.release_inode_handle(&mut hdl2).await;
    ds.close().await.unwrap();

    let ds = Dataset::init(dsname, dev_path, DatasetType::Data, 4096, false, None)
        .await
        .unwrap();
    let mut hdl0 = ds.get_inode_handle(objs[0], gen, true).await.unwrap();
    let mut hdl1 = ds.get_inode_handle(objs[1], gen, true).await.unwrap();
    let mut hdl2 = ds.get_inode_handle(objs[2], gen, true).await.unwrap();
    ds.write_object(&hdl0, data0.len() as u64, false, vec![&data0])
        .await
        .unwrap();
    assert_eq!(ds.get_object_attr(&hdl0).await.unwrap().blksize, 1024);
    ds.write_object(&hdl1, data1.len() as u64, false, vec![&data1])
        .await
        .unwrap();
    assert_eq!(ds.get_object_attr(&hdl1).await.unwrap().blksize, 1024);
    ds.write_object(&hdl2, data2.len() as u64, false, vec![&data0])
        .await
        .unwrap();
    assert_eq!(ds.get_object_attr(&hdl2).await.unwrap().blksize, 4096);
    ds.release_inode_handle(&mut hdl0).await;
    ds.release_inode_handle(&mut hdl1).await;
    ds.release_inode_handle(&mut hdl2).await;
    ds.close().await.unwrap();
}

#[tokio::test]
async fn uzfs_block_test() {
    let dsname = "uzfs_block_test/ds";
    let uzfs_test_env = UzfsTestEnv::new(100 * 1024 * 1024);
    uzfs_env_init().await;
    test_reduce_max(dsname, uzfs_test_env.get_dev_path()).await;
    test_increase_max(dsname, uzfs_test_env.get_dev_path()).await;
    uzfs_env_fini().await;
}

#[ignore]
#[test]
fn uzfs_sync_test() {
    let mut obj = 0;
    let dev_path = "/tmp/uzfs.img";
    let _ = std::fs::remove_file(dev_path);
    let mut stored_data = Vec::<u64>::new();
    let key = "ababaa";
    let mut stored_value: Vec<u8> = Vec::new();
    let mut stored_mtime = timespec::default();
    for i in 0..10 {
        // smallest write block is 16K
        // file is divided by several 256K blocks
        let file_blocks = rand::thread_rng().gen_range(64..=128);
        let mut write_data = Vec::new();
        if i < 99 {
            for _ in 0..file_blocks {
                let mut write_blocks_remained = 16;
                while write_blocks_remained > 0 {
                    let blocks = rand::thread_rng().gen_range(1..=write_blocks_remained);
                    write_data.push(blocks);
                    write_blocks_remained -= blocks;
                }
            }
            write_data.push(2);
        }
        let mut rng = rand::thread_rng();
        let value: Vec<u8> = (0..64).map(|_| rng.gen()).collect();
        let mtime = timespec {
            tv_sec: rng.gen(),
            tv_nsec: rng.gen(),
        };

        match unsafe { fork() } {
            Ok(ForkResult::Parent { child, .. }) => {
                let status = waitpid(child, None).unwrap();
                if let WaitStatus::Exited(_, res) = status {
                    obj = res as u64;
                } else {
                    println!("{status:?} not expected");
                    abort();
                }
            }
            Ok(ForkResult::Child) => {
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let obj = rt.block_on(async move {
                    let dsname = "uzfs_sync_test/ds";
                    if obj == 0 {
                        let mut options = std::fs::OpenOptions::new();
                        options
                            .write(true)
                            .create(true)
                            .open(dev_path)
                            .unwrap()
                            .set_len(128 << 20)
                            .unwrap();
                    }
                    uzfs_env_init().await;
                    let ds = Arc::new(
                        Dataset::init(dsname, dev_path, DatasetType::Data, 262144, false, None)
                            .await
                            .unwrap(),
                    );

                    if obj == 0 {
                        obj = ds.create_objects(1).await.unwrap().0[0];
                    } else {
                        let mut obj_hdl = ds.get_inode_handle(obj, u64::MAX, true).await.unwrap();
                        let read_mtime = ds.get_object_attr(&obj_hdl).await.unwrap().mtime;
                        assert_eq!(read_mtime.tv_sec, stored_mtime.tv_sec);
                        assert_eq!(read_mtime.tv_nsec, stored_mtime.tv_nsec);
                        let v = ds.get_kvattr(&obj_hdl, key).await.unwrap();
                        assert_eq!(v, stored_value);
                        ds.release_inode_handle(&mut obj_hdl).await;
                    }

                    // check data written before
                    let mut offset = 0;
                    let mut obj_hdl = ds.get_inode_handle(obj, u64::MAX, true).await.unwrap();
                    for (i, len) in stored_data.into_iter().enumerate() {
                        let size = len << 14;
                        for (idx, ele) in ds
                            .read_object(&obj_hdl, offset, size)
                            .await
                            .unwrap()
                            .into_iter()
                            .enumerate()
                        {
                            if ele != i as u8 {
                                println!(
                                    "offset: {offset}, size: {size}, idx: {idx}, {ele} != {i}"
                                );
                                abort();
                            }
                        }
                        offset += size;
                    }
                    assert_eq!(ds.get_object_attr(&obj_hdl).await.unwrap().size, offset);
                    ds.truncate_object(&mut obj_hdl, 0, 0).await.unwrap();

                    let mut writer_handles = Vec::<JoinHandle<()>>::with_capacity(write_data.len());
                    offset = 0;
                    for (i, len) in write_data.into_iter().enumerate() {
                        let ds_cloned = ds.clone();
                        let size = len << 14;
                        writer_handles.push(tokio::task::spawn(async move {
                            let data = vec![i as u8; size as usize];
                            let sync = rand::thread_rng().gen_bool(0.5);
                            let mut obj_hdl = ds_cloned
                                .get_inode_handle(obj, u64::MAX, true)
                                .await
                                .unwrap();
                            ds_cloned
                                .write_object(&obj_hdl, offset, sync, vec![&data])
                                .await
                                .unwrap();
                            ds_cloned.release_inode_handle(&mut obj_hdl).await;
                        }));
                        offset += size;
                    }

                    for handle in writer_handles {
                        handle.await.unwrap();
                    }

                    ds.sync_object(&obj_hdl).await;
                    ds.set_kvattr(&mut obj_hdl, key, &value, KvSetOption::NeedLog as u32)
                        .await
                        .unwrap();
                    ds.set_object_mtime(&mut obj_hdl, mtime.tv_sec, mtime.tv_nsec)
                        .await
                        .unwrap();
                    ds.sync_object(&obj_hdl).await;

                    assert_eq!(ds.get_object_attr(&obj_hdl).await.unwrap().size, offset);
                    ds.release_inode_handle(&mut obj_hdl).await;
                    obj
                });
                exit(obj as i32);
            }
            Err(err) => panic!("unexpected error: {err}"),
        }

        stored_data = write_data;
        stored_value = value;
        stored_mtime = mtime;
    }

    let _ = std::fs::remove_file(dev_path);
}

#[tokio::test(flavor = "multi_thread")]
async fn uzfs_write_read_test() {
    let dsname = "uzfs_write_read_test/ds";
    let uzfs_test_env = UzfsTestEnv::new(100 * 1024 * 1024);
    uzfs_env_init().await;

    let concurrency = 64;
    let ds = Arc::new(
        Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Data,
            65536,
            false,
            None,
        )
        .await
        .unwrap(),
    );

    for _ in 0..10 {
        let mut handles = Vec::with_capacity(concurrency);
        let obj = ds.create_objects(1).await.unwrap().0[0];
        let blksize = 16 << 10;
        for i in 0..concurrency {
            let ds = ds.clone();
            let offset = blksize * i;
            handles.push(tokio::spawn(async move {
                let data: Vec<_> = (0..blksize).map(|_| rand::thread_rng().gen()).collect();
                let mut obj_hdl = ds.get_inode_handle(obj, u64::MAX, true).await.unwrap();
                ds.write_object(&obj_hdl, offset as u64, false, vec![&data])
                    .await
                    .unwrap();
                let read = ds
                    .read_object(&obj_hdl, offset as u64, blksize as u64)
                    .await
                    .unwrap();
                ds.release_inode_handle(&mut obj_hdl).await;
                assert!(read == data);
            }));
        }

        for handle in handles {
            handle.await.unwrap();
        }
        let mut obj_hdl = ds.get_inode_handle(obj, u64::MAX, true).await.unwrap();
        ds.delete_object(&mut obj_hdl).await.unwrap();
        ds.release_inode_handle(&mut obj_hdl).await;
    }

    ds.close().await.unwrap();

    // Exercise a partial first block, a full batch and a short final
    // batch across the 64 MiB boundary, with an unaligned iovec split.
    let offset = (64 << 20) - (512 << 10) - 123;
    let mut payload = vec![0u8; (2 << 20) + 246];
    StdRng::seed_from_u64(42).fill(payload.as_mut_slice());
    let (first, second) = payload.split_at(123_456);
    let size = payload.len() as u64;
    for blksize in [512, 4096, 64 << 10, 256 << 10] {
        let ds = Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Data,
            blksize,
            true,
            None,
        )
        .await
        .unwrap();
        let obj = ds.create_objects(1).await.unwrap().0[0];
        let mut hdl = ds.get_inode_handle(obj, u64::MAX, true).await.unwrap();
        ds.write_object(&hdl, offset, true, vec![first, second])
            .await
            .unwrap();
        ds.wait_synced().await;
        let attr = ds.get_object_attr(&hdl).await.unwrap();
        assert_eq!(attr.blksize, blksize);
        assert_eq!(attr.size, offset + size);
        assert_eq!(ds.read_object(&hdl, offset, size).await.unwrap(), payload);
        ds.release_inode_handle(&mut hdl).await;
        ds.close().await.unwrap();
    }
    uzfs_env_fini().await;
}

#[tokio::test]
async fn uzfs_truncate_test() {
    let dsname = "uzfs-truncate-test-pool/ds";
    let uzfs_test_env = UzfsTestEnv::new(100 * 1024 * 1024);
    uzfs_env_init().await;

    let blksize = 65536;
    let ds = Arc::new(
        Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Data,
            blksize,
            false,
            None,
        )
        .await
        .unwrap(),
    );

    let iters = 10000;
    let (objs, gen) = ds.create_objects(iters).await.unwrap();
    let obj_groups: Vec<Vec<u64>> = objs.chunks(100).map(|v| v.to_owned()).collect();

    let max_end_size = blksize * 2;
    let handles: Vec<_> = obj_groups
        .into_iter()
        .map(|obj_group| {
            let ds = ds.clone();
            tokio::spawn(async move {
                let mut total_data: Vec<u8> = vec![0; max_end_size as usize];
                for obj in obj_group {
                    let write_size = rand::thread_rng().gen_range(512..max_end_size) as u64;
                    let truncate_size = rand::thread_rng().gen_range(512..max_end_size) as u64;
                    total_data.fill(0);
                    let mut obj_hdl = ds.get_inode_handle(obj, gen, true).await.unwrap();

                    let data = vec![1; write_size as usize];
                    let end_size = if rand::thread_rng().gen_bool(0.5) {
                        total_data[..data.len()].copy_from_slice(&data);
                        total_data[(truncate_size as usize)..].fill(0);
                        ds.write_object(&obj_hdl, 0, false, vec![&data])
                            .await
                            .unwrap();
                        ds.truncate_object(&mut obj_hdl, 0, truncate_size)
                            .await
                            .unwrap();
                        truncate_size
                    } else {
                        total_data[(truncate_size as usize)..].fill(0);
                        total_data[..data.len()].copy_from_slice(&data);
                        ds.truncate_object(&mut obj_hdl, 0, truncate_size)
                            .await
                            .unwrap();
                        ds.write_object(&obj_hdl, 0, false, vec![&data])
                            .await
                            .unwrap();
                        std::cmp::max(write_size, truncate_size)
                    };

                    let read_off = rand::thread_rng().gen_range(0..end_size);
                    let read_size =
                        rand::thread_rng().gen_range(0..(max_end_size as u64 - read_off));
                    let actually_read = std::cmp::min(end_size - read_off, read_size);
                    let data = ds.read_object(&obj_hdl, read_off, read_size).await.unwrap();
                    assert_eq!(actually_read, data.len() as u64);
                    assert_eq!(
                        data,
                        total_data[(read_off as usize)..((read_off + actually_read) as usize)]
                    );

                    let obj_attr = ds.get_object_attr(&obj_hdl).await.unwrap();
                    assert_eq!(obj_attr.size, end_size);
                    let obj_blksize = obj_attr.blksize;
                    if obj_blksize < blksize {
                        assert!(obj_blksize >= end_size as u32);
                    } else {
                        assert_eq!(obj_blksize, blksize);
                    }

                    ds.delete_object(&mut obj_hdl).await.unwrap();
                    ds.release_inode_handle(&mut obj_hdl).await;
                }
            })
        })
        .collect();

    for handle in handles {
        handle.await.unwrap();
    }

    ds.close().await.unwrap();
    uzfs_env_fini().await;
}

#[tokio::test]
async fn next_block_test() {
    let dsname = "next_block_test/ds";
    let uzfs_test_env = UzfsTestEnv::new(100 * 1024 * 1024);
    uzfs_env_init().await;

    let ds = Dataset::init(
        dsname,
        uzfs_test_env.get_dev_path(),
        DatasetType::Data,
        0,
        false,
        None,
    )
    .await
    .unwrap();

    let obj = ds.create_objects(1).await.unwrap().0[0];
    let mut ino_hdl = ds.get_inode_handle(obj, u64::MAX, true).await.unwrap();
    let data = vec![1; 65536];
    ds.write_object(&ino_hdl, 65536, false, vec![&data])
        .await
        .unwrap();
    ds.write_object(&ino_hdl, 262144, false, vec![&data])
        .await
        .unwrap();

    ds.wait_synced().await;
    let (off, size) = ds.object_next_block(&ino_hdl, 0).await.unwrap().unwrap();
    assert_eq!(off, 65536);
    assert_eq!(size, 65536);
    let (off, size) = ds
        .object_next_block(&ino_hdl, 65536 * 2)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(off, 262144);
    assert_eq!(size, 65536);

    ds.release_inode_handle(&mut ino_hdl).await;
    ds.close().await.unwrap();
    uzfs_env_fini().await;
}

const PREFIX: &str = "qwertyuiopasdfghjkl-";

#[tokio::test]
async fn dentry_test() {
    let dsname = "dentry_test/ds";
    let uzfs_test_env = UzfsTestEnv::new(100 * 1024 * 1024);
    uzfs_env_init().await;
    let ds = Dataset::init(
        dsname,
        uzfs_test_env.get_dev_path(),
        DatasetType::Meta,
        0,
        false,
        None,
    )
    .await
    .unwrap();

    fn verify_dentries(dentries: Vec<UzfsDentry>) {
        for dentry in &dentries {
            assert_eq!(
                dentry.name,
                CString::new(format!("{PREFIX}{}", dentry.value)).unwrap()
            );
        }
        let mut values: Vec<_> = dentries.into_iter().map(|d| d.value).collect();
        values.sort();
        for (j, value) in values.into_iter().enumerate() {
            assert_eq!(j as u64, value);
        }
    }

    for _ in 0..100 {
        let mut ino_hdl = ds.create_inode(InodeType::DIR).await.unwrap();
        let ndentries = 2000;
        for j in 0..ndentries {
            ds.create_dentry(&mut ino_hdl, &format!("{PREFIX}{j}"), j)
                .await
                .unwrap();
        }

        let (dentries, done) = ds.iterate_dentry(&ino_hdl, 0, 1 << 20).await.unwrap();
        assert!(done);
        assert_eq!(dentries.len(), ndentries as usize);
        verify_dentries(dentries);

        let mut dentries = Vec::new();
        let mut whence = 0;
        loop {
            let (dentries_part, done) = ds.iterate_dentry(&ino_hdl, whence, 1 << 9).await.unwrap();
            dentries.extend(dentries_part);
            whence = dentries.last().unwrap().whence;
            if done {
                break;
            }
        }
        assert_eq!(dentries.len(), ndentries as usize);
        verify_dentries(dentries);
        ds.delete_inode(&mut ino_hdl, InodeType::DIR).await.unwrap();
        ds.release_inode_handle(&mut ino_hdl).await;
    }

    ds.close().await.unwrap();
    uzfs_env_fini().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn read_zero_copy_test() {
    let dsname = "read_zero_copy_test/ds";
    let uzfs_test_env = UzfsTestEnv::new(100 * 1024 * 1024);
    uzfs_env_init().await;
    let ds = Arc::new(
        Dataset::init(
            dsname,
            uzfs_test_env.get_dev_path(),
            DatasetType::Data,
            0,
            false,
            None,
        )
        .await
        .unwrap(),
    );

    for _ in 0..128 {
        let nobjs = 128;
        let objs = ds.create_objects(nobjs).await.unwrap().0;
        let handles: Vec<_> = objs
            .into_iter()
            .map(|obj| {
                let ds = ds.clone();
                tokio::spawn(async move {
                    let mut ino_hdl = ds.get_inode_handle(obj, u64::MAX, true).await.unwrap();

                    let off = thread_rng().gen_range(0..65536);
                    let size = thread_rng().gen_range(16384..65536);
                    let buf = vec![123; size];
                    ds.write_object(&ino_hdl, off, false, vec![&buf])
                        .await
                        .unwrap();
                    let read_buf = ds
                        .read_object_zero_copy(&ino_hdl, off, size as u64)
                        .await
                        .unwrap();
                    let mut data_read = Vec::new();
                    for slice in read_buf.as_slices() {
                        data_read.extend_from_slice(slice);
                    }
                    assert_eq!(data_read, buf, "slices: {:?}", read_buf.as_slices());
                    drop(read_buf);

                    ds.delete_object(&mut ino_hdl).await.unwrap();
                    ds.release_inode_handle(&mut ino_hdl).await;
                })
            })
            .collect();
        for handle in handles {
            handle.await.unwrap();
        }
    }

    let obj = ds.create_objects(1).await.unwrap().0[0];
    let mut hdl = ds.get_inode_handle(obj, u64::MAX, true).await.unwrap();
    ds.write_object(&hdl, 0, false, vec![&[42; 4096]])
        .await
        .unwrap();
    let eof = ds.read_object_zero_copy(&hdl, 4096, 1).await.unwrap();
    assert!(eof.as_slices().is_empty());
    drop(eof);

    // Close must wait for the outstanding zero-copy buffer.
    let buf = ds.read_object_zero_copy(&hdl, 0, 4096).await.unwrap();
    let mut close = std::pin::pin!(ds.close());
    assert!(futures::poll!(&mut close).is_pending());

    // Dropping on a non-Tokio thread must schedule release on the read runtime.
    std::thread::spawn(move || drop(buf)).join().unwrap();
    ds.release_inode_handle(&mut hdl).await;
    tokio::time::timeout(Duration::from_secs(10), close)
        .await
        .unwrap()
        .unwrap();
    uzfs_env_fini().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn inode_create_delete_test() {
    let dsname = "inode_create_delete_test/ds";
    let uzfs_test_env = UzfsTestEnv::new(1024 * 1024 * 1024);
    uzfs_env_init().await;
    for _ in 0..10 {
        let ds = Arc::new(
            Dataset::init(
                dsname,
                uzfs_test_env.get_dev_path(),
                DatasetType::Meta,
                0,
                false,
                None,
            )
            .await
            .unwrap(),
        );

        let mut sb_handle = ds.get_superblock_inode_handle().await.unwrap();
        let sb_ino = sb_handle.ino;
        println!("sb_ino: {}", sb_ino);
        ds.release_inode_handle(&mut sb_handle).await;

        ds.claim_inode(13, 2, InodeType::FILE).await.unwrap();

        ds.claim_inode(213, 2, InodeType::FILE).await.unwrap();

        ds.claim_inode(325, 2, InodeType::FILE).await.unwrap();

        let tasks = (0..1000)
            .map(|_| {
                let ds = ds.clone();
                tokio::spawn(async move {
                    for _ in 0..100 {
                        let itype = if rand::thread_rng().gen_bool(0.5) {
                            InodeType::FILE
                        } else {
                            InodeType::DIR
                        };

                        let mut ino_hdl = ds.create_inode(itype).await.unwrap();
                        assert!(ino_hdl.ino % 2 == 0, "ino: {}", ino_hdl.ino);
                        ds.delete_inode(&mut ino_hdl, itype).await.unwrap();
                        ds.release_inode_handle(&mut ino_hdl).await;
                    }
                })
            })
            .collect::<Vec<_>>();
        for task in tasks {
            task.await.unwrap();
        }

        ds.close().await.unwrap();
    }
    uzfs_env_fini().await;
}

async fn random_init_close_test(dev_path: &str, dsname: &str, hostid: u64) {
    uzfs_env_init().await;
    for _ in 0..10 {
        let secs = thread_rng().gen_range(0..10);
        if secs > 0 {
            sleep(Duration::from_secs(secs)).await;
        }

        let res = Dataset::init(
            dsname,
            dev_path,
            DatasetType::Meta,
            0,
            false,
            Some(MultihostConfig {
                hostid: hostid.to_string(),
                import_delay: Duration::from_secs(21),
                fail_delay: Box::new(|| Duration::from_secs(12)),
            }),
        )
        .await;

        match res {
            Ok(ds) => {
                sleep(Duration::from_secs(5)).await;
                ds.wait_synced().await;
                sleep(Duration::from_secs(5)).await;
                ds.close().await.unwrap();
            }
            Err(e) if e.kind() == ErrorKind::Other => {
                println!("error: {e:?}");
            }
            Err(e) => panic!("unexpected init error: {e:?}"),
        }
    }
    uzfs_env_fini().await;
}

fn fork_and_test(dev_path: &str, dsname: &str, hostid: u64) -> Pid {
    match unsafe { fork().unwrap() } {
        ForkResult::Parent { child } => child,
        ForkResult::Child => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(random_init_close_test(dev_path, dsname, hostid));
            exit(0);
        }
    }
}

#[test]
#[ignore]
fn uzfs_multihost_test() {
    let dsname = "multihost_test/ds";
    let uzfs_test_env = UzfsTestEnv::new(100 * 1024 * 1024);

    let children = (1..=10)
        .map(|i| fork_and_test(uzfs_test_env.get_dev_path(), dsname, i))
        .collect::<Vec<_>>();

    for child in children {
        let res = waitpid(child, None).unwrap();
        assert!(matches!(res, WaitStatus::Exited(_, 0)), "res: {:?}", res);
    }
}
