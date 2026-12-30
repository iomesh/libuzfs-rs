# libuzfs-rs

Rust APIs for userworld ZFS(uZFS)
[English Readme](README.md)

## 目标

ZFS 是一款功能强大的文件系统，凭借其出色的特性，如写时复制（COW）、快照功能以及 ZFS Send/Receive 等，赢得了广泛的认可。因此，在开发新的用户态文件系统时，我们希望充分利用 ZFS 现有的优势进行构建。同时，ZFS 模块之间的清晰分层结构也为我们自定义模块，如 ZFS VDEV 层，提供了极大的便利。

近年来，Rust 作为一种新兴编程语言逐渐崭露头角。它通过严格的编译期检查，有效地解决了困扰许多 C/C++ 开发者的并发和内存管理难题。Rust 的异步编程生态系统也日趋完善，其中 Tokio 这类强大的运行时（Runtime）更是让开发者能够轻松开发 IO 密集型应用。此外，Rust 还与 C 语言具有兼容的应用二进制接口（ABI），这让我们能够方便地复用现有的 C 代码。

libuzfs-rs 的核心目标是基于 ZFS 提供 Rust API，并尽量减小将 ZFS 代码运行在 Rust 异步运行时中的额外开销。这样，使用者就能更加迅速地实现一个高性能的用户态文件系统。

## 开始上手

### 环境准备

#### Ubuntu

1. 安装编译 ZFS 需要的依赖

` sudo apt install uuid-dev libblkid-dev libudev-dev libtirpc-dev`

2. 安装 Rust

`curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh`

### 运行已有代码

#### 单测

`make test`

#### uzfs-bench

默认测试 8、64、256 KiB 三种数据块大小，均关闭普通数据块校验。48 个并发任务各自操作一个 4 GiB 对象，每个任务同时最多一个请求。每组先用 1 MiB 同步顺序写填满 192 GiB，等待 TXG 同步，再依次跑 1 MiB 全量顺序读、4 KiB 随机读和 4 KiB 随机同步写。随机偏移按 4 KiB 对齐，每项预热 5 秒、测量 60 秒。读使用零拷贝接口。

**`--create` 允许格式化目标，可能覆盖数据。** 仅使用专用空盘或预先创建的测试文件，需为 192 GiB 数据以及元数据、日志和写时复制预留空间。每组结束后会删除本组对象并导出池，保留 `uzfsbench/ds`。再次运行时省略 `--create`。

```sh
cargo build --release --bin uzfs-bench
./target/release/uzfs-bench /path/to/disposable-device --create
./target/release/uzfs-bench /path/to/disposable-device --block-kib 64
```

可用 `--workers`、`--file-mib`、`--warmup-secs` 和 `--random-secs` 调整规模和时长。以 `HEADER,` 和 `RESULT,` 开头的行包含每组的请求数、耗时、IOPS、MiB/s、平均延迟和 P99 延迟（微秒）。

### libuzfs-rs组件

#### Dataset

Dataset 对应 ZFS 中 Dataset，区别在于 libuzfs-rs 中对于一个盘只会创建一个 Dataset

```rust
pub struct Dataset {
    dhp: *mut libuzfs_dataset_handle_t,
    zhp: *mut libuzfs_zpool_handle_t,
    poolname: CString,
    metrics: Box<UzfsMetrics>,
}

pub async fn init(
    dsname: &str,
    dev_path: &str,
    dstype: DatasetType,
    max_blksize: u32,
    already_formatted: bool,
    hostid: Option<MultihostConfig>,
) -> Result<Self> {}
pub async fn close(&self) -> Result<()> {}
```

新建或重新打开 Dataset 时，`Dataset::init` 会将数据集的 `checksum` 属性设为 `off` 并持久化。后续写入的普通数据块不再计算校验和，已有块在重写前保留原有校验方式。元数据仍然校验。

新池默认启用 `feature@lz4_compress`。在旧池上调用 `Dataset::init` 也会永久启用该特性，影响池内所有 Dataset。打开旧池前，请确认所有需要导入该池的系统都支持 LZ4。后续写入的间接块和 spill 块使用 LZ4，原有 LZJB 块在重写前仍按 LZJB 解压。普通数据块的压缩策略保持不变。

#### InodeHandle

作用类似 ZFS 中的 znode，用于操作元数据和数据

```rust
pub struct Dataset {
    dhp: *mut libuzfs_dataset_handle_t,
    zhp: *mut libuzfs_zpool_handle_t,
    poolname: CString,
    metrics: Box<UzfsMetrics>,
}

pub async fn get_inode_handle(&self, ino: u64, gen: u64, is_data_inode: bool) -> Result<InodeHandle> {}
pub async fn release_inode_handle(&self, ino_hdl: &mut InodeHandle) {}
```

#### 元数据操作

这里 inode 指的是元数据的 inode，因此 create_inode 创建的 inode 只能进行元数据操作如 attr 以及 dentry 相关的操作

```rust
pub async fn get_attr(&self, ino_hdl: &InodeHandle) -> Result<InodeAttr> {}
pub async fn set_attr(&self, ino_hdl: &mut InodeHandle, reserved: &[u8]) -> Result<u64> {}
pub async fn create_inode(&self, inode_type: InodeType) -> Result<InodeHandle> {}
pub async fn delete_inode(&self, ino_hdl: &mut InodeHandle, inode_type: InodeType) -> Result<u64> {}
```

#### 数据操作

create_objects 创建的 object 只能用于进行数据读写操作，这里命名有一些令人误解，虽然 object 的读写操作需要传入 InodeHandle，但是并不能对 object 的 InodeHandle 进行上一节中的 inode 的操作

```rust
pub async fn create_objects(&self, num_objs: usize) -> Result<(Vec<u64>, u64)> {}
pub async fn delete_object(&self, ino_hdl: &mut InodeHandle) -> Result<()> {}
pub async fn read_object(&self, ino_hdl: &InodeHandle, offset: u64, size: u64) -> Result<Vec<u8>> {}
pub async fn write_object(&self, ino_hdl: &InodeHandle, offset: u64, sync: bool, data: Vec<&[u8]>) -> Result<()> {}
```

### 简单示例

```rust
use uzfs::*;

#[tokio::main]
async fn main() {
    uzfs_env_init().await;
    let dev_path = std::env::args().nth(1).unwrap();
    let ds = Dataset::init("testzp/ds", &dev_path, DatasetType::Data, 0, false, None)
        .await
        .unwrap();

    // create a dir inode
    let mut dir_hdl = ds.create_inode(InodeType::DIR).await.unwrap();

    // create a file inode
    let mut file_hdl = ds.create_inode(InodeType::FILE).await.unwrap();

    // create a dentry for the file inode in the dir inode
    ds.create_dentry(&mut dir_hdl, "haha", file_hdl.ino)
        .await
        .unwrap();

    ds.release_inode_handle(&mut dir_hdl).await;
    ds.release_inode_handle(&mut file_hdl).await;

    ds.close().await.unwrap();
    uzfs_env_fini().await;
}
```
