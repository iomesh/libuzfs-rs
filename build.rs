use std::{env, fs, process::Command};

fn main() {
    println!("cargo:rerun-if-env-changed=ENABLE_ASAN");
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=scripts/build_libuzfs_src.sh");
    println!("cargo:rerun-if-changed=src/bindings/wrapper.h");
    println!("cargo:rerun-if-changed=src/io/wrapper.h");
    println!("cargo:rerun-if-changed=zfs");

    let root = fs::canonicalize(".").unwrap();
    let mut profile = env::var("PROFILE").unwrap();
    let enable_debug = if profile == "release" { "no" } else { "yes" };
    let enable_asan = env::var("ENABLE_ASAN").unwrap_or_else(|_| "no".to_owned());

    if enable_asan == "yes" {
        profile.push_str("-asan");
    }
    let target = env::var("TARGET").unwrap();
    let install = root.join("install").join(target).join(profile);

    let status = Command::new("make")
        .env("LIBUZFS_INSTALL_DIR", &install)
        .env("ENABLE_DEBUG", enable_debug)
        .env("ENABLE_ASAN", enable_asan)
        .args(["-C", root.to_str().unwrap(), "build_libuzfs_src"])
        .status()
        .expect("failed to make libuzfs");

    assert!(status.success(), "failed to build libuzfs");
    env::set_var("PKG_CONFIG_PATH", install.join("lib/pkgconfig"));

    // probe_library tells cargo all link info of libuzfs automatically
    let lib = pkg_config::probe_library("libuzfs").unwrap();

    let bindings = bindgen::Builder::default()
        .clang_args(
            lib.include_paths
                .iter()
                .map(|path| format!("-I{}", path.to_string_lossy())),
        )
        .clang_args(
            lib.link_paths
                .iter()
                .map(|path| format!("-L{}", path.to_string_lossy())),
        )
        .clang_args(lib.libs.iter().map(|lib| format!("-l{lib}")))
        .header("src/bindings/wrapper.h")
        .allowlist_function("libuzfs_.*")
        .allowlist_function("taskq_.*")
        .allowlist_var("UZFS_TASKQ_NO_ID")
        .allowlist_file("taskq*")
        .allowlist_var("dmu_ot.*")
        .allowlist_type("DMU_OT.*")
        .derive_default(true)
        .derive_copy(false)
        .generate()
        .expect("Unable to generate bindings");

    bindings
        .write_to_file("src/bindings/sys.rs")
        .expect("Couldn't write bindings!");

    cc::Build::new()
        .file("src/context/libcontext.c")
        .compile("libcontext");

    let context_bindings = bindgen::Builder::default()
        .header("src/context/libcontext.h")
        .generate()
        .unwrap();
    context_bindings
        .write_to_file("src/context/libcontext.rs")
        .unwrap();

    let aio_bindings = bindgen::Builder::default()
        .header("src/io/wrapper.h")
        .generate()
        .unwrap();
    aio_bindings.write_to_file("src/io/aio.rs").unwrap();
}
