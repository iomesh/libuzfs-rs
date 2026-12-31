#!/bin/bash

set -e

TOP_SRCDIR=$1
ENABLE_DEBUG=${2:-no}
ENABLE_ASAN=${3:-no}

ZFS_DIR=${TOP_SRCDIR}/zfs
PROFILE=release
[ "$ENABLE_DEBUG" = yes ] && PROFILE=debug
[ "$ENABLE_ASAN" = yes ] && PROFILE+=-asan
INSTALL_DIR=${LIBUZFS_INSTALL_DIR:-${TOP_SRCDIR}/install/standalone/${PROFILE}}
LIBUZFS=${INSTALL_DIR}/lib/libuzfs.a
LIBUZFS_PC=${INSTALL_DIR}/lib/pkgconfig/libuzfs.pc

CFLAGS="-fPIC -O2 -g -fno-omit-frame-pointer"
if [ "${ENABLE_DEBUG}" = "yes" ]; then
    CFLAGS="-fPIC -fno-omit-frame-pointer"
fi;

build_libuzfs_lib() {
    cd "${ZFS_DIR}"
    ./autogen.sh
    # Keep object files from different configurations separate.
    BUILD_DIR=$(mktemp -d)
    trap 'rm -rf "$BUILD_DIR"' EXIT
    cd "$BUILD_DIR"
    CFLAGS=${CFLAGS} "${ZFS_DIR}/configure" --with-config=user --enable-shared=no --enable-debuginfo=${ENABLE_DEBUG} --enable-debug=${ENABLE_DEBUG} --enable-asan=${ENABLE_ASAN} --prefix=${INSTALL_DIR}
    make gitrev
    cd lib
    make -j && make install
    cd ../include
    make && make install
    cd ${TOP_SRCDIR}
}

# The Rust taskq bindings and the cached C library must agree on dispatch flags.
[ -f "${LIBUZFS}" ] && [ -f "${LIBUZFS_PC}" ] &&
    cmp -s "${ZFS_DIR}/include/sync_ops.h" "${INSTALL_DIR}/include/libzfs/sync_ops.h" && {
    exit 0
}

git submodule sync --recursive
build_libuzfs_lib
# The cached checkout can move when copied into a container.
sed -i 's|^prefix=.*|prefix=${pcfiledir}/../..|' "${LIBUZFS_PC}"
