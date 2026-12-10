#!/usr/bin/env bash
set -euo pipefail

repo_root="$1"
build_root="$2"
src_dir="${repo_root}/thirdparty/jemalloc"
prefix="${build_root}/jemalloc"
work_dir="${build_root}/jemalloc-src"
stamp="${prefix}/.built"

if [[ -f "${stamp}" && -f "${prefix}/lib/libjemalloc.a" ]]; then
  exit 0
fi

jobs="$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 1)"

rm -rf "${work_dir}"
mkdir -p "${prefix}" "${work_dir}"
tar -C "${src_dir}" --exclude=.git -cf - . | tar -C "${work_dir}" -xf -

if [[ ! -f "${work_dir}/VERSION" ]]; then
  if version="$(git -C "${src_dir}" describe --long --abbrev=40 --match='[0-9]*.[0-9]*.[0-9]*' 2>/dev/null)"; then
    printf '%s\n' "${version}" > "${work_dir}/VERSION"
  fi
fi

cd "${work_dir}"
unset MAKEFLAGS

if [[ ! -x ./configure ]]; then
  autoconf
fi

./configure --prefix="${prefix}" --disable-shared --enable-static
make -j"${jobs}" build_lib_static
make install_include install_lib_static
touch "${stamp}"
