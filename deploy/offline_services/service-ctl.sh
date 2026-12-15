#!/bin/sh
set -eu
umask 077
root=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
cd "$root"
if [ ! -x "$root/python/bin/python3.12" ]; then
    echo 'Bundled Python unavailable. Extract the complete Linux x86_64 tar.gz on an executable filesystem.' >&2
    exit 1
fi
export LD_LIBRARY_PATH="$root/python/lib"
exec "$root/python/bin/python3.12" -I -S -B "$root/ops/manager.py" "$@"
