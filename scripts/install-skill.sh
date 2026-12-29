#!/bin/sh
set -eu
root=$(CDPATH= cd -P -- "$(dirname -- "$0")" && pwd)
export IMPL_DAG_LAUNCHER=jar
exec "$root/bin/impl-dag" install --source "$root" "$@"
