#!/bin/sh
# Pull append-only files from other hosts and check that they only grew.
#
#   audit-pull.sh STORE
#
# STORE/sources has one file per line: NAME REMOTE-PATH SSH-ARGUMENTS...
# For each NAME the store keeps NAME.copy, the last good content, and NAME.log.
# A file that lost or changed earlier bytes is reported, exits 1, and never
# replaces the copy. Run this from an account the writing hosts cannot log in to.
set -u
umask 077

store=${1:?usage: audit-pull.sh STORE}
[ -f "$store/sources" ] || { echo "audit-pull: no $store/sources" >&2; exit 2; }
status=0

record() {
  echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $*" >>"$store/$name.log"
}

while read -r name path target; do
  case $name in '' | '#'*) continue ;; esac
  new=$store/$name.new
  copy=$store/$name.copy
  # shellcheck disable=SC2086 # the SSH arguments are separate words
  ssh -o BatchMode=yes -o StrictHostKeyChecking=yes -o ConnectTimeout=15 \
    $target "cat '$path'" </dev/null >"$new" 2>"$store/$name.err"
  rc=$?
  if [ "$rc" -eq 255 ]; then
    record "unreachable"
    [ "$status" -ne 0 ] || status=3
  elif [ "$rc" -ne 0 ]; then
    record "MISSING"
    echo "audit-pull: $name: $path cannot be read" >&2
    status=1
  elif [ -f "$copy" ] && ! head -c "$(($(wc -c <"$copy")))" "$new" | cmp -s - "$copy"; then
    mv "$new" "$store/$name.changed"
    record "CHANGED see $name.changed"
    echo "audit-pull: $name: earlier content of $path changed" >&2
    status=1
  else
    mv "$new" "$copy"
    record "ok $(($(wc -c <"$copy"))) bytes"
  fi
  rm -f "$new"
done <"$store/sources"
exit "$status"
