#!/bin/sh
# Project nREPL on an owner-only Unix socket. An nREPL runs any code it is sent
# and has no login, so it must never listen where another account can connect.
#
#   repl.sh serve        start the nREPL in the foreground
#   repl.sh connect      open an interactive client on the socket
#   repl.sh eval [CODE]  evaluate CODE, or stdin, in the running nREPL
#   repl.sh stop         stop the nREPL started by serve
#   repl.sh mcp ALIAS    run a clojure-mcp stdio server (mcp | mcp-light) on DAG_REPL_PORT
set -eu

cd "$(dirname "$0")/.."

dir=${XDG_STATE_HOME:-$HOME/.local/state}/dag-impl-cost
socket=$dir/nrepl.sock
pid_file=$dir/nrepl.pid
marker=-Ddag.repl.socket=$socket

die() {
  echo "repl.sh: $*" >&2
  exit 1
}

# MCP hosts may launch us without the login PATH that provides clojure.
ensure_clojure() {
  command -v clojure >/dev/null 2>&1 && return
  PATH=$("${SHELL:-/bin/sh}" -lc 'printf "\n%s" "$PATH"' | tail -n 1)
  export PATH
}

private_dir() {
  umask 077
  [ ! -L "$dir" ] || die "$dir is a symlink"
  mkdir -p "$dir"
  [ -n "$(find "$dir" -prune -type d -user "$(id -u)")" ] || die "$dir is not a directory or not owned by you"
  chmod 700 "$dir"
}

# Print the pid of the nREPL that serve started. A reused pid does not count.
# The marker is a JVM option because FreeBSD ps cuts a command line at 2048
# characters, before the program arguments that follow the classpath.
served_pid() {
  pid=$(cat "$pid_file" 2>/dev/null) && [ -n "$pid" ] || return 1
  case $(ps -ww -o command= -p "$pid" 2>/dev/null) in
    *"$marker"* | *"repl.sh serve"*) echo "$pid" ;;
    *) return 1 ;;
  esac
}

case ${1:-} in
  serve)
    ensure_clojure
    private_dir
    if pid=$(served_pid); then
      die "already running as pid $pid on $socket"
    fi
    if [ -e "$pid_file" ]; then
      rm -f "$socket" "$pid_file"
    elif [ -e "$socket" ]; then
      die "$socket exists but was not created by this script; stop its owner or remove it"
    fi
    echo $$ >"$pid_file"
    exec clojure "-J$marker" -M:dev:observability:observability-test scripts/repl_serve.clj --socket "$socket"
    ;;
  connect)
    ensure_clojure
    exec clojure -M:nrepl --connect --socket "$socket"
    ;;
  eval)
    [ $# -le 2 ] || die "quote the code as one argument"
    [ -S "$socket" ] || die "no nREPL on $socket; start it with: repl.sh serve"
    # babashka runs the client in a fraction of a second; a JVM takes several.
    command -v bb >/dev/null 2>&1 || ensure_clojure
    shift
    if command -v bb >/dev/null 2>&1; then
      exec bb scripts/repl_eval.clj "$socket" "$@"
    fi
    exec clojure -M:repl-eval "$socket" "$@"
    ;;
  stop)
    pid=$(served_pid) || die "no nREPL started by this script is running"
    kill "$pid"
    tries=0
    while kill -0 "$pid" 2>/dev/null; do
      tries=$((tries + 1))
      [ "$tries" -le 20 ] || die "pid $pid did not stop"
      sleep 1
    done
    rm -f "$socket" "$pid_file"
    ;;
  mcp)
    alias=${2:?usage: repl.sh mcp mcp|mcp-light}
    [ -n "${DAG_REPL_PORT:-}" ] ||
      die "set DAG_REPL_PORT to a loopback port forwarded to the nREPL socket; see README.md, Project REPL"
    ensure_clojure
    exec clojure "-X:$alias" :port "$DAG_REPL_PORT"
    ;;
  *)
    echo "usage: repl.sh serve | connect | eval [CODE] | stop | mcp ALIAS" >&2
    exit 2
    ;;
esac
