#!/bin/bash
# t4 fork dev helper: run server tests (or a command) in the Node 26 build container.
# usage: ./.t4-test.sh <vitest path filters...>   |   ./.t4-test.sh --cmd "<shell>"
if [ "$1" = "--cmd" ]; then shift; CMD="$*"; else CMD="pnpm exec vp test run $*"; fi
CMD="mkdir -p /tmp/h; npm install -g --prefix /tmp/h --silent pnpm@\$(node -p 'require(\"/src/package.json\").packageManager.split(\"@\")[1]') >/dev/null 2>&1; export PATH=/tmp/h/bin:\$PATH; $CMD"
checkout="$(cd "$(dirname "$0")" && pwd)"
t3="$HOME/.t3"
run=(docker run --rm -e HOME=/tmp/h -e CI=1 -e NO_COLOR=1)

if ! [ "$(dirname "$checkout")" -ef "$t3/worktrees" ]; then
  exec "${run[@]}" --user 1000:1000 -v "$checkout":/src -w /src/apps/server node:26-bookworm bash -c "$CMD"
fi

# pnpm hard-links packages from its store, and a hard link can't cross a mount:
# with only the checkout mounted, pnpm gave each worktree its own 6 GB, also when
# a plain `pnpm install` had linked it before (AI-921). So the checkout and the
# shared store come in under one mount, ~/.t3. Other worktrees are reachable too;
# everything else there when this starts is covered, T3's live databases
# (userdata) included. A folder added during a run is not.
mkdir -p "$t3/.pnpm-store"
run+=(-v "$t3":/mnt/t3)
shopt -s dotglob nullglob
for path in "$t3"/*; do
  name="${path##*/}"
  case "$name" in .pnpm-store | worktrees) continue ;; esac
  if [ -d "$path" ]; then
    run+=(--tmpfs "/mnt/t3/$name:ro")
  elif [ -e "$path" ]; then
    run+=(-v "/dev/null:/mnt/t3/$name:ro")
  fi
done
# Root only makes the links. The store keeps the name it has outside, so installs
# on both sides agree. /t3/worktrees stays absent: tests use paths inside it.
# t4's reaper looks for that store name in this command before it prunes.
# shellcheck disable=SC2016 # expands in the container
exec "${run[@]}" -e pnpm_config_store_dir=/t3/.pnpm-store node:26-bookworm bash -c '
  mkdir /t3 && ln -s /mnt/t3/.pnpm-store /t3/.pnpm-store && ln -s "/mnt/t3/worktrees/$1" /src &&
    cd /src/apps/server && exec setpriv --reuid=1000 --regid=1000 --clear-groups --no-new-privs bash -c "$2"
' _ "${checkout##*/}" "$CMD"
