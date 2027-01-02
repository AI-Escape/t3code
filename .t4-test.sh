#!/bin/bash
# t4 fork dev helper: run server tests (or a command) in a Node 26 container.
# usage: ./.t4-test.sh <vitest path filters...>   |   ./.t4-test.sh --cmd "<shell>"
if [ "$1" = "--cmd" ]; then shift; CMD="$*"; else CMD="pnpm exec vp test run $*"; fi
CMD="mkdir -p /tmp/h; $CMD"
checkout="$(cd "$(dirname "$0")" && pwd)"
t3="$HOME/.t3"

# The tools that the tests and the code they run call, as on CI's runner (AI-925).
# Git must be 2.48 or newer, which Debian 13 has in its backports. The name
# follows the recipe, so a changed tool or pnpm version builds a new image. t4's
# cleanup removes one that nobody used for days; the next run builds it again.
pnpm="$(sed -nE 's/.*"packageManager": "(pnpm@[^"+]+).*/\1/p' "$checkout/package.json")"
recipe="FROM node:26-trixie
RUN curl -fsSLo /tmp/ms.deb https://packages.microsoft.com/config/debian/13/packages-microsoft-prod.deb && \
  dpkg -i /tmp/ms.deb && rm /tmp/ms.deb && \
  echo 'deb http://deb.debian.org/debian trixie-backports main' >/etc/apt/sources.list.d/backports.list && \
  apt-get update && apt-get install -y --no-install-recommends powershell rsync zstd && \
  apt-get install -y --no-install-recommends -t trixie-backports git && rm -rf /var/lib/apt/lists/*
RUN npm install -g $pnpm"
image="t3code-test:$(sha256sum <<<"$recipe" | cut -c1-12)"
if ! docker image inspect "$image" >/dev/null 2>&1; then
  echo "Building the test image $image" >&2
  docker build -q -t "$image" - <<<"$recipe" >/dev/null || exit
fi

# A test connects to `localhost.`, which Docker's own hosts file lacks.
run=(docker run --rm --add-host localhost.:127.0.0.1 -e HOME=/tmp/h -e CI=1 -e NO_COLOR=1 -e VP_GIT_HOOKS=0)
# A worktree keeps its git data in the main clone. Without it, git refuses to run
# in the checkout, which one test does. Read-only, because every worktree shares
# it; so an install must not set the clone's hooks path (VP_GIT_HOOKS).
git_dir="$(git -C "$checkout" rev-parse --path-format=absolute --git-common-dir)"
case "$git_dir" in "" | "$checkout"/*) ;; *) run+=(-v "$git_dir:$git_dir:ro") ;; esac

if ! [ "$(dirname "$checkout")" -ef "$t3/worktrees" ]; then
  exec "${run[@]}" --user 1000:1000 -v "$checkout":/src -w /src/apps/server "$image" bash -c "$CMD"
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
exec "${run[@]}" -e pnpm_config_store_dir=/t3/.pnpm-store "$image" bash -c '
  mkdir /t3 && ln -s /mnt/t3/.pnpm-store /t3/.pnpm-store && ln -s "/mnt/t3/worktrees/$1" /src &&
    cd /src/apps/server && exec setpriv --reuid=1000 --regid=1000 --clear-groups --no-new-privs bash -c "$2"
' _ "${checkout##*/}" "$CMD"
