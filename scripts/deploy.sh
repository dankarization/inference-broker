#!/bin/bash
# Put the committed HEAD on a host and restart the broker there.
#   scripts/deploy.sh SSH_HOST
# Settings stay on the host in ~/.config/ollama-inference-broker/broker.env.
# If the new release does not become healthy, the previous one is started again.
set -euo pipefail
host=${1:?usage: scripts/deploy.sh SSH_HOST}
cd "$(git rev-parse --show-toplevel)"
[ -z "$(git status --porcelain)" ] || { echo "commit your changes first" >&2; exit 1; }
release=$(git rev-parse --short=12 HEAD)
git archive HEAD | ssh -o BatchMode=yes "$host" "set -e
  dir=~/.local/share/ollama-inference-broker/releases/$release
  mkdir -p \$dir && tar -xf - -C \$dir
  echo BROKER_RELEASE_REVISION=$(git rev-parse HEAD) > \$dir/release.env"
ssh -o BatchMode=yes "$host" bash -s "$release" <<'REMOTE'
set -euo pipefail
release=$1 root=~/.local/share/ollama-inference-broker unit=ollama-inference-broker
port=$(sed -n 's/^BROKER_PORT=//p' ~/.config/ollama-inference-broker/broker.env)
url=http://127.0.0.1:${port:-8088}
previous=$(readlink "$root/current" || true)
start() {
  ln -sfn "$1" "$root/current.new" && mv -T "$root/current.new" "$root/current"
  install -m 644 "$root/current/systemd/$unit.service" ~/.config/systemd/user/
  systemctl --user daemon-reload
  systemctl --user restart "$unit"
  # They run from the release folder, which a later deploy removes.
  systemctl --user try-restart 'voice-laptop@*'
  for _ in $(seq 60); do
    curl -sf -m 2 "$url/healthz" >/dev/null && return 0
    sleep 0.5
  done
  return 1
}
if curl -s -m 5 "$url/healthz" | grep -q '"status": "busy"'; then
  echo "a job is running; try again when it finishes" >&2; exit 1
fi
if start "releases/$release"; then
  echo "running $release"
elif [ -n "$previous" ] && start "$previous"; then
  echo "$release failed its health check; $previous is running again" >&2; exit 1
else
  echo "$release failed its health check" >&2; exit 1
fi
# Keep three releases to go back to.
ls -1dt "$root"/releases/*/ | tail -n +4 | xargs -r rm -r
REMOTE
