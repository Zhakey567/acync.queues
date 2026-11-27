#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
base=http://127.0.0.1:8000

wait_log() {
    local service=$1 marker=$2
    for ((i=0; i<40; i++)); do
        if docker compose logs --no-color --tail=200 "$service" | grep -F "$marker" >/dev/null; then
            printf '%s | %s\n' "$service" "$marker"
            return 0
        fi
        sleep 1
    done
    printf 'Не появилась строка в журнале %s: %s\n' "$service" "$marker" >&2
    return 1
}

restore_worker() {
    DEMO_ACK_DELAY=0 docker compose up -d --no-deps worker
}

trap restore_worker EXIT
DEMO_ACK_DELAY=120 docker compose up -d --no-deps worker
reply=$(curl -fsSi -H 'Content-Type: application/json' \
    -d '{"text":"повтор"}' "$base/jobs")
path=$(awk 'tolower($1) == "location:" {sub(/\r$/, "", $2); print $2}' <<<"$reply")
[[ "$path" == /jobs/* ]]
id=${path##*/}

wait_log worker "Waiting before ack id=$id"
wait_log api "Stored result id=$id"
before=$(curl -fsS "$base$path")
printf 'До остановки B: %s\n' "$before"

docker compose kill -s SIGKILL worker
# With B stopped, the requeued task remains visible as Ready.
for ((i=0; i<15; i++)); do
    counts=$(docker compose exec -T rabbitmq rabbitmqctl -q list_queues \
        name messages_ready messages_unacknowledged)
    if awk '$1=="tasks" && $2>=1 && $3==0 {seen=1} END {exit !seen}' <<<"$counts"; then
        break
    fi
    sleep 1
done
awk '$1=="tasks" && $2>=1 && $3==0 {print "tasks: Ready=" $2 ", Unacked=" $3; seen=1}
     END {exit !seen}' <<<"$counts"

restore_worker
trap - EXIT
wait_log worker "Received id=$id redelivered=True"
wait_log worker "Task acknowledged id=$id"
wait_log api "Duplicate result ignored id=$id"
after=$(curl -fsS "$base$path")
printf 'После повторной доставки: %s\n' "$after"
[[ "$before" == "$after" ]]
printf 'OK — результат и completedAt совпали.\n'
