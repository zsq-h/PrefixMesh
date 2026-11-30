#!/usr/bin/env bash
# Track process start time so stale PID files cannot stop an unrelated process.
managed_alive() {
  local name="$1" pid birth now
  [[ -f ".runtime/$name.pid" ]] || return 1
  read -r pid birth < ".runtime/$name.pid"
  [[ "$pid" =~ ^[0-9]+$ && "$birth" =~ ^[0-9]+$ && -r /proc/$pid/stat ]] || return 1
  now="$(awk '{print $22}' "/proc/$pid/stat" 2>/dev/null)" || return 1
  [[ "$now" == "$birth" && "$(awk '{print $3}' "/proc/$pid/stat" 2>/dev/null)" != Z ]]
}
managed_start() {
  local name="$1" pid birth
  shift
  if managed_alive "$name"; then return 0; fi
  nohup "$@" > ".runtime/$name.log" 2>&1 < /dev/null &
  pid=$!
  birth="$(awk '{print $22}' "/proc/$pid/stat")"
  printf '%s %s\n' "$pid" "$birth" > ".runtime/$name.pid"
}
managed_stop() {
  local name="$1" pid birth
  if managed_alive "$name"; then
    read -r pid birth < ".runtime/$name.pid"
    if [[ "$name" == gpu-* && "$(ps -o pgid= -p "$pid" | tr -d ' ')" == "$pid" ]]; then
      kill -TERM -- "-$pid" 2>/dev/null || true
    else
      kill -TERM "$pid" 2>/dev/null || true
    fi
    for _ in $(seq 1 100); do
      if ! managed_alive "$name"; then break; fi
      sleep .1
    done
    if managed_alive "$name"; then
      printf '%s is still running (PID %s)\n' "$name" "$pid" >&2
      return 1
    fi
  fi
  rm -f ".runtime/$name.pid"
}

