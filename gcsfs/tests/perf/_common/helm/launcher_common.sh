# shellcheck shell=bash
# Shared helpers sourced by benchmark scripts.
# Deliberately omits `set -euo pipefail` because callers such as lib.sh source
# this file under their own shell options.

[[ -n "${_GCSFS_LAUNCHER_COMMON_SOURCED:-}" ]] && return 0
_GCSFS_LAUNCHER_COMMON_SOURCED=1

retry() {
  (( $# > 0 )) || return 2
  local base_sleep="${RETRY_SLEEP:-5}"
  local max_attempts=3
  local attempt delay rc=1
  for ((attempt = 1; attempt <= max_attempts; attempt++)); do
    if "$@"; then
      return 0
    else
      rc=$?
    fi
    if (( attempt < max_attempts )); then
      delay=$((attempt * base_sleep))
      if (( delay > 0 )); then
        sleep "$delay"
      fi
    fi
  done
  return "$rc"
}

# Redact embedded URL credentials (://user:pass@) and query strings (?sig=...)
# from "$1" before printing user-supplied repo URLs or pip requirement specs.
# Keep these regexes in sync with _redact_urls in
# cloudbuild/macrobenchmarks/metrics/calculate.py.
redact_urls() {
  local -a sed_args=(
    -E
    -e 's|(://)[^/?#[:space:]"'"'"']+@|\1***@|g'
    -e 's|(\?)[^[:space:]"'"'"'#]+|\1...|g'
  )
  printf '%s' "${1:-}" | sed "${sed_args[@]}"
}
