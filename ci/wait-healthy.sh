#!/bin/sh
# Wait for every container in the compose project to report a healthy status.
#
# Used instead of `compose up --wait` because podman-compose does not support
# the --wait flag. Usage: ci/wait-healthy.sh <podman|docker> [timeout_seconds]
set -e

PODMAN="${1:-podman}"
TIMEOUT="${2:-120}"
elapsed=0

while [ "$elapsed" -lt "$TIMEOUT" ]; do
	ids=$($PODMAN compose ps -q)
	if [ -n "$ids" ]; then
		pending=0
		for id in $ids; do
			status=$($PODMAN inspect -f '{{.State.Health.Status}}' "$id" 2>/dev/null || echo "unknown")
			case "$status" in
				healthy) ;;
				unhealthy)
					echo "container $id is unhealthy" >&2
					exit 1
					;;
				*) pending=1 ;;
			esac
		done
		if [ "$pending" -eq 0 ]; then
			echo "all compose services are healthy"
			exit 0
		fi
	fi
	sleep 2
	elapsed=$((elapsed + 2))
done

echo "timed out after ${TIMEOUT}s waiting for compose services to become healthy" >&2
exit 1
