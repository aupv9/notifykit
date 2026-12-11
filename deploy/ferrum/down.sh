#!/usr/bin/env bash
# Deletes the test cluster made by up.sh (images stay in Docker).
set -euo pipefail
k3d cluster delete "${CLUSTER:-notifykit}"
