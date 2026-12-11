#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

python3 -m compileall -q signalfd_delivery_owner_validator tests
python3 -m unittest discover -s tests -v
python3 -m signalfd_delivery_owner_validator acceptance \
  --output artifacts/signalfd-acceptance-report.json
