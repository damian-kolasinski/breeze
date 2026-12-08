#!/usr/bin/env bash
# Runs the whole Breeze test suite on an available iPhone simulator.
# Used by the release workflow and safe to run locally.
set -euo pipefail

cd "$(dirname "$0")/.."

udid="$(xcrun simctl list devices available --json | python3 -c '
import json, sys

devices = json.load(sys.stdin)["devices"]
runtimes = sorted(
    (r for r in devices if ".SimRuntime.iOS-" in r),
    key=lambda r: [int(p) for p in r.rsplit("iOS-", 1)[1].split("-")],
    reverse=True,
)
for runtime in runtimes:
    for device in devices[runtime]:
        if device["name"].startswith("iPhone"):
            print(device["udid"])
            sys.exit(0)
sys.exit("No available iPhone simulator")
')"

echo "Testing on simulator $udid"
xcodebuild test \
    -scheme Breeze \
    -destination "platform=iOS Simulator,id=$udid" \
    -quiet
