#!/usr/bin/env bash
# Runs the whole Breeze test suite on an available iPhone simulator.
# Used by the release workflow and safe to run locally.
set -euo pipefail

cd "$(dirname "$0")/.."

udid="$(xcrun simctl list devices available --json | python3 -c '
import json, re, sys

devices = json.load(sys.stdin)["devices"]

# Runtime identifiers look like ...SimRuntime.iOS-27-2, sometimes with a suffix after the version.
def version(runtime):
    match = re.search(r"\.SimRuntime\.iOS-(\d+(?:-\d+)*)", runtime)
    return [int(part) for part in match.group(1).split("-")] if match else None

runtimes = sorted((r for r in devices if version(r)), key=version, reverse=True)
for runtime in runtimes:
    for device in devices[runtime]:
        if device["name"].startswith("iPhone"):
            print(device["udid"])
            sys.exit(0)
sys.exit("No available iPhone simulator")
')"

echo "Testing on simulator $udid"
# Boot first so the tests' timing checks don't absorb a cold simulator boot.
xcrun simctl bootstatus "$udid" -b > /dev/null

xcodebuild test \
    -scheme Breeze \
    -destination "platform=iOS Simulator,id=$udid"
