#!/usr/bin/env bash
#
# This script runs unit tests for all packages in parallel and displays a clean summary.
# It captures output to temporary files and shows results at the end.
#
# Usage:
#     ./run-tests-parallel.sh
# Set ARTIFACT_DIR to collect a separate JUnit report for each package.
#

set -euo pipefail

# Create a temporary directory for test outputs
tmpdir=$(mktemp -d)
trap "rm -rf $tmpdir" EXIT

echo "Running tests in parallel..."
echo ""

# Run tests in parallel, capturing output
packages=("artcommon" "doozer" "elliott" "pyartcd" "ocp-build-data-validator")
pids=()

if [ -n "${ARTIFACT_DIR:-}" ]; then
    mkdir -p "$ARTIFACT_DIR"
fi

for pkg in "${packages[@]}"; do
    echo "  Starting: $pkg"
    pytest_args=()
    if [ -n "${ARTIFACT_DIR:-}" ]; then
        pytest_args+=("--junitxml=$ARTIFACT_DIR/junit-$pkg.xml")
    fi
    uv run pytest --verbose --color=no ${pytest_args[@]+"${pytest_args[@]}"} "$pkg/tests/" > "$tmpdir/$pkg.out" 2>&1 &
    pids+=($!)
done

echo ""
echo "Waiting for tests to complete..."

# Wait for all background jobs and track which failed
failed=0
failed_packages=()
for i in "${!pids[@]}"; do
    pkg="${packages[$i]}"
    if ! wait "${pids[$i]}"; then
        failed=1
        failed_packages+=("$pkg")
    fi
done

# Display results
echo ""
echo "=========================================="
echo "Test Results Summary"
echo "=========================================="
echo ""

for pkg in "${packages[@]}"; do
    if grep -q "FAILED" "$tmpdir/$pkg.out" || grep -q "ERROR" "$tmpdir/$pkg.out"; then
        echo "❌ $pkg: FAILED"
    else
        passed=$(awk '/ passed/{for (i = 2; i <= NF; i++) { gsub(/[[:punct:]]+$/, "", $i); if ($i == "passed" && $(i - 1) ~ /^[0-9]+$/) print $(i - 1) }}' "$tmpdir/$pkg.out" | tail -1)
        passed=${passed:-0}
        echo "✅ $pkg: $passed tests passed"
    fi
done

echo ""

# If any tests failed, show full output for failed packages
if [ $failed -ne 0 ]; then
    echo "=========================================="
    echo "Failed Test Details"
    echo "=========================================="
    echo ""

    for pkg in "${failed_packages[@]}"; do
        echo "==================== $pkg ===================="
        cat "$tmpdir/$pkg.out"
        echo ""
    done

    exit 1
fi

echo "All tests passed! ✨"
