#!/bin/sh
set -eu
cd "$(dirname "$0")"
java -jar recovery.jar verify
for f in scenarios/*.txt; do
    echo "Replaying $f"
    case "$f" in
        scenarios/custom.txt) java -jar recovery.jar replay "$f" 5 35 65 ;;
        *) java -jar recovery.jar replay "$f" ;;
    esac
done
