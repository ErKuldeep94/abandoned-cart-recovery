#!/bin/sh
set -eu
cd "$(dirname "$0")"
mkdir -p build
classes=$(mktemp -d build/classes.XXXXXX)
trap 'rm -rf "$classes"' EXIT
if command -v javac >/dev/null 2>&1; then
    javac --release 17 -encoding UTF-8 -d "$classes" src/recovery/*.java
else
    java -m jdk.compiler/com.sun.tools.javac.Main -source 17 -target 17 -Xlint:-options -encoding UTF-8 -d "$classes" src/recovery/*.java
fi
if [ "${1:-}" = "package" ]; then
    if command -v jar >/dev/null 2>&1; then
        jar --create --file recovery.jar --main-class recovery.Main -C "$classes" .
    else
        java -m jdk.jartool/sun.tools.jar.Main --create --file recovery.jar --main-class recovery.Main -C "$classes" .
    fi
    java -jar recovery.jar verify
else
    java -cp "$classes" recovery.Main "$@"
fi
