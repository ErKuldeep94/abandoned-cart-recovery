#!/bin/sh
set -eu
cd "$(dirname "$0")"
case "${1:-verify}" in
  verify|junit) exec mvn test ;;
  package) exec mvn package ;;
  *) exec java -jar recovery-junit5.jar "$@" ;;
esac
