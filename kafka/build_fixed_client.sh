#!/bin/bash
# Build the Kafka 4.3.2 client with one later fix, KAFKA-21808, and nothing else.   kafka/build_fixed_client.sh [--tests]
#
# Base: tag 4.3.2 (commit 0a6c96d3b61167f1141df2032f25f10fd6e118fe) of https://github.com/apache/kafka
# Fix:  commit 4b8e20789ae22e59a7c49a03cfd7a9e5a7d5c523 on branch 4.3 (pull request 24633), named in the ticket
# The fix changes only the client, so the broker stays the released 4.3.2. Needs git, Java 21 and the libraries of the
# 4.3.2 image in .build/libs-4.3.2 (./pilot.py run copies them there). Everything stays in .build/, which is not in git.
set -euo pipefail
cd "$(dirname "$0")/.."
BASE=0a6c96d3b61167f1141df2032f25f10fd6e118fe FIX=4b8e20789ae22e59a7c49a03cfd7a9e5a7d5c523
SRC=$PWD/.build/kafka-src OUT=$PWD/.build/libs-4.3.2-kafka21808
export JAVA_HOME=${PILOT_JAVA_HOME:-/opt/homebrew/opt/openjdk@21} GRADLE_USER_HOME=$PWD/.build/gradle
[ -d "$SRC" ] || { git init -q "$SRC"; git -C "$SRC" remote add origin https://github.com/apache/kafka.git; }
cd "$SRC"
git fetch -q --depth 1 origin $BASE
git fetch -q --depth 2 origin $FIX          # the fix and its parent, so that its change can be taken alone
git checkout -qf $BASE
git diff $FIX~1 $FIX | git apply --index    # stops here if the fix does not fit 4.3.2 exactly
git diff --cached --stat
./gradlew --no-daemon -q :clients:jar
[ "${1:-}" = --tests ] && ./gradlew --no-daemon :clients:test --tests '*.AsyncKafkaConsumerTest' --tests '*.ApplicationEventProcessorTest'
JAR=$(ls clients/build/libs/kafka-clients-4.3.2*.jar | grep -vE 'test|sources|javadoc')
rm -rf "$OUT" && cp -R ../libs-4.3.2 "$OUT" && rm "$OUT"/kafka-clients-*.jar && cp "$JAR" "$OUT/kafka-clients-4.3.2-kafka21808.jar"
shasum -a 256 "$OUT/kafka-clients-4.3.2-kafka21808.jar"
