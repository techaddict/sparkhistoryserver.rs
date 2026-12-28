#!/usr/bin/env bash
# Builds the plugin with our program for Linux on Intel and ARM. Needs cargo, Maven, Java 17 and
# cargo-zigbuild, which links for both: pip install cargo-zigbuild ziglang
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p plugin/programs
for machine in x86_64 aarch64; do
  target=$machine-unknown-linux-musl
  rustup target add "$target"
  cargo zigbuild --profile plugin -p shs-writer --target "$target"
  cp "${CARGO_TARGET_DIR:-target}/$target/plugin/shs-writer" "plugin/programs/shs-writer-linux-$machine"
done
mvn -B -q -f plugin/pom.xml package
ls -l plugin/target/spark-fast-history-*.jar
