#!/bin/sh
# Builds the GitHub release files for the version in build.sbt, in target/release:
#   data-highway-<version>.jar   the assembly jar
#   data-highway-<version>.zip   a folder with the jar, start.sh, application.conf and logback.xml
# Run it from anywhere; it runs `sbt assembly` (not the tests: run `sbt test` first).
set -eu
cd "$(dirname "$0")/../.."

version=$(sed -n 's/^version := "\([^"]*\)".*/\1/p' build.sbt)
[ -n "$version" ] || { echo "No version found in build.sbt" >&2; exit 1; }
name="data-highway-$version"

sbt -batch assembly
jar="target/scala-$(sed -n 's/^scalaVersion := "\([^"]*\)".*/\1/p' build.sbt)/$name.jar"
[ -f "$jar" ] || { echo "Missing $jar" >&2; exit 1; }

out=target/release
rm -rf "$out"
mkdir -p "$out/$name"
cp "$jar" "$out/"
cp "$jar" src/main/resources/application.conf src/main/resources/logback.xml "$out/$name/"
sed "s/@VERSION@/$version/g" scripts/release/start.sh > "$out/$name/start.sh"
chmod +x "$out/$name/start.sh"
(cd "$out" && zip -q -r "$name.zip" "$name")
ls -l "$out"
