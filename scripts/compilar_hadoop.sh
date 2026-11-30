#!/usr/bin/env bash
# Compila as consultas MapReduce com o javac e as bibliotecas do próprio Hadoop instalado.
set -euo pipefail
source "$(dirname "$0")/comum.sh"

cd "$REPO/hadoop"
rm -rf build
mkdir -p build/classes
javac -encoding UTF-8 -cp "$(hadoop classpath)" -d build/classes $(find src/main/java -name '*.java')
jar cfe build/logs-mapreduce.jar br.ufpel.ippd.logs.Driver -C build/classes .
echo "Gerado: $JAR"
