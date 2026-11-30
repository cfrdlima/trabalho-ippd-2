#!/usr/bin/env bash
# Executa Q1-Q5 no Hadoop e no Spark sobre logs_exemplo.csv (HDFS),
# copia as saídas para resultados/validacao e compara com resultados_esperados.txt.
set -euo pipefail
source "$(dirname "$0")/comum.sh"
exigir_master

ENTRADA="$HDFS_DADOS/logs_exemplo.csv"
LOCAL="$REPO/resultados/validacao"
rm -rf "$LOCAL"
mkdir -p "$LOCAL/hadoop" "$LOCAL/spark"
hdfs dfs -rm -r -f -skipTrash "$HDFS_SAIDAS/hadoop" "$HDFS_SAIDAS/spark" >/dev/null 2>&1 || true

for q in q1 q2 q3 q4 q5; do
  echo "=== Hadoop $q"
  hadoop jar "$JAR" "$q" "$ENTRADA" "$HDFS_SAIDAS/hadoop/$q"
  hdfs dfs -get "$HDFS_SAIDAS/hadoop/$q" "$LOCAL/hadoop/"
done

echo '=== Spark q1..q5'
spark-submit --master yarn --deploy-mode client "$CONSULTAS_PY" todas "$ENTRADA" "$HDFS_SAIDAS/spark"
for q in q1 q2 q3 q4 q5; do
  hdfs dfs -get "$HDFS_SAIDAS/spark/$q" "$LOCAL/spark/"
done

status=0
for fw in hadoop spark; do
  echo "=== Validação $fw"
  python3 "$REPO/scripts/validar.py" "$LOCAL/$fw" | tee "$LOCAL/$fw.txt" || status=1
done
exit $status
