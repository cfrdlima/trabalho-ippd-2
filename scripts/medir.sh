#!/usr/bin/env bash
# Experimentos de desempenho da consulta Q2 (acessos por IP).
#
# Uso: scripts/medir.sh [volume|paralelismo|todos]
#      variáveis opcionais: REPETICOES, EXECUCOES, PARALELISMOS, BASES
#      ex.: EXECUCOES=3 PARALELISMOS=8 scripts/medir.sh paralelismo
#
#  volume:      bases 10k, 1m e 10m com paralelismo P=4 nos dois frameworks
#  paralelismo: base 10m com P = 1, 2, 4 e 8
#
# P significa, nos dois frameworks, o número máximo de tarefas simultâneas:
#  Hadoop: mapreduce.job.running.map.limit = running.reduce.limit = reduces = P
#  Spark:  --num-executors P --executor-cores 1, spark.sql.shuffle.partitions = P
# A entrada é dividida em blocos de 32 MB nos dois frameworks
# (split.maxsize / spark.sql.files.maxPartitionBytes), para que haja tarefas
# suficientes para ocupar P=8.
#
# Tempo total: relógio de parede do comando hadoop jar / spark-submit completo
# (inicialização do cliente, submissão ao YARN, leitura do HDFS, processamento
# e escrita da saída no HDFS). A remoção da saída anterior fica fora da medição.
# Tempo interno: medido dentro do programa (Hadoop: submissão até fim do job;
# Spark: após criar a SparkSession até a escrita da saída).
set -euo pipefail
source "$(dirname "$0")/comum.sh"
exigir_master

MODO="${1:-todos}"
REPETICOES="${REPETICOES:-3}"
EXECUCOES="${EXECUCOES:-$(seq 1 "$REPETICOES")}"   # ex.: EXECUCOES=3 para repetir só a 3ª execução
PARALELISMOS="${PARALELISMOS:-1 2 4 8}"
BASES="${BASES:-10k 1m 10m}"
SPLIT=$((32 * 1024 * 1024))
CSV="$REPO/resultados/tempos.csv"
LOGS="$DADOS_LOCAL/logs-medicao"
declare -A REGISTROS=([10k]=10000 [1m]=1000000 [10m]=10000000)
mkdir -p "$LOGS" "$REPO/resultados"

[[ -f "$CSV" ]] || echo 'experimento,framework,base,registros,paralelismo,execucao,tempo_total_s,tempo_interno_s,inicio' > "$CSV"
[[ -f "$JAR" ]] || "$REPO/scripts/compilar_hadoop.sh"

"$REPO/scripts/coletar_ambiente.sh" > "$REPO/resultados/ambiente.txt" 2>&1 || true

agora() { date +%s.%N; }

executar() {  # experimento framework base P execucao
  local exp=$1 fw=$2 base=$3 p=$4 rep=$5
  local entrada="$HDFS_DADOS/logs_$base.csv"
  local saida="$HDFS_SAIDAS/medicao/$fw"
  local log="$LOGS/${exp}_${fw}_${base}_p${p}_r${rep}.log"
  hdfs dfs -rm -r -f -skipTrash "$saida" >/dev/null 2>&1 || true

  local inicio t0 t1 interno
  inicio=$(date -Iseconds)
  t0=$(agora)
  if [[ $fw == hadoop ]]; then
    hadoop jar "$JAR" \
      -D mapreduce.job.reduces="$p" \
      -D mapreduce.job.running.map.limit="$p" \
      -D mapreduce.job.running.reduce.limit="$p" \
      -D mapreduce.input.fileinputformat.split.maxsize="$SPLIT" \
      q2 "$entrada" "$saida" > "$log" 2>&1
    t1=$(agora)
    interno=$(sed -n 's/.*TEMPO_JOB_S=\([0-9.]*\).*/\1/p' "$log" | tail -1)
  else
    spark-submit --master yarn --deploy-mode client \
      --num-executors "$p" --executor-cores 1 \
      --conf spark.sql.files.maxPartitionBytes="$SPLIT" \
      "$CONSULTAS_PY" q2 "$entrada" "$saida" --particoes "$p" > "$log" 2>&1
    t1=$(agora)
    interno=$(sed -n 's/.*TEMPO_CONSULTA_S=\([0-9.]*\).*/\1/p' "$log" | tail -1)
  fi
  local total
  total=$(awk -v a="$t0" -v b="$t1" 'BEGIN{printf "%.3f", b-a}')
  echo "$exp,$fw,$base,${REGISTROS[$base]},$p,$rep,$total,${interno:-},$inicio" >> "$CSV"
  printf '%-12s %-7s %-4s P=%-2s exec %s: %8.3f s (interno %s s)\n' "$exp" "$fw" "$base" "$p" "$rep" "$total" "${interno:-?}"
}

# Uma execução de aquecimento por framework (não registrada): carrega caches do
# HDFS e do sistema de arquivos para que a primeira medição não seja penalizada.
aquecer() {
  echo 'Aquecimento (não registrado)...'
  hadoop jar "$JAR" q2 "$HDFS_DADOS/logs_10k.csv" "$HDFS_SAIDAS/medicao/aquecimento-h" > "$LOGS/aquecimento_hadoop.log" 2>&1
  spark-submit "$CONSULTAS_PY" q2 "$HDFS_DADOS/logs_10k.csv" "$HDFS_SAIDAS/medicao/aquecimento-s" > "$LOGS/aquecimento_spark.log" 2>&1
  hdfs dfs -rm -r -f -skipTrash "$HDFS_SAIDAS/medicao" >/dev/null 2>&1 || true
}

aquecer

if [[ $MODO == volume || $MODO == todos ]]; then
  for rep in $EXECUCOES; do
    for base in $BASES; do
      for fw in hadoop spark; do
        executar volume "$fw" "$base" 4 "$rep"
      done
    done
  done
fi

if [[ $MODO == paralelismo || $MODO == todos ]]; then
  for rep in $EXECUCOES; do
    for p in $PARALELISMOS; do
      for fw in hadoop spark; do
        executar paralelismo "$fw" 10m "$p" "$rep"
      done
    done
  done
fi

echo "Tempos registrados em $CSV"
