#!/usr/bin/env bash
# Gera as bases sintéticas (se ainda não existirem) e envia tudo ao HDFS.
# Uso: scripts/enviar_hdfs.sh [10k] [1m] [10m]   (padrão: as três)
set -euo pipefail
source "$(dirname "$0")/comum.sh"

declare -A REGISTROS=([10k]=10000 [1m]=1000000 [10m]=10000000)
BASES=("$@")
[[ ${#BASES[@]} -eq 0 ]] && BASES=(10k 1m 10m)

mkdir -p "$DADOS_LOCAL"
ARQUIVOS=("$REPO/dados/logs_exemplo.csv")
for nome in "${BASES[@]}"; do
  arq="$DADOS_LOCAL/logs_$nome.csv"
  if [[ ! -f "$arq" ]]; then
    # Parâmetros padrão do gerador: semente 42, 500 IPs.
    python3 "$REPO/dados/gerar_logs.py" --registros "${REGISTROS[$nome]}" --saida "$arq"
  fi
  ARQUIVOS+=("$arq")
done

hdfs dfs -mkdir -p "$HDFS_DADOS"
hdfs dfs -put -f "${ARQUIVOS[@]}" "$HDFS_DADOS/"
hdfs dfs -ls -h "$HDFS_DADOS"
