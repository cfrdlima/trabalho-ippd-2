# Variáveis compartilhadas pelos scripts (carregado com "source").
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DADOS_LOCAL="${DADOS_LOCAL:-/tmp/logs-ippd}"   # CSVs gerados (fora do home: não ocupam o salvamento)
HDFS_DADOS="${HDFS_DADOS:-/dados/logs}"
HDFS_SAIDAS="${HDFS_SAIDAS:-/saidas}"
JAR="$REPO/hadoop/build/logs-mapreduce.jar"
CONSULTAS_PY="$REPO/spark/consultas.py"

exigir_master() {
  if [[ "$(hostname)" != master ]]; then
    echo 'Execute este script somente no master.' >&2
    exit 1
  fi
}
