#!/usr/bin/env bash
# Registra versões e recursos do cluster (configurados e físicos).
source "$(dirname "$0")/comum.sh"

echo "# Ambiente de execução — $(date -Iseconds)"
echo "## Versões"
hadoop version 2>&1 | head -1
spark-submit --version 2>&1 | grep -m1 -o 'version [0-9.]*'
java -version 2>&1 | head -1
python3 --version

echo "## Recursos físicos por nó (nproc / memória)"
for no in master $(cat "$HADOOP_HOME/etc/hadoop/workers"); do
  ssh -o BatchMode=yes -o ConnectTimeout=5 "$no" \
    'echo "$(hostname): $(nproc) CPUs, $(free -m | awk "/Mem/{print \$2}") MB"' 2>/dev/null \
    || echo "$no: indisponível"
done

echo "## Limite de CPU do contêiner (cgroup cpu.max: cota período; 'max' = sem limite)"
for no in master $(cat "$HADOOP_HOME/etc/hadoop/workers"); do
  ssh -o BatchMode=yes -o ConnectTimeout=5 "$no" \
    'echo "$(hostname): $(cat /sys/fs/cgroup/cpu.max 2>/dev/null || cat /sys/fs/cgroup/cpu/cpu.cfs_quota_us 2>/dev/null)"' 2>/dev/null
done

echo "## Recursos configurados no YARN (por NodeManager)"
yarn node -list -showDetails 2>/dev/null | grep -E 'worker|Configured Resources|memory|vCores' || true

echo "## HDFS"
hdfs dfsadmin -report 2>/dev/null | grep -E 'Live datanodes|Configured Capacity' | head -2
hdfs getconf -confKey dfs.blocksize
hdfs getconf -confKey dfs.replication
hdfs dfs -ls -h "$HDFS_DADOS" 2>/dev/null

echo "## Spark (spark-defaults.conf)"
grep -v '^#' "$SPARK_HOME/conf/spark-defaults.conf" | grep .
