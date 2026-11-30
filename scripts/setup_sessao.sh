#!/usr/bin/env bash
# Preparação de uma sessão nova do ambiente (4 nós: master + worker-1..3).
# Executar uma vez por sessão, no master.
set -euo pipefail
source "$(dirname "$0")/comum.sh"
exigir_master

"$HOME/iniciar-cluster.sh"

echo 'Aguardando saída do modo de segurança do HDFS...'
hdfs dfsadmin -safemode wait

"$REPO/scripts/compilar_hadoop.sh"
"$REPO/scripts/enviar_hdfs.sh" "$@"
