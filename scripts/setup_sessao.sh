#!/usr/bin/env bash
# Preparação de uma sessão nova do ambiente (4 nós: master + worker-1..3).
# Executar uma vez por sessão, no master.
set -euo pipefail
source "$(dirname "$0")/comum.sh"
exigir_master

# O DNS dos workers pode demorar a ficar pronto depois da criação dos pods.
# O nome completo de cada worker vem da configuração SSH do ambiente; o nome
# curto só passa a resolver depois que iniciar-cluster.sh ajusta /etc/hosts.
echo 'Aguardando resolução de nomes dos workers...'
for w in worker-1 worker-2 worker-3; do
  fqdn=$(ssh -G "$w" | awk '$1 == "hostname" {print $2}')
  for _ in $(seq 60); do getent hosts "$fqdn" > /dev/null && break; sleep 5; done
  getent hosts "$fqdn" || { echo "ERRO: $fqdn não resolve após 5 min" >&2; exit 1; }
done

"$HOME/iniciar-cluster.sh"

echo 'Aguardando saída do modo de segurança do HDFS...'
hdfs dfsadmin -safemode wait

"$REPO/scripts/compilar_hadoop.sh"
"$REPO/scripts/enviar_hdfs.sh" "$@"

# Conferência: 3 DataNodes e 3 NodeManagers.
dn=$(hdfs dfsadmin -report 2>/dev/null | sed -n 's/^Live datanodes (\([0-9]*\)).*/\1/p')
nm=$(yarn node -list 2>/dev/null | sed -n 's/^Total Nodes:\([0-9]*\).*/\1/p')
echo "DataNodes ativos: ${dn:-0}   NodeManagers ativos: ${nm:-0}"
if [ "${dn:-0}" != 3 ] || [ "${nm:-0}" != 3 ]; then
  echo "ATENÇÃO: cluster incompleto; não meça nesta sessão." >&2
  exit 1
fi
echo "Cluster pronto."
