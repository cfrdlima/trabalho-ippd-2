# Análise distribuída de registros de acesso com Hadoop e Spark

Projeto de Implementação — Introdução ao Processamento Paralelo e Distribuído (UFPel, 2026/2).

Consultas analíticas sobre registros sintéticos de acesso a um servidor web
(`timestamp,ip,recurso,status,bytes`), implementadas em **Hadoop MapReduce (Java)**
e **PySpark (DataFrames)**, lendo os dados do HDFS.

| ID | Consulta | Hadoop | Spark |
|----|----------|--------|-------|
| Q1 | Quantidade total de acessos | ✔ | ✔ |
| Q2 | Acessos por IP | ✔ | ✔ |
| Q3 | Acessos por status HTTP | ✔ | ✔ |
| Q4 | Soma de bytes por recurso | ✔ (opcional) | ✔ |
| Q5 | Dez recursos mais acessados | ✔ (opcional) | ✔ |

## Estrutura

```
dados/        gerar_logs.py, logs_exemplo.csv, resultados_esperados.txt (fornecidos)
hadoop/       consultas MapReduce (src/main/java/br/ufpel/ippd/logs) + pom.xml
spark/        consultas.py (Q1–Q5 em PySpark)
scripts/      preparação da sessão, envio ao HDFS, validação, medição e análise
resultados/   validação, tempos medidos, tabelas, gráficos, descrição do ambiente
relatorio/    relatório (LaTeX, modelo SBC) e PDF compilado
```

## Ambiente

Ambiente Xivoco da disciplina, imagem `gersoncavalheiro/spark-aula:3.5.0`, com
**4 nós** (master, worker-1, worker-2, worker-3):
Hadoop 3.5.0, Spark 3.5.6 sobre YARN (modo client), Java 17, Python 3.10.
Todos os comandos abaixo são executados no **master**.

Recursos: `nproc` mostra 8 CPUs no master e 4 em cada worker, mas o cgroup de
cada contêiner limita o uso a 1 CPU (`cpu.max` = `100000 100000`); cada
NodeManager anuncia 8 vCores e 8 GB ao YARN. Detalhes em `resultados/ambiente.txt`.

## 1. Preparar a sessão

Cada sessão do ambiente começa com o Hadoop parado e sem os dados no HDFS.

```bash
git clone https://github.com/cfrdlima/trabalho-ippd-2.git ippd && cd ippd
scripts/setup_sessao.sh
```

`setup_sessao.sh` executa, em ordem:

1. espera (até 5 min) o DNS resolver o nome completo dos três workers;
2. `~/iniciar-cluster.sh` (script do ambiente: formata o NameNode se necessário,
   `start-dfs.sh`, `start-yarn.sh`, publica as bibliotecas do Spark no HDFS);
3. `hdfs dfsadmin -safemode wait`;
4. `scripts/compilar_hadoop.sh` — compila com `javac` usando `hadoop classpath`
   e gera `hadoop/build/logs-mapreduce.jar`;
5. `scripts/enviar_hdfs.sh` — gera as bases e envia ao HDFS;
6. confere 3 DataNodes e 3 NodeManagers ativos. A última linha deve ser
   `Cluster pronto.`; se aparecer `ATENÇÃO: cluster incompleto`, não meça.

### Problemas encontrados no ambiente

**NodeManager `UNHEALTHY`** (`yarn node -list` mostra 2 nós; `yarn node -list -all`
mostra o terceiro como `UNHEALTHY`). Ver o motivo:

```bash
yarn node -status <Node-Id> | grep Health-Report
```

Se for `used space above threshold of 90.0%`, o disco do hospedeiro
(compartilhado entre pods) está quase cheio. A Q2 grava pouco em disco local, então
basta elevar o limite naquele worker (ex.: `worker-1`) e reiniciar o NodeManager:

```bash
ssh worker-1 "sudo sed -i 's#</configuration>#<property><name>yarn.nodemanager.disk-health-checker.max-disk-utilization-per-disk-percentage</name><value>98.0</value></property>\n</configuration>#' /opt/hadoop/etc/hadoop/yarn-site.xml; /opt/hadoop/bin/yarn --daemon stop nodemanager; /opt/hadoop/bin/yarn --daemon start nodemanager"
sleep 30; yarn node -list | head -1     # Total Nodes:3
```

A alteração vale apenas dentro do contêiner da sessão.

**Worker que não resolve no DNS** (`ERRO: ... não resolve após 5 min`): abrir
uma sessão nova.

**Limpeza ao final da sessão** (libera o disco compartilhado):

```bash
hdfs dfs -rm -r -skipTrash /dados /saidas
rm -rf /tmp/logs-ippd
```

### Geração dos dados e envio ao HDFS

Feitos por `scripts/enviar_hdfs.sh`, equivalentes a:

```bash
python3 dados/gerar_logs.py --registros 10000    --saida /tmp/logs-ippd/logs_10k.csv
python3 dados/gerar_logs.py --registros 1000000  --saida /tmp/logs-ippd/logs_1m.csv
python3 dados/gerar_logs.py --registros 10000000 --saida /tmp/logs-ippd/logs_10m.csv

hdfs dfs -mkdir -p /dados/logs
hdfs dfs -put -f dados/logs_exemplo.csv /tmp/logs-ippd/logs_*.csv /dados/logs/
hdfs dfs -ls -h /dados/logs
```

Parâmetros do gerador: padrão (semente 42, 500 IPs distintos). O gerador é
determinístico, logo as bases são idênticas em toda sessão. Os CSVs ficam em
`/tmp/logs-ippd` e não fazem parte do repositório.

## 2. Executar as consultas

### Hadoop MapReduce

```bash
hadoop jar hadoop/build/logs-mapreduce.jar <q1|q2|q3|q4|q5> <entrada> <saida>

# exemplo
hadoop jar hadoop/build/logs-mapreduce.jar q2 /dados/logs/logs_exemplo.csv /saidas/hadoop/q2
hdfs dfs -cat /saidas/hadoop/q2/part-r-*
```

Opções `-D` aceitas antes da consulta (via `ToolRunner`), por exemplo
`-D mapreduce.job.reduces=4`.

Compilação alternativa com Maven (fora do ambiente): `cd hadoop && mvn package`.

### Spark

```bash
spark-submit spark/consultas.py <q1|q2|q3|q4|q5|todas> <entrada> <dir_saida> [--particoes N]

# exemplo: todas as consultas, saídas em /saidas/spark/q1 ... /saidas/spark/q5
spark-submit spark/consultas.py todas /dados/logs/logs_exemplo.csv /saidas/spark
hdfs dfs -cat /saidas/spark/q5/part-*
```

O `spark-defaults.conf` do ambiente já define `spark.master yarn` e modo client.

## 3. Validar

```bash
scripts/validar_cluster.sh
```

Executa Q1–Q5 nos dois frameworks sobre `/dados/logs/logs_exemplo.csv`, copia as
saídas para `resultados/validacao/{hadoop,spark}` e compara com
`dados/resultados_esperados.txt` (`scripts/validar.py`). Q2, Q3 e Q4 são
comparadas como conjuntos de pares chave/valor; Q1 e Q5 na ordem.

## 4. Experimentos de desempenho (Q2)

```bash
scripts/medir.sh            # volume + paralelismo (≈ 1 h)
scripts/medir.sh volume     # só tempo x volume
scripts/medir.sh paralelismo
python3 scripts/analisar.py # tabelas e gráficos em resultados/

# repetir combinações específicas (acrescenta linhas ao tempos.csv)
EXECUCOES=3 PARALELISMOS=8 scripts/medir.sh paralelismo
```

- **Volume:** bases de 10 mil, 1 milhão e 10 milhões, paralelismo P = 4.
- **Paralelismo:** base de 10 milhões, P = 1, 2, 4 e 8.
- 3 execuções por combinação (`REPETICOES=3`), relatada a mediana; uma execução de
  aquecimento por framework antes das medições, não registrada.
- A 3ª execução das combinações com P = 8 foi feita em uma segunda sessão
  (a primeira expirou), com `EXECUCOES=3 PARALELISMOS=8`.

Definição de P (número máximo de tarefas simultâneas), igual nos dois frameworks:

| | Hadoop | Spark |
|---|---|---|
| tarefas map simultâneas | `mapreduce.job.running.map.limit=P` | `--num-executors P --executor-cores 1` |
| tarefas reduce | `mapreduce.job.reduces=P`, `running.reduce.limit=P` | `spark.sql.shuffle.partitions=P` |
| divisão da entrada | `split.maxsize=32 MB` | `spark.sql.files.maxPartitionBytes=32 MB` |

Critério de medição: **tempo total** é o relógio de parede do comando
`hadoop jar` / `spark-submit` completo, incluindo inicialização do cliente/sessão,
submissão ao YARN, leitura do HDFS, processamento e escrita do resultado no HDFS.
A remoção da saída anterior e a geração dos dados ficam fora da medição. O
**tempo interno** também é registrado: no Hadoop, da submissão ao fim do job; no
Spark, do fim da criação da `SparkSession` ao fim da escrita.

Saídas: `resultados/tempos.csv` (todas as execuções), `resultados/ambiente.txt`
(versões e recursos físicos e configurados), `resultados/tabela_*.tex`,
`resultados/grafico_*.{pdf,png}`, `resultados/resumo.md`.

## Implementação

**Hadoop (Java, API `org.apache.hadoop.mapreduce`).** Q1–Q4 são um job cada:
o mapeador interpreta a linha (`LogParser`, descarta cabeçalho e linhas
malformadas) e emite `(chave, 1)` ou `(recurso, bytes)`; `SomaReducer` soma os
valores e é usado também como combinador, pois a soma é associativa e
comutativa. Em Q2 o mapeador emite `(IP, 1)`. Q5 usa dois jobs: contagem por
recurso e, em seguida, top-10 (cada mapeador mantém seu top-10 local e um único
redutor produz o resultado global; ordem: contagem decrescente, nome crescente).

**Spark (PySpark, API de DataFrames).** Leitura com `spark.read.csv` e esquema
explícito (sem `inferSchema`). Q1: `count` global; Q2/Q3: `groupBy().count()`
(agregação parcial por partição, shuffle por chave, agregação final); Q4:
`groupBy().sum("bytes")`; Q5: contagem por recurso seguida de
`orderBy(desc(acessos), asc(recurso)).limit(10)`, que o otimizador executa como
top-k por partição com junção no driver.

## Relatório

`relatorio/relatorio.tex` (layout SBC em `relatorio/sbc-template.sty`) usa as
tabelas e gráficos de `resultados/`. Compilar a partir de `relatorio/`:

```bash
cd relatorio && pdflatex relatorio.tex && pdflatex relatorio.tex
```

O PDF compilado está em `relatorio/relatorio.pdf`.

## Pacote de entrega

`trabalho-ippd-2.tgz` contém os arquivos versionados (código, scripts, README,
resultados e relatório), sem as bases geradas. Para gerar novamente:

```bash
git archive --format=tar.gz --prefix=trabalho-ippd-2/ -o trabalho-ippd-2.tgz HEAD -- . ':!trabalho-ippd-2.tgz'
```
