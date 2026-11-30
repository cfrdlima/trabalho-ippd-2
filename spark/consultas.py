#!/usr/bin/env python3
"""Consultas Q1-Q5 sobre os logs de acesso usando a API de DataFrames do PySpark.

Uso:
    spark-submit spark/consultas.py <q1|q2|q3|q4|q5|todas> <entrada> <saida> [--particoes N]

<entrada> é um arquivo ou diretório (ex.: hdfs:///dados/logs/logs_exemplo.csv).
<saida> é um diretório; cada consulta grava em <saida>/<consulta> no formato CSV
"chave,valor" (sem cabeçalho), com uma única partição de saída.
"""
import argparse
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

ESQUEMA = StructType([
    StructField("timestamp", StringType(), False),
    StructField("ip", StringType(), False),
    StructField("recurso", StringType(), False),
    StructField("status", StringType(), False),
    StructField("bytes", LongType(), False),
])


def ler(spark, entrada):
    # Esquema explícito evita a passada extra de inferSchema; header=True descarta o cabeçalho.
    return spark.read.csv(entrada, header=True, schema=ESQUEMA, mode="DROPMALFORMED")


def q1(df):
    # count() global: contagem parcial por partição + soma no driver.
    return df.agg(F.count(F.lit(1)).alias("total")).select(F.lit("total").alias("chave"), "total")


def q2(df):
    # groupBy + count: agregação parcial por partição (equivalente ao combinador)
    # seguida de shuffle por IP e agregação final.
    return df.groupBy("ip").agg(F.count(F.lit(1)).alias("acessos"))


def q3(df):
    return df.groupBy("status").agg(F.count(F.lit(1)).alias("acessos"))


def q4(df):
    return df.groupBy("recurso").agg(F.sum("bytes").cast(LongType()).alias("bytes"))


def q5(df):
    # Contagem por recurso, depois ordenação global (count desc, nome asc) e limite 10.
    # orderBy + limit vira um TakeOrderedAndProject (top-k por partição + merge no driver).
    return (df.groupBy("recurso").agg(F.count(F.lit(1)).alias("acessos"))
              .orderBy(F.col("acessos").desc(), F.col("recurso").asc())
              .limit(10))


CONSULTAS = {"q1": q1, "q2": q2, "q3": q3, "q4": q4, "q5": q5}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("consulta", choices=list(CONSULTAS) + ["todas"])
    parser.add_argument("entrada")
    parser.add_argument("saida")
    parser.add_argument("--particoes", type=int, default=None,
                        help="valor de spark.sql.shuffle.partitions (padrão do Spark: 200)")
    args = parser.parse_args()

    inicio = time.perf_counter()
    construtor = SparkSession.builder.appName(f"logs-{args.consulta}")
    if args.particoes:
        construtor = construtor.config("spark.sql.shuffle.partitions", str(args.particoes))
    spark = construtor.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    pronto = time.perf_counter()

    df = ler(spark, args.entrada)
    nomes = list(CONSULTAS) if args.consulta == "todas" else [args.consulta]
    for nome in nomes:
        resultado = CONSULTAS[nome](df)
        destino = args.saida.rstrip("/") + "/" + nome
        # coalesce(1) só na escrita: o resultado é pequeno e fica num único arquivo.
        resultado.coalesce(1).write.mode("overwrite").csv(destino)
    fim = time.perf_counter()

    print(f"TEMPO_SESSAO_S={pronto - inicio:.3f}", file=sys.stderr)
    print(f"TEMPO_CONSULTA_S={fim - pronto:.3f}", file=sys.stderr)
    spark.stop()


if __name__ == "__main__":
    main()
