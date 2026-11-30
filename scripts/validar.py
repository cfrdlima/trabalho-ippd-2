#!/usr/bin/env python3
"""Compara saídas das consultas com resultados_esperados.txt.

Uso:
    python3 scripts/validar.py <dir_resultados> [--esperado dados/resultados_esperados.txt]

<dir_resultados> deve conter subdiretórios q1..q5, cada um com os arquivos
part-* gerados pelo Hadoop (chave<TAB>valor) ou pelo Spark (chave,valor).
Subdiretórios ausentes são ignorados (consulta não aplicável).
Q2, Q3 e Q4 são comparadas como conjuntos de pares; Q1 e Q5 respeitam a ordem.
"""
import argparse
import re
import sys
from pathlib import Path

SECOES = {"Q1": "q1", "Q2": "q2", "Q3": "q3", "Q4": "q4", "Q5": "q5"}
ORDENADAS = {"q5"}


def ler_esperado(caminho):
    esperado, atual = {}, None
    for linha in Path(caminho).read_text(encoding="utf-8").splitlines():
        m = re.match(r"##\s*(Q\d)", linha)
        if m:
            atual = SECOES[m.group(1)]
            esperado[atual] = []
        elif atual and linha.strip():
            esperado[atual].append(linha.strip())
    # Q1 é só o número; normaliza para o formato total,N.
    esperado["q1"] = [f"total,{esperado['q1'][0]}"]
    return esperado


def ler_saida(diretorio):
    linhas = []
    for arq in sorted(diretorio.glob("part-*")):
        for linha in arq.read_text(encoding="utf-8").splitlines():
            if linha.strip():
                chave, valor = re.split(r"[\t,]", linha.strip(), maxsplit=1)
                linhas.append(f"{chave},{int(float(valor))}")
    return linhas


def main():
    p = argparse.ArgumentParser()
    p.add_argument("resultados")
    p.add_argument("--esperado", default=str(Path(__file__).resolve().parent.parent / "dados" / "resultados_esperados.txt"))
    args = p.parse_args()

    esperado = ler_esperado(args.esperado)
    base = Path(args.resultados)
    falhas = 0
    for q in sorted(esperado):
        d = base / q
        if not d.is_dir():
            print(f"{q.upper()}: ausente (ignorada)")
            continue
        obtido = ler_saida(d)
        ok = obtido == esperado[q] if q in ORDENADAS else sorted(obtido) == sorted(esperado[q])
        print(f"{q.upper()}: {'OK' if ok else 'DIVERGENTE'}")
        if not ok:
            falhas += 1
            print("  esperado:", esperado[q])
            print("  obtido:  ", obtido)
    sys.exit(1 if falhas else 0)


if __name__ == "__main__":
    main()
