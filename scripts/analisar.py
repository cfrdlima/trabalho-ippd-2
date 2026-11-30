#!/usr/bin/env python3
"""Calcula medianas dos tempos da Q2 e gera tabelas LaTeX e gráficos.

Uso: python3 scripts/analisar.py [resultados/tempos.csv] [--saida resultados]

Gera:
  tabela_volume.tex, tabela_paralelismo.tex   (tabelas com as 3 execuções e a mediana)
  grafico_volume.pdf/.png, grafico_paralelismo.pdf/.png
  resumo.md                                   (as mesmas tabelas em Markdown)
"""
import argparse
import csv
from collections import defaultdict
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

NOMES = {"hadoop": "Hadoop", "spark": "Spark"}
BASES = {"10k": "10 mil", "1m": "1 milhão", "10m": "10 milhões"}
CORES = {"hadoop": "#d95f02", "spark": "#1b9e77"}


def carregar(caminho):
    grupos = defaultdict(list)
    with open(caminho, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            chave = (r["experimento"], r["framework"], r["base"], int(r["paralelismo"]))
            interno = float(r["tempo_interno_s"]) if r["tempo_interno_s"] else None
            grupos[chave].append((int(r["execucao"]), float(r["tempo_total_s"]), interno))
    for v in grupos.values():
        v.sort()
    return grupos


def fmt(x):
    return f"{x:.2f}".replace(".", ",")


def linhas_tabela(grupos, experimento, ordem):
    linhas = []
    for (exp, fw, base, p), execs in sorted(grupos.items(), key=lambda kv: ordem(kv[0])):
        if exp != experimento:
            continue
        totais = [t for _, t, _ in execs]
        internos = [i for _, _, i in execs if i is not None]
        linhas.append({
            "fw": fw, "base": base, "p": p, "totais": totais,
            "mediana": median(totais),
            "mediana_interna": median(internos) if internos else None,
        })
    return linhas


def tabela_latex(linhas, rotulo, legenda, coluna_chave):
    n = max(len(l["totais"]) for l in linhas)
    cab = " & ".join(f"Exec. {i + 1}" for i in range(n))
    out = [
        r"\begin{table}[ht]", r"\centering\small", rf"\caption{{{legenda}}}", rf"\label{{{rotulo}}}",
        rf"\begin{{tabular}}{{ll{'r' * n}rr}}", r"\hline",
        rf"Framework & {coluna_chave} & {cab} & Mediana & Med. interna \\", r"\hline",
    ]
    for l in linhas:
        chave = BASES[l["base"]] if coluna_chave == "Registros" else str(l["p"])
        execs = " & ".join(fmt(t) for t in l["totais"]) + " & " * (n - len(l["totais"]))
        interna = fmt(l["mediana_interna"]) if l["mediana_interna"] is not None else "--"
        out.append(rf"{NOMES[l['fw']]} & {chave} & {execs} & \textbf{{{fmt(l['mediana'])}}} & {interna} \\")
    out += [r"\hline", r"\end{tabular}", r"\end{table}", ""]
    return "\n".join(out)


def tabela_md(linhas, coluna_chave):
    n = max(len(l["totais"]) for l in linhas)
    out = [f"| Framework | {coluna_chave} | " + " | ".join(f"Execução {i + 1} (s)" for i in range(n))
           + " | Mediana (s) | Mediana interna (s) |",
           "|" + "---|" * (n + 4)]
    for l in linhas:
        chave = BASES[l["base"]] if coluna_chave == "Registros" else str(l["p"])
        interna = f"{l['mediana_interna']:.2f}" if l["mediana_interna"] is not None else "-"
        execs = [f"{t:.2f}" for t in l["totais"]] + ["-"] * (n - len(l["totais"]))
        out.append(f"| {NOMES[l['fw']]} | {chave} | " + " | ".join(execs)
                   + f" | **{l['mediana']:.2f}** | {interna} |")
    return "\n".join(out)


def grafico_volume(linhas, destino):
    fig, ax = plt.subplots(figsize=(5, 3.2))
    for fw in ("hadoop", "spark"):
        pts = [l for l in linhas if l["fw"] == fw]
        if not pts:
            continue
        x = [list(BASES).index(l["base"]) for l in pts]
        ax.plot(x, [l["mediana"] for l in pts], "o-", color=CORES[fw], label=f"{NOMES[fw]} (total)")
        if all(l["mediana_interna"] is not None for l in pts):
            ax.plot(x, [l["mediana_interna"] for l in pts], "o--", color=CORES[fw], alpha=0.6,
                    label=f"{NOMES[fw]} (interno)")
    ax.set_xticks(range(len(BASES)), list(BASES.values()))
    ax.set_xlabel("Registros")
    ax.set_ylabel("Tempo mediano (s)")
    ax.set_title("Q2 — tempo x volume (P = 4)")
    ax.set_ylim(bottom=0)
    ax.grid(alpha=0.3)
    ax.legend(fontsize=8)
    fig.tight_layout()
    for ext in ("pdf", "png"):
        fig.savefig(destino / f"grafico_volume.{ext}", dpi=200)
    plt.close(fig)


def grafico_paralelismo(linhas, destino):
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(8, 3.2))
    for fw in ("hadoop", "spark"):
        pts = sorted((l for l in linhas if l["fw"] == fw), key=lambda l: l["p"])
        if not pts:
            continue
        ps = [l["p"] for l in pts]
        meds = [l["mediana"] for l in pts]
        ax1.plot(ps, meds, "o-", color=CORES[fw], label=NOMES[fw])
        base = next((l["mediana"] for l in pts if l["p"] == 1), None)
        if base:
            ax2.plot(ps, [base / m for m in meds], "o-", color=CORES[fw], label=NOMES[fw])
    todos = sorted({l["p"] for l in linhas})
    ax2.plot(todos, todos, ":", color="gray", label="ideal")
    for ax in (ax1, ax2):
        ax.set_xscale("log", base=2)
        ax.set_xticks(todos, [str(p) for p in todos])
        ax.set_xlabel("Paralelismo P (tarefas simultâneas)")
        ax.grid(alpha=0.3)
        ax.legend(fontsize=8)
    ax1.set_ylabel("Tempo mediano (s)")
    ax1.set_ylim(bottom=0)
    ax1.set_title("Q2, 10 milhões — tempo")
    ax2.set_yscale("log", base=2)
    ax2.set_yticks([0.5] + todos, ["0,5"] + [str(t) for t in todos])
    ax2.set_ylabel("Speedup T(1)/T(P)")
    ax2.set_title("Q2, 10 milhões — speedup")
    fig.tight_layout()
    for ext in ("pdf", "png"):
        fig.savefig(destino / f"grafico_paralelismo.{ext}", dpi=200)
    plt.close(fig)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("csv", nargs="?", default="resultados/tempos.csv")
    p.add_argument("--saida", default="resultados")
    args = p.parse_args()
    destino = Path(args.saida)
    destino.mkdir(parents=True, exist_ok=True)
    grupos = carregar(args.csv)

    ordem_fw = {"hadoop": 0, "spark": 1}
    vol = linhas_tabela(grupos, "volume", lambda k: (ordem_fw[k[1]], list(BASES).index(k[2])))
    par = linhas_tabela(grupos, "paralelismo", lambda k: (ordem_fw[k[1]], k[3]))

    resumo = ["# Resultados — Q2 (acessos por IP)", ""]
    if vol:
        (destino / "tabela_volume.tex").write_text(tabela_latex(
            vol, "tab:volume", "Tempo de execução da Q2 (s) por volume de dados, P = 4.", "Registros"), encoding="utf-8")
        grafico_volume(vol, destino)
        resumo += ["## Tempo x volume (P = 4)", "", tabela_md(vol, "Registros"), ""]
    if par:
        (destino / "tabela_paralelismo.tex").write_text(tabela_latex(
            par, "tab:paralelismo", "Tempo de execução da Q2 (s) sobre 10 milhões de registros por paralelismo.", "P"),
            encoding="utf-8")
        grafico_paralelismo(par, destino)
        resumo += ["## Tempo x paralelismo (10 milhões)", "", tabela_md(par, "P"), ""]
    (destino / "resumo.md").write_text("\n".join(resumo), encoding="utf-8")
    print("\n".join(resumo))


if __name__ == "__main__":
    main()
