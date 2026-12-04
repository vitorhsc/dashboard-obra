"""
Gera dados FICTÍCIOS para o projeto "Dashboard de Obra".

Todos os nomes, valores e datas são inventados. Nenhum dado real de qualquer
empresa é usado. Os dados incluem problemas de qualidade injetados de propósito
(nulos, duplicados, valores fora do intervalo, chaves órfãs, dados desatualizados)
para que as verificações da camada silver tenham algo real para apanhar.

Uso:
    python scripts/gerar_dados.py                  # escreve em data/raw/
    python scripts/gerar_dados.py --fim 2026-11-30 # fixa a última data
"""
import argparse
import json
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

SEED = 42                # mesma seed => mesmos valores (reprodutível)
DIAS_HISTORICO = 180     # ~6 meses

# ---------------------------------------------------------------------------
# 1. Dados mestre (pequenos e escritos à mão)
# ---------------------------------------------------------------------------
# Os campos "ocultos" (produtividade, fator_custo, ...) servem só para gerar os
# dados. Não vão para o CSV: o dashboard tem de os "descobrir" a partir dos factos.
OBRAS = [
    dict(obra_id="OBR01", nome="Edifício Residencial Braga", cidade="Braga",
         tipo="Residencial", orcamento_total=4_200_000, duracao_dias=420,
         inicio_offset=0, produtividade=0.97, fator_custo=1.03, equipa_base=28),
    dict(obra_id="OBR02", nome="Escola Porto", cidade="Porto",
         tipo="Equipamento público", orcamento_total=6_800_000, duracao_dias=480,
         inicio_offset=14, produtividade=0.88, fator_custo=1.10, equipa_base=40),
    dict(obra_id="OBR03", nome="Pavilhão Industrial Guimarães", cidade="Guimarães",
         tipo="Industrial", orcamento_total=2_900_000, duracao_dias=300,
         inicio_offset=30, produtividade=1.02, fator_custo=0.97, equipa_base=22),
]

# Nomes claramente fictícios (letras gregas) para evitar confusão com empresas reais.
FORNECEDORES = [
    ("FOR01", "Betões Alfa, Lda", "Betão"),
    ("FOR02", "Aços Beta, SA", "Aço"),
    ("FOR03", "Cerâmicas Gama, Lda", "Cerâmica"),
    ("FOR04", "Caixilharias Delta, Lda", "Caixilharias"),   # <- o fornecedor com atrasos
    ("FOR05", "Isolamentos Épsilon, Lda", "Isolamentos"),
    ("FOR06", "Eletricidade Zeta, SA", "Material elétrico"),
    ("FOR07", "Canalizações Eta, Lda", "Canalização"),
    ("FOR08", "Pré-Fabricados Teta, SA", "Pré-fabricados"),
]

# (id, nome, categoria, unidade, fornecedor, prazo_dias, preço_unit, qtd_min, qtd_max)
MATERIAIS = [
    ("MAT01", "Betão C25/30", "Betão", "m3", "FOR01", 3, 95, 20, 120),
    ("MAT02", "Varão de aço A500", "Aço", "ton", "FOR02", 10, 780, 5, 40),
    ("MAT03", "Tijolo cerâmico", "Cerâmica", "milheiro", "FOR03", 7, 310, 10, 60),
    ("MAT04", "Janela de alumínio", "Caixilharias", "un", "FOR04", 30, 420, 10, 80),
    ("MAT05", "Porta exterior", "Caixilharias", "un", "FOR04", 30, 650, 4, 25),
    ("MAT06", "Isolamento térmico XPS", "Isolamentos", "m2", "FOR05", 10, 12, 200, 1500),
    ("MAT07", "Cabo elétrico", "Material elétrico", "m", "FOR06", 7, 2.4, 500, 5000),
    ("MAT08", "Tubagem PPR", "Canalização", "m", "FOR07", 7, 3.1, 300, 3000),
    ("MAT09", "Laje pré-fabricada", "Pré-fabricados", "m2", "FOR08", 21, 48, 100, 800),
]

# Probabilidade de chover por mês (mais chuva no outono/inverno).
PROB_CHUVA_MES = {1: 0.45, 2: 0.40, 3: 0.35, 4: 0.30, 5: 0.20, 6: 0.10,
                  7: 0.04, 8: 0.04, 9: 0.15, 10: 0.30, 11: 0.40, 12: 0.45}


# ---------------------------------------------------------------------------
# 2. Geração dos dados "limpos"
# ---------------------------------------------------------------------------
def gerar_registos_obra(rng, obra, fim):
    """Um registo por dia útil: avanço, custo, equipa, chuva, incidentes."""
    dias = pd.bdate_range(obra["data_inicio"], fim)
    n = len(dias)

    # Meteorologia
    prob = np.array([PROB_CHUVA_MES[d.month] for d in dias])
    chove = rng.random(n) < prob
    chuva_mm = np.where(chove, np.round(rng.gamma(2.0, 6.0, n) + 1, 1), 0.0)

    # Avanço planeado: curva em S (começa devagar, acelera, abranda no fim)
    t = np.clip((dias - pd.Timestamp(obra["data_inicio"])).days.to_numpy()
                / obra["duracao_dias"], 0, 1)
    planeado = 100 * (3 * t**2 - 2 * t**3)
    inc_planeado = np.diff(planeado, prepend=0.0)

    # Avanço real = planeado x produtividade da obra x efeito da chuva x ruído
    fator_chuva = np.where(chove, rng.uniform(0.3, 0.6, n), 1.0)
    ruido = rng.normal(1.0, 0.12, n)
    inc_real = np.clip(inc_planeado * obra["produtividade"] * fator_chuva * ruido, 0, None)
    real = np.clip(np.cumsum(inc_real), 0, 100)

    # Custo acumulado: proporcional ao avanço real, com desvio específico da obra
    custo_inc = (obra["orcamento_total"] * inc_real / 100 * obra["fator_custo"]
                 * rng.normal(1.0, 0.08, n))
    custo = np.cumsum(np.clip(custo_inc, 0, None))

    # Equipa e segurança
    n_trab = np.maximum(1, rng.normal(obra["equipa_base"], 3, n).round())
    n_trab = np.where(chove, (n_trab * 0.7).round(), n_trab)
    horas = n_trab * rng.normal(8, 0.4, n) * np.where(chove, 0.6, 1.0)
    incidentes = rng.poisson(0.02 + 0.04 * chove)

    return pd.DataFrame({
        "registo_id": [f"{obra['obra_id']}-{d:%Y%m%d}" for d in dias],
        "obra_id": obra["obra_id"],
        "data": [f"{d:%Y-%m-%d}" for d in dias],
        "avanco_planeado_pct": planeado.round(2),
        "avanco_real_pct": real.round(2),
        "orcamento_acumulado_planeado": (obra["orcamento_total"] * planeado / 100).round(2),
        "custo_acumulado": custo.round(2),
        "n_trabalhadores": n_trab.astype(int),
        "horas_trabalhadas": horas.round(1),
        "chuva_mm": chuva_mm,
        "incidentes_seguranca": incidentes,
    })


def gerar_encomendas(rng, obras, fim, n_por_obra=50):
    """Encomendas de materiais. O fornecedor FOR04 (caixilharias) entrega quase sempre tarde."""
    linhas, contador = [], 1
    for obra in obras:
        inicio = pd.Timestamp(obra["data_inicio"])
        intervalo = (fim - inicio).days - 5
        for _ in range(n_por_obra):
            mat = MATERIAIS[rng.integers(len(MATERIAIS))]
            _, _, _, _, forn, prazo, preco, qmin, qmax = mat

            data_enc = inicio + timedelta(days=int(rng.integers(0, intervalo)))
            prevista = data_enc + timedelta(days=prazo)

            if forn == "FOR04":      # 75% das entregas atrasam, em média ~12 dias
                atraso = int(rng.gamma(3, 4)) if rng.random() < 0.75 else 0
            else:                    # os outros: 12% atrasam 1 a 4 dias
                atraso = int(rng.integers(1, 5)) if rng.random() < 0.12 else 0
            real = prevista + timedelta(days=atraso)

            qtd = int(rng.integers(qmin, qmax + 1))
            valor = round(qtd * preco * rng.normal(1.0, 0.05), 2)

            # Se a entrega real ainda não aconteceu à data de hoje, fica "pendente".
            pendente = real > fim
            linhas.append({
                "encomenda_id": f"ENC{contador:04d}",
                "obra_id": obra["obra_id"],
                "fornecedor_id": forn,
                "material_id": mat[0],
                "data_encomenda": f"{data_enc:%Y-%m-%d}",
                "data_entrega_prevista": f"{prevista:%Y-%m-%d}",
                "data_entrega_real": None if pendente else f"{real:%Y-%m-%d}",
                "quantidade": qtd,
                "valor_total": valor,
                "estado": "pendente" if pendente else "entregue",
            })
            contador += 1
    return pd.DataFrame(linhas)


# ---------------------------------------------------------------------------
# 3. Injeção de problemas de qualidade (de propósito)
# ---------------------------------------------------------------------------
def _repartir(indices, tamanhos):
    """Reparte uma lista de índices (todos distintos) por categorias de problema."""
    grupos, pos = {}, 0
    for nome, n in tamanhos.items():
        grupos[nome] = indices[pos:pos + n]
        pos += n
    return grupos


def injetar_problemas_registos(rng, df):
    df = df.copy()
    tamanhos = {"nulos_avanco_real": 5, "nulos_custo": 4, "avanco_fora_intervalo": 3,
                "horas_fora_intervalo": 3, "chuva_fora_intervalo": 3,
                "obra_id_orfao": 3, "duplicados": 6}
    escolhidos = rng.choice(df.index, size=sum(tamanhos.values()), replace=False)
    g = _repartir(escolhidos, tamanhos)

    df.loc[g["nulos_avanco_real"], "avanco_real_pct"] = np.nan
    df.loc[g["nulos_custo"], "custo_acumulado"] = np.nan
    df.loc[g["avanco_fora_intervalo"], "avanco_real_pct"] = [112.5, 130.0, -3.0]
    df.loc[g["horas_fora_intervalo"], "horas_trabalhadas"] = [-8.0, 9999.0, 9999.0]
    df.loc[g["chuva_fora_intervalo"], "chuva_mm"] = [-5.0, -1.2, 480.0]
    df.loc[g["obra_id_orfao"], "obra_id"] = "OBR99"      # obra que não existe

    duplicados = df.loc[g["duplicados"]]                  # cópias exatas
    df = pd.concat([df, duplicados]).sort_values(["data", "obra_id"], kind="stable")
    return df.reset_index(drop=True), {k: len(v) for k, v in g.items()}


def injetar_problemas_encomendas(rng, df):
    df = df.copy()

    # Entregas anteriores à encomenda (só faz sentido em linhas já entregues)
    entregues = df.index[df["estado"] == "entregue"]
    idx_datas = rng.choice(entregues, size=3, replace=False)
    for i in idx_datas:
        antes = pd.Timestamp(df.at[i, "data_encomenda"]) - pd.Timedelta(days=3)
        df.at[i, "data_entrega_real"] = f"{antes:%Y-%m-%d}"

    restantes = df.index.difference(idx_datas)
    tamanhos = {"nulos_quantidade": 3, "quantidade_negativa": 2,
                "fornecedor_id_orfao": 3, "material_id_orfao": 2, "duplicados": 3}
    escolhidos = rng.choice(restantes, size=sum(tamanhos.values()), replace=False)
    g = _repartir(escolhidos, tamanhos)

    df.loc[g["nulos_quantidade"], "quantidade"] = np.nan
    df.loc[g["quantidade_negativa"], "quantidade"] = -10
    df.loc[g["fornecedor_id_orfao"], "fornecedor_id"] = "FOR99"
    df.loc[g["material_id_orfao"], "material_id"] = "MAT99"

    df = pd.concat([df, df.loc[g["duplicados"]]]).reset_index(drop=True)
    resumo = {"entrega_antes_da_encomenda": len(idx_datas)}
    resumo.update({k: len(v) for k, v in g.items()})
    return df, resumo


# ---------------------------------------------------------------------------
# 4. Programa principal
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--saida", default="data/raw", help="Pasta de saída dos CSV")
    parser.add_argument("--fim", default=None,
                        help="Última data dos registos (AAAA-MM-DD). Por omissão: ontem.")
    args = parser.parse_args()

    rng = np.random.default_rng(SEED)
    fim = pd.Timestamp(args.fim) if args.fim else pd.Timestamp(date.today() - timedelta(days=1))
    inicio_janela = fim - pd.Timedelta(days=DIAS_HISTORICO)

    # Datas de início de cada obra
    for obra in OBRAS:
        obra["data_inicio"] = inicio_janela + pd.Timedelta(days=obra["inicio_offset"])

    # Dados limpos
    registos = pd.concat([gerar_registos_obra(rng, o, fim) for o in OBRAS], ignore_index=True)
    encomendas = gerar_encomendas(rng, OBRAS, fim)

    # Dados desatualizados: a obra OBR03 deixou de reportar há 6 dias (para testar a frescura)
    limite = f"{fim - pd.Timedelta(days=6):%Y-%m-%d}"
    registos = registos[~((registos["obra_id"] == "OBR03") & (registos["data"] > limite))]
    registos = registos.reset_index(drop=True)

    # Problemas de qualidade
    registos, prob_reg = injetar_problemas_registos(rng, registos)
    encomendas, prob_enc = injetar_problemas_encomendas(rng, encomendas)

    # Tabelas pequenas (dados mestre)
    obras_df = pd.DataFrame([{
        "obra_id": o["obra_id"], "nome": o["nome"], "cidade": o["cidade"], "tipo": o["tipo"],
        "data_inicio": f"{o['data_inicio']:%Y-%m-%d}",
        "data_fim_prevista": f"{o['data_inicio'] + pd.Timedelta(days=o['duracao_dias']):%Y-%m-%d}",
        "orcamento_total": o["orcamento_total"],
    } for o in OBRAS])
    fornecedores_df = pd.DataFrame(FORNECEDORES, columns=["fornecedor_id", "nome", "categoria"])
    materiais_df = pd.DataFrame([m[:4] for m in MATERIAIS],
                                columns=["material_id", "nome", "categoria", "unidade"])

    # Escrita
    pasta = Path(args.saida)
    pasta.mkdir(parents=True, exist_ok=True)
    for nome, df in [("obras", obras_df), ("fornecedores", fornecedores_df),
                     ("materiais", materiais_df), ("registos_diarios", registos),
                     ("encomendas", encomendas)]:
        df.to_csv(pasta / f"{nome}.csv", index=False, encoding="utf-8")
        print(f"{nome + '.csv':22s} {len(df):5d} linhas")

    manifesto = {"fim": f"{fim:%Y-%m-%d}", "registos_diarios": prob_reg, "encomendas": prob_enc,
                 "obra_sem_reporte_recente": "OBR03 (6 dias)"}
    (pasta.parent / "problemas_injetados.json").write_text(
        json.dumps(manifesto, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"\nProblemas injetados (para comparar com as verificações): {manifesto}")


if __name__ == "__main__":
    main()
