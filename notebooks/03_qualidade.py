# Databricks notebook source
from pyspark.sql import functions as F


# ---------------------------------------------------------------------------
# Regras linha a linha
# ---------------------------------------------------------------------------
def falha_nulo(coluna):
    """Falha quando o valor está em falta."""
    return F.col(coluna).isNull()


def falha_fora_intervalo(coluna, minimo, maximo):
    """Falha quando o valor existe mas está fora de [minimo, maximo]. Nulos não contam aqui."""
    c = F.col(coluna)
    return c.isNotNull() & ((c < minimo) | (c > maximo))


def falha_chave_orfa(coluna, chaves_validas):
    """Falha quando a chave existe mas não está na lista de chaves válidas (integridade referencial)."""
    c = F.col(coluna)
    return c.isNotNull() & ~c.isin(chaves_validas)


def falha_data_anterior(coluna_data, coluna_referencia):
    """Falha quando coluna_data é anterior a coluna_referencia (ex.: entrega antes da encomenda)."""
    a, b = F.col(coluna_data), F.col(coluna_referencia)
    return a.isNotNull() & b.isNotNull() & (a < b)


# ---------------------------------------------------------------------------
# Contagens
# ---------------------------------------------------------------------------
def contar_falhas(df, condicao):
    """Número de linhas que violam a regra."""
    return df.filter(condicao).count()


def contar_repetidos(df, coluna):
    """Número de linhas a mais por causa de chaves repetidas (0 = chave única)."""
    return df.count() - df.dropDuplicates([coluna]).count()


# COMMAND ----------

CATALOGO = "workspace"

def chaves_validas(tabela, coluna):
    """Lista das chaves que existem numa tabela de dimensão (são poucas, cabem em memória)."""
    linhas = spark.table(f"{CATALOGO}.silver.{tabela}").select(coluna).collect()
    return [linha[0] for linha in linhas]

OBRAS_VALIDAS = chaves_validas("obras", "obra_id")
FORNECEDORES_VALIDOS = chaves_validas("fornecedores", "fornecedor_id")
MATERIAIS_VALIDOS = chaves_validas("materiais", "material_id")

REGRAS = {
    "registos_diarios": [
        ("nao_nulo: avanco_real_pct", falha_nulo("avanco_real_pct")),
        ("nao_nulo: custo_acumulado", falha_nulo("custo_acumulado")),
        ("intervalo: avanco_real_pct 0-100", falha_fora_intervalo("avanco_real_pct", 0, 100)),
        ("intervalo: avanco_planeado_pct 0-100", falha_fora_intervalo("avanco_planeado_pct", 0, 100)),
        ("intervalo: horas_trabalhadas 0-1500", falha_fora_intervalo("horas_trabalhadas", 0, 1500)),
        ("intervalo: chuva_mm 0-300", falha_fora_intervalo("chuva_mm", 0, 300)),
        ("intervalo: custo_acumulado >= 0", falha_fora_intervalo("custo_acumulado", 0, 1e9)),
        ("integridade: obra_id existe em obras", falha_chave_orfa("obra_id", OBRAS_VALIDAS)),
    ],
    "encomendas": [
        ("nao_nulo: quantidade", falha_nulo("quantidade")),
        ("intervalo: quantidade 1-1000000", falha_fora_intervalo("quantidade", 1, 1_000_000)),
        ("integridade: fornecedor_id existe", falha_chave_orfa("fornecedor_id", FORNECEDORES_VALIDOS)),
        ("integridade: material_id existe", falha_chave_orfa("material_id", MATERIAIS_VALIDOS)),
        ("integridade: obra_id existe em obras", falha_chave_orfa("obra_id", OBRAS_VALIDAS)),
        ("datas: entrega real depois da encomenda", falha_data_anterior("data_entrega_real", "data_encomenda")),
        ("entregue tem data de entrega real", (F.col("estado") == "entregue") & F.col("data_entrega_real").isNull()),
    ],
}

# COMMAND ----------

from datetime import datetime

agora = datetime.now()
resultados = []

# 1) Regras linha a linha, sobre o silver
for tabela, regras in REGRAS.items():
    df = spark.table(f"{CATALOGO}.silver.{tabela}")
    total = df.count()
    for nome, condicao in regras:
        resultados.append((agora, "silver", tabela, nome, total, contar_falhas(df, condicao)))

# 2) Unicidade da chave, antes (bronze) e depois (silver)
for tabela, chave in [("registos_diarios", "registo_id"), ("encomendas", "encomenda_id")]:
    for camada in ["bronze", "silver"]:
        df = spark.table(f"{CATALOGO}.{camada}.{tabela}")
        resultados.append((agora, camada, tabela, f"unicidade: {chave}", df.count(), contar_repetidos(df, chave)))

colunas = ["executado_em", "camada", "tabela", "regra", "linhas_verificadas", "linhas_falhadas"]
dq = (spark.createDataFrame(resultados, colunas)
      .withColumn("estado", F.when(F.col("linhas_falhadas") == 0, "OK").otherwise("FALHA")))

(dq.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
   .saveAsTable(f"{CATALOGO}.silver.dq_resultados"))

display(dq.orderBy("tabela", "camada", "regra"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.silver.dq_resultados

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze' AS camada, COUNT(*) AS linhas FROM workspace.bronze.registos_diarios
# MAGIC UNION ALL
# MAGIC SELECT 'silver', COUNT(*) FROM workspace.silver.registos_diarios;
# MAGIC

# COMMAND ----------

