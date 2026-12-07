# Databricks notebook source
from pyspark.sql import functions as F

CATOLOGO = "workspace"

def ler(tabela):
    return spark.table(f"{CATOLOGO}.silver.{tabela}")
                       
def gravar_gold(df,tabela):
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{CATOLOGO}.gold.{tabela}"))
    print(f"{tabela:25s}{spark.table(f'{CATOLOGO}.gold.{tabela}').count()} linhas")

# COMMAND ----------

dim_obra = (
    ler("obras")
    .select("obra_id", F.col("nome").alias("nome_obra"), "cidade", "tipo",
            "data_inicio", "data_fim_prevista", "orcamento_total")
    .withColumn("duracao_prevista_dias", F.datediff("data_fim_prevista", "data_inicio"))
)

dim_fornecedor = ler("fornecedores").select(
    "fornecedor_id",
    F.col("nome").alias("nome_fornecedor"),
    F.col("categoria").alias("categoria_fornecedor"),
)

dim_material = ler("materiais").select(
    "material_id",
    F.col("nome").alias("nome_material"),
    F.col("categoria").alias("categoria_material"),
    "unidade",
)

gravar_gold(dim_obra, "dim_obra")
gravar_gold(dim_fornecedor, "dim_fornecedor")
gravar_gold(dim_material, "dim_material")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.gold.dim_fornecedor;

# COMMAND ----------

limites = dim_obra.agg(F.min("data_inicio").alias("inicio"), F.max("data_fim_prevista").alias("fim")).first()

datas = spark.sql(
    f"SELECT explode(sequence(DATE'{limites['inicio']}', DATE'{limites['fim']}', INTERVAL 1 DAY)) AS data"
)

nomes_dia = F.array(*[F.lit(n) for n in
    ["Domingo", "Segunda", "Terça", "Quarta", "Quinta", "Sexta", "Sábado"]])
nomes_mes = F.array(*[F.lit(n) for n in
    ["Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho", "Julho", "Agosto",
     "Setembro", "Outubro", "Novembro", "Dezembro"]])

dim_data = (
    datas
    .withColumn("data_key", F.date_format("data", "yyyyMMdd").cast("int"))
    .withColumn("ano", F.year("data"))
    .withColumn("trimestre", F.quarter("data"))
    .withColumn("mes", F.month("data"))
    .withColumn("nome_mes", F.element_at(nomes_mes, F.month("data")))
    .withColumn("semana_do_ano", F.weekofyear("data"))
    .withColumn("dia_semana", F.dayofweek("data"))          # 1 = domingo
    .withColumn("nome_dia_semana", F.element_at(nomes_dia, F.dayofweek("data")))
    .withColumn("fim_de_semana", F.dayofweek("data").isin(1, 7))
)

gravar_gold(dim_data, "dim_data")

# COMMAND ----------

def chave_data(coluna):
    return F.date_format(coluna, "yyyyMMdd").cast("int")

registos = ler("registos_diarios_valido")

# Desvio de prazo: para cada dia, procuramos a 1.ª data em que o PLANO previa o avanço
# que a obra REALMENTE tem. A diferença entre hoje e essa data são os dias de atraso.
plano = registos.select(
    F.col("obra_id").alias("obra_plano"),
    F.col("data").alias("data_plano"),
    F.col("avanco_planeado_pct").alias("plano_pct"),
)

data_equivalente = (
    registos.select("obra_id", "data", "avanco_real_pct")
    .join(plano, (F.col("obra_id") == F.col("obra_plano")) &
                 (F.col("plano_pct") >= F.col("avanco_real_pct")), "left")
    .groupBy("obra_id", "data")
    .agg(F.min("data_plano").alias("data_plano_equivalente"))
)

fact_registo_obra = (
    registos
    .join(data_equivalente, ["obra_id", "data"], "left")
    .join(dim_obra.select("obra_id", "orcamento_total"), "obra_id")
    .withColumn("dias_atraso_prazo",
                F.greatest(F.lit(0), F.datediff("data", "data_plano_equivalente")))
    .withColumn("valor_realizado",
                F.round(F.col("orcamento_total") * F.col("avanco_real_pct") / 100, 2))
    .select(
        "obra_id",
        chave_data("data").alias("data_key"),
        "avanco_planeado_pct",
        "avanco_real_pct",
        F.round(F.col("avanco_real_pct") - F.col("avanco_planeado_pct"), 2).alias("desvio_avanco_pp"),
        "dias_atraso_prazo",
        "orcamento_acumulado_planeado",
        "valor_realizado",
        "custo_acumulado",
        F.round(F.col("custo_acumulado") - F.col("valor_realizado"), 2).alias("desvio_custo"),
        "n_trabalhadores", "horas_trabalhadas", "chuva_mm", "dia_chuva", "incidentes_seguranca",
    )
)

gravar_gold(fact_registo_obra, "fact_registo_obra")

# COMMAND ----------

data_referencia = registos.agg(F.max("data")).first()[0]   # o dia mais recente dos dados

fact_entrega_material = (
    ler("encomendas_valido")
    .withColumn(
        "dias_atraso",
        F.when(F.col("estado") == "entregue",
               F.greatest(F.lit(0), F.datediff("data_entrega_real", "data_entrega_prevista")))
         .otherwise(F.greatest(F.lit(0), F.datediff(F.lit(data_referencia), "data_entrega_prevista"))))
    .withColumn("atrasada", F.col("dias_atraso") > 0)
    .select(
        "encomenda_id", "obra_id", "fornecedor_id", "material_id",
        chave_data("data_encomenda").alias("data_encomenda_key"),
        chave_data("data_entrega_prevista").alias("data_entrega_prevista_key"),
        chave_data("data_entrega_real").alias("data_entrega_real_key"),
        "quantidade", "valor_total", "estado", "dias_atraso", "atrasada",
    )
)

gravar_gold(fact_entrega_material, "fact_entrega_material")

# COMMAND ----------

def contar_orfaos(fato, coluna_fk, dim, coluna_pk):
    chaves = dim.select(F.col(coluna_pk).alias("_chave"))
    return (fato.filter(F.col(coluna_fk).isNotNull())
            .join(chaves, F.col(coluna_fk) == F.col("_chave"), "left_anti").count())

verificacoes = [
    (fact_registo_obra, "obra_id", dim_obra, "obra_id"),
    (fact_registo_obra, "data_key", dim_data, "data_key"),
    (fact_entrega_material, "obra_id", dim_obra, "obra_id"),
    (fact_entrega_material, "fornecedor_id", dim_fornecedor, "fornecedor_id"),
    (fact_entrega_material, "material_id", dim_material, "material_id"),
    (fact_entrega_material, "data_encomenda_key", dim_data, "data_key"),
    (fact_entrega_material, "data_entrega_prevista_key", dim_data, "data_key"),
    (fact_entrega_material, "data_entrega_real_key", dim_data, "data_key"),
]
for fato, fk, dim, pk in verificacoes:
    print(f"{fk:28s} chaves sem correspondência: {contar_orfaos(fato, fk, dim, pk)}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT f.nome_fornecedor,
# MAGIC        COUNT(*) AS encomendas,
# MAGIC        SUM(CASE WHEN e.atrasada THEN 1 ELSE 0 END) AS atrasadas,
# MAGIC        ROUND(AVG(e.dias_atraso), 1) AS atraso_medio_dias
# MAGIC FROM workspace.gold.fact_entrega_material e
# MAGIC JOIN workspace.gold.dim_fornecedor f ON e.fornecedor_id = f.fornecedor_id
# MAGIC GROUP BY f.nome_fornecedor
# MAGIC ORDER BY atrasadas DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT registo_id, obra_id, data, motivos
# MAGIC FROM workspace.silver.registos_diarios_quarentena;

# COMMAND ----------

