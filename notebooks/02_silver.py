# Databricks notebook source
from pyspark.sql import functions as F

CATALOGO = "workspace"

#Tipo de cada coluna que deixa de ser texto (o resto continua como está)
TIPOS = {
    "obras": {"data_inicio": "date", "data_fim_prevista": "date", "orcamento_total": "double"},
    "fornecedores": {},
    "materiais": {},
    "registos_diarios": {
        "data": "date", "avanco_planeado_pct": "double", "avanco_real_pct": "double",
        "orcamento_acumulado_planeado": "double", "custo_acumulado": "double",
        "n_trabalhadores": "int", "horas_trabalhadas": "double",
        "chuva_mm": "double", "incidentes_seguranca": "int",
    },
    "encomendas": {
        "data_encomenda": "date", "data_entrega_prevista": "date", "data_entrega_real": "date",
        "quantidade": "int", "valor_total": "double",
    },
}

# Chave de cada tabela, usada para remover duplicados
CHAVES = {
    "obras": "obra_id", "fornecedores": "fornecedor_id", "materiais": "material_id",
    "registos_diarios": "registo_id", "encomendas": "encomenda_id",
}

def converter_tipos(df, tipos):
    """Converte colunas de texto para o tipo certo. Se um valor não se puder converter, fica nulo."""
    for coluna, tipo in tipos.items():
        if tipo == "int":
            # o CSV tem "39.0" (o pandas escreve assim quando a coluna tem nulos),
            # por isso passamos primeiro por double
            expressao = f"try_cast(try_cast({coluna} as double) as int)"
        else:
            expressao = f"try_cast({coluna} as {tipo})"
        df = df.withColumn(coluna, F.expr(expressao))
    return df


# COMMAND ----------

for nome, tipos in TIPOS.items():
    bronze = spark.table(f"{CATALOGO}.bronze.{nome}")
  
    silver = converter_tipos(bronze, tipos)
    silver = silver.dropDuplicates([CHAVES[nome]])      #remove cópias exatas

    if nome == "registos_diarios":
        #dia de chuva = pelo menos 1 mm (convenção meteorológica)
        silver = silver.withColumn("dia_chuva", F.col("chuva_mm") >=1)
        #adiciona nova coluna "dia_chuva", caso se verifique que na coluna chuva_mm haja uma valor acima de 1, aparecerá True

    (silver.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{CATALOGO}.silver.{nome}") )

    print(f"{nome:20s} bronze={bronze.count():4d}  silver={spark.table(f'{CATALOGO}.silver.{nome}').count():4d}")
  
    

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS linhas,
# MAGIC   SUM(CASE WHEN avanco_real_pct IS NULL THEN 1 ELSE 0 END) AS nulos_avanco, """conta linhas sem avanço real"""
# MAGIC   SUM(CASE WHEN custo_acumulado IS NULL THEN 1 ELSE 0 END) AS nulos_custo,  """conta linhas sem custo"""
# MAGIC   SUM(CASE WHEN avanco_real_pct > 100 OR avanco_real_pct < 0 THEN 1 ELSE 0 END) AS avanco_fora,
# MAGIC   SUM(CASE WHEN dia_chuva THEN 1 ELSE 0 END) AS dias_chuva
# MAGIC FROM workspace.silver.registos_diarios;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE workspace.silver.registos_diarios;

# COMMAND ----------

