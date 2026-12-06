# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.gold;
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.bronze.raw;

# COMMAND ----------

from pyspark.sql import functions as F 

CATALOGO = "workspace"
PASTA_RAW = f"/Volumes/{CATALOGO}/bronze/raw"
TABELAS = ["obras","fornecedores","materiais","registos_diarios","encomendas"]

for nome in TABELAS:
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)       #tudo como texto: bronze = cópia fiel do ficheiro
        .csv(f"{PASTA_RAW}/{nome}.csv")
        .select(
            "*",
            F.current_timestamp().alias("_ingerido_em"),
            F.col("_metadata.file_path").alias("_ficheiro_origem"),
        )
    )    
    (df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema","true")
        .saveAsTable(f"{CATALOGO}.bronze.{nome}"))
    print(f"{nome:20s} {spark.table(f'{CATALOGO}.bronze.{nome}').count()} linhas")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.bronze;
# MAGIC

# COMMAND ----------

