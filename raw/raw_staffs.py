# Databricks notebook source
# MAGIC %md
# MAGIC # Carga raw: staffs
# MAGIC Lê `raw/arquivos/staffs.csv` e grava a tabela Delta Lake `dbw_bikestore.raw.staffs`, com os dados em `raw/staffs`.
# MAGIC
# MAGIC Os dados ficam como recebidos (tudo texto, inclusive o literal `NULL`); tipos e limpeza são tarefa da silver.
# MAGIC A carga é completa e substitui a anterior, então pode ser reexecutada.

# COMMAND ----------

dbutils.widgets.text("storage_account", "stbikestorevendas")
dbutils.widgets.text("container", "bikestore")
dbutils.widgets.text("catalogo", "dbw_bikestore")

base = f"abfss://{dbutils.widgets.get('container')}@{dbutils.widgets.get('storage_account')}.dfs.core.windows.net"
origem = f"{base}/raw/arquivos/staffs.csv"
destino = f"{base}/raw/staffs"
catalogo = dbutils.widgets.get("catalogo")
tabela = f"{catalogo}.raw.staffs"

colunas = ["staff_id", "first_name", "last_name", "email", "phone", "active", "store_id", "manager_id"]

# COMMAND ----------

from pyspark.sql import functions as F

df = (
    spark.read.format("csv")
    .option("header", True)
    .option("inferSchema", False)
    .option("escape", '"')
    .option("mode", "FAILFAST")
    .load(origem)
)

if df.columns != colunas:
    raise ValueError(f"Colunas inesperadas em {origem}: {df.columns}")

df = df.select(
    "*",
    F.col("_metadata.file_path").alias("_arquivo_origem"),
    F.current_timestamp().alias("_data_carga"),
)

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.raw")

# Tabela externa: registrada no Unity Catalog, com os arquivos Delta no container bikestore
(
    df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", True)
    .option("path", destino)
    .saveAsTable(tabela)
)

# COMMAND ----------

lidos = df.count()
gravados = spark.table(tabela).count()
if lidos == 0 or lidos != gravados:
    raise ValueError(f"Falha na carga de staffs: lidos={lidos}, gravados={gravados}")

display(spark.table(tabela).limit(10))
dbutils.notebook.exit(str(gravados))
