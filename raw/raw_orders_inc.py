# Databricks notebook source
# MAGIC %md
# MAGIC # Carga raw incremental: orders
# MAGIC Lê `raw/arquivos/orders.csv`, filtra por `order_date` e atualiza a tabela Delta Lake `dbw_bikestore.raw.orders`.
# MAGIC
# MAGIC O período vem da tabela de controle: `DT_REF_INICIO` e `DT_REF_FIM` da última carga do sistema em `CNT_CARGA`: `>= início` e `< fim`.
# MAGIC Como `order_date` não tem hora, o dia do início é sempre lido por inteiro, para não perder pedidos do mesmo dia da carga anterior.
# MAGIC
# MAGIC `data_inicio` e `data_fim` (`AAAA-MM-DD`, fim não incluído) são opcionais e só servem para reprocessar outro período manualmente; vazios, vale a tabela de controle.
# MAGIC
# MAGIC A gravação é um `MERGE` por `order_id`: atualiza pedidos existentes e insere os novos, então reexecutar não duplica.
# MAGIC A primeira carga deve ser feita com `raw_orders`.

# COMMAND ----------

# MAGIC %run ../controle/funcoes_controle

# COMMAND ----------

dbutils.widgets.text("storage_account", "stbikestorevendas")
dbutils.widgets.text("container", "bikestore")
dbutils.widgets.text("catalogo", "dbw_bikestore")
dbutils.widgets.text("esquema", "raw")
dbutils.widgets.text("esquema_controle", "controle_carga")
dbutils.widgets.text("sistema", "Bike Store Vendas")
dbutils.widgets.text("data_inicio", "")
dbutils.widgets.text("data_fim", "")

base = f"abfss://{dbutils.widgets.get('container')}@{dbutils.widgets.get('storage_account')}.dfs.core.windows.net"
origem = f"{base}/raw/arquivos/orders.csv"
tabela = f"{dbutils.widgets.get('catalogo')}.{dbutils.widgets.get('esquema')}.orders"

colunas = ["order_id", "customer_id", "order_status", "order_date", "required_date", "shipped_date", "store_id", "staff_id"]

# COMMAND ----------

from datetime import datetime

from pyspark.sql import functions as F

if not spark.catalog.tableExists(tabela):
    raise ValueError(f"A tabela {tabela} não existe. Execute raw_orders para a primeira carga.")


def ler_data(nome):
    valor = dbutils.widgets.get(nome).strip()
    return datetime.fromisoformat(valor) if valor else None


controle = ControleCarga(
    dbutils.widgets.get("catalogo"), dbutils.widgets.get("esquema_controle"), dbutils.widgets.get("sistema")
)
carga = controle.obter_ultima_carga()
if carga is None:
    raise ValueError(f"Não existe carga cadastrada para o sistema: {controle.sistema}")

data_inicio = ler_data("data_inicio") or carga.DT_REF_INICIO
data_fim = ler_data("data_fim") or carga.DT_REF_FIM
if data_inicio >= data_fim:
    raise ValueError(f"data_inicio ({data_inicio}) deve ser menor que data_fim ({data_fim})")

print(f"Filtro de order_date: >= {data_inicio:%Y-%m-%d} e < {data_fim} (carga {carga.NU_CARGA})")

# COMMAND ----------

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

# Filtro incremental na extração
data_pedido = F.to_date("order_date", "yyyy-MM-dd")
df = df.filter(
    (data_pedido >= F.lit(data_inicio.date()))
    & (data_pedido.cast("timestamp_ntz") < F.lit(str(data_fim)).cast("timestamp_ntz"))
)

df = df.select(
    "*",
    F.col("_metadata.file_path").alias("_arquivo_origem"),
    F.current_timestamp().alias("_data_carga"),
)

# COMMAND ----------

from delta.tables import DeltaTable

antes = spark.table(tabela).count()
extraidos = df.count()

(
    DeltaTable.forName(spark, tabela).alias("t")
    .merge(df.alias("s"), "t.order_id = s.order_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

# COMMAND ----------

depois = spark.table(tabela).count()
resultado = f"inicio={data_inicio} fim={data_fim} extraidos={extraidos} inseridos={depois - antes} total={depois}"
print(resultado)

display(spark.table(tabela).orderBy(F.col("order_date").desc()).limit(10))
dbutils.notebook.exit(resultado)
