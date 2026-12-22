# Databricks notebook source
# MAGIC %md
# MAGIC # Cadastro do sistema e da carga inicial
# MAGIC Equivale ao fluxo `<SiglaSistema>_CadSistema`. Execute uma vez por sistema; se já existir, nada é alterado.
# MAGIC
# MAGIC - `periodicidade`: `E` eventual (várias por dia), `D` diária (uma por dia), `S` semanal, `M` mensal.
# MAGIC - `intervalo`: quantidade de semanas ou meses por carga.
# MAGIC - `data_ref_inicio` e `data_ref_fim`: período da primeira carga (`AAAA-MM-DD` ou `AAAA-MM-DD HH:MM:SS`). O fim não entra no período:
# MAGIC   para carregar até 31/12/2017, informe `2018-01-01`.

# COMMAND ----------

# MAGIC %run ./funcoes_controle

# COMMAND ----------

dbutils.widgets.text("catalogo", "dbw_bikestore")
dbutils.widgets.text("esquema_controle", "controle_carga")
dbutils.widgets.text("sistema", "Bike Store Vendas")
dbutils.widgets.text("periodicidade", "M")
dbutils.widgets.text("intervalo", "1")
dbutils.widgets.text("data_ref_inicio", "2016-01-01")
dbutils.widgets.text("data_ref_fim", "2018-01-01")

# COMMAND ----------

from datetime import datetime

ref_inicio = datetime.fromisoformat(dbutils.widgets.get("data_ref_inicio"))
ref_fim = datetime.fromisoformat(dbutils.widgets.get("data_ref_fim"))
if ref_inicio >= ref_fim:
    raise ValueError("data_ref_inicio deve ser menor que data_ref_fim")

controle = ControleCarga(
    dbutils.widgets.get("catalogo"), dbutils.widgets.get("esquema_controle"), dbutils.widgets.get("sistema")
)
agora = spark.sql("SELECT localtimestamp()").first()[0]
if ref_fim > agora:
    raise ValueError(f"data_ref_fim ({ref_fim}) é maior que a data atual ({agora})")

controle.cadastra_sistema(dbutils.widgets.get("periodicidade"), int(dbutils.widgets.get("intervalo")))
carga = controle.cadastra_carga_inicial(ref_inicio, ref_fim)
dbutils.notebook.exit(str(carga))
