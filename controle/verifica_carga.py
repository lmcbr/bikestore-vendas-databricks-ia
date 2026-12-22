# Databricks notebook source
# MAGIC %md
# MAGIC # Início do pipeline: verifica a carga
# MAGIC Inicia a carga não iniciada, continua a que está em execução ou abortada, ou cria a próxima se a última foi finalizada.

# COMMAND ----------

# MAGIC %run ./funcoes_controle

# COMMAND ----------

dbutils.widgets.text("catalogo", "dbw_bikestore")
dbutils.widgets.text("esquema_controle", "controle_carga")
dbutils.widgets.text("sistema", "Bike Store Vendas")

# COMMAND ----------

controle = ControleCarga(
    dbutils.widgets.get("catalogo"), dbutils.widgets.get("esquema_controle"), dbutils.widgets.get("sistema")
)
status = controle.verifica_carga()

if status == -1:
    raise ValueError(f"Não existe carga inicial cadastrada para o sistema: {controle.sistema}. Execute cad_sistema.")

# Lido pela condição carga_ativa do pipeline
dbutils.jobs.taskValues.set(key="status_carga", value=status)

if status == -2:
    dbutils.notebook.exit(f"Carga em dia para o sistema {controle.sistema}: nenhuma carga nova foi criada.")

dbutils.notebook.exit(str(controle.obter_ultima_carga()))
