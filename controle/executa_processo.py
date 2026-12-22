# Databricks notebook source
# MAGIC %md
# MAGIC # Executa um processo com controle de carga
# MAGIC Cadastra a execução, roda o notebook `pasta/processo` e atualiza o status (2 sucesso, 4 falha).
# MAGIC Se o processo já terminou com sucesso na carga atual, não executa de novo.

# COMMAND ----------

# MAGIC %run ./funcoes_controle

# COMMAND ----------

dbutils.widgets.text("catalogo", "dbw_bikestore")
dbutils.widgets.text("esquema_controle", "controle_carga")
dbutils.widgets.text("sistema", "Bike Store Vendas")
dbutils.widgets.text("esquema", "raw")
dbutils.widgets.text("pasta", "../raw")
dbutils.widgets.text("processo", "")

# COMMAND ----------

processo = dbutils.widgets.get("processo")
controle = ControleCarga(
    dbutils.widgets.get("catalogo"), dbutils.widgets.get("esquema_controle"), dbutils.widgets.get("sistema")
)

carga = controle.obter_ultima_carga()
if carga is None or carga.CD_STATUS_CARGA in (1, 3):
    raise ValueError("Não há carga em andamento. Execute pelo pipeline, que inicia a carga em verifica_carga.")

if not controle.verifica_processo(processo):
    dbutils.notebook.exit(f"{processo} já foi executado na carga {carga.NU_CARGA}")

# COMMAND ----------

parametros = {nome: dbutils.widgets.get(nome) for nome in ("catalogo", "esquema", "esquema_controle", "sistema")}

try:
    resultado = dbutils.notebook.run(f"{dbutils.widgets.get('pasta')}/{processo}", 3600, parametros)
except Exception:
    controle.atualiza_processo(processo, 4)
    controle.atualiza_status_carga(4)
    raise

controle.atualiza_processo(processo, 2)
dbutils.notebook.exit(f"carga {carga.NU_CARGA} | {processo} | {resultado}")
