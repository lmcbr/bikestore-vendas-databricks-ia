# Databricks notebook source
# MAGIC %md
# MAGIC # Fim do pipeline: finaliza a carga
# MAGIC Se todos os processos terminaram com sucesso, a carga passa a 3 (finalizada). Senão, passa a 4 (abortada) e o job termina com erro;
# MAGIC a próxima execução continua a mesma carga, só com os processos que faltam.

# COMMAND ----------

# MAGIC %run ./funcoes_controle

# COMMAND ----------

dbutils.widgets.text("catalogo", "dbw_bikestore")
dbutils.widgets.text("esquema_controle", "controle_carga")
dbutils.widgets.text("sistema", "Bike Store Vendas")
dbutils.widgets.text("processos", "")

# COMMAND ----------

processos = [p for p in dbutils.widgets.get("processos").split(",") if p]
if not processos:
    raise ValueError("Informe a lista de processos do pipeline")

controle = ControleCarga(
    dbutils.widgets.get("catalogo"), dbutils.widgets.get("esquema_controle"), dbutils.widgets.get("sistema")
)
carga = controle.obter_ultima_carga()
if carga is None or carga.CD_STATUS_CARGA in (1, 3):
    raise ValueError("Não há carga em andamento para finalizar")

pendentes = [p for p in processos if controle.obter_status_processo(p) not in (2, 3)]
if pendentes:
    controle.atualiza_status_carga(4)
    raise RuntimeError(f"Carga {carga.NU_CARGA} abortada. Processos sem sucesso: {', '.join(pendentes)}")

controle.atualiza_status_carga(3)
dbutils.notebook.exit(str(controle.obter_ultima_carga()))
