"""Gera a definição do job carga_raw_bikestore (jobs/carga_raw_bikestore.json).

__PASTA_PROJETO__ é trocado pela pasta do projeto no workspace por scripts/prepara_databricks.ps1.
"""
import json, pathlib
RAIZ = "__PASTA_PROJETO__/controle"
PROCESSOS = ["raw_brands", "raw_categories", "raw_customers", "raw_products", "raw_stores",
             "raw_staffs", "raw_stocks", "raw_orders_inc", "raw_order_items"]
def nb(nome, **p):
    return {"notebook_path": f"{RAIZ}/{nome}", "source": "WORKSPACE", "base_parameters": p}
tarefas = [
    {"task_key": "verifica_carga", "notebook_task": nb("verifica_carga")},
    {"task_key": "carga_ativa", "depends_on": [{"task_key": "verifica_carga"}],
     "condition_task": {"op": "EQUAL_TO", "left": "{{tasks.verifica_carga.values.status_carga}}", "right": "2"}},
]
tarefas += [{"task_key": p, "depends_on": [{"task_key": "carga_ativa", "outcome": "true"}],
             "notebook_task": nb("executa_processo", processo=p)} for p in PROCESSOS]
tarefas.append({"task_key": "finaliza_carga", "depends_on": [{"task_key": p} for p in PROCESSOS],
                "run_if": "ALL_DONE", "notebook_task": nb("finaliza_carga", processos=",".join(PROCESSOS))})
for t in tarefas:
    if "notebook_task" in t:
        t["disable_auto_optimization"] = True  # sem repetição automática: cada falha fica registrada no controle
job = {"name": "carga_raw_bikestore", "max_concurrent_runs": 1,
       "parameters": [{"name": "sistema", "default": "Bike Store Vendas"}, {"name": "catalogo", "default": "dbw_bikestore"},
                      {"name": "esquema_controle", "default": "controle_carga"}, {"name": "esquema", "default": "raw"}],
       "tasks": tarefas}
pathlib.Path(__file__).with_name("carga_raw_bikestore.json").write_text(json.dumps(job, indent=2, ensure_ascii=False), encoding="utf-8")
