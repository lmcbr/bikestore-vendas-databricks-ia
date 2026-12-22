# Databricks notebook source
# MAGIC %md
# MAGIC # Criação do banco de controle de carga
# MAGIC Adaptação de `DBCNT00 - SQL Server.sql` e `script_controle_carga_dominios.sql` para Delta Lake. Pode ser reexecutado: não apaga dados.
# MAGIC
# MAGIC Diferenças para o SQL Server: `datetime` virou `TIMESTAMP_NTZ`, colunas `IDENTITY` são `BIGINT`,
# MAGIC e chaves primárias e estrangeiras são apenas informativas no Unity Catalog (quem garante a integridade são as funções de controle).

# COMMAND ----------

dbutils.widgets.text("catalogo", "dbw_bikestore")
dbutils.widgets.text("esquema_controle", "controle_carga")

ctl = f"{dbutils.widgets.get('catalogo')}.{dbutils.widgets.get('esquema_controle')}"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {ctl} COMMENT 'Controle de carga dos sistemas'")

# COMMAND ----------

# MAGIC %md ## Tabelas

# COMMAND ----------

tabelas = {
    "CNT_TIPO_PROCESSO": """
        CD_TIPO_PROC SMALLINT NOT NULL,
        DS_TIPO_PROC VARCHAR(20),
        CONSTRAINT PK5 PRIMARY KEY (CD_TIPO_PROC)""",
    "CNT_STATUS_CARGA": """
        CD_STATUS_CARGA SMALLINT NOT NULL,
        DS_STATUS_CARGA VARCHAR(30),
        CONSTRAINT PK2 PRIMARY KEY (CD_STATUS_CARGA)""",
    "CNT_STATUS_EXECUCAO": """
        CD_STATUS_EXEC SMALLINT NOT NULL,
        DS_STATUS_EXEC VARCHAR(50),
        CONSTRAINT PK4 PRIMARY KEY (CD_STATUS_EXEC)""",
    "CNT_SISTEMA": """
        ID_SISTEMA INT NOT NULL,
        NM_SISTEMA VARCHAR(100),
        TP_PERIODICIDADE CHAR(1) COMMENT 'E=eventual, D=diaria, S=semanal, M=mensal',
        IN_PERIODICIDADE INT COMMENT 'Quantidade de semanas ou meses por carga (S e M)',
        CONSTRAINT PK1 PRIMARY KEY (ID_SISTEMA)""",
    "CNT_PROCESSO": f"""
        NU_PROCESSO BIGINT GENERATED ALWAYS AS IDENTITY NOT NULL,
        NM_PROCESSO VARCHAR(200),
        ST_WARNING CHAR(1),
        CD_TIPO_PROC SMALLINT NOT NULL,
        CONSTRAINT PK6 PRIMARY KEY (NU_PROCESSO),
        CONSTRAINT RefCNT_TIPO_PROCESSO12 FOREIGN KEY (CD_TIPO_PROC) REFERENCES {ctl}.CNT_TIPO_PROCESSO (CD_TIPO_PROC)""",
    "CNT_CARGA": f"""
        NU_CARGA INT NOT NULL,
        ID_SISTEMA INT NOT NULL,
        DT_INICIO_CARGA TIMESTAMP_NTZ,
        DT_FIM_CARGA TIMESTAMP_NTZ,
        DT_REF_INICIO TIMESTAMP_NTZ,
        DT_REF_FIM TIMESTAMP_NTZ,
        CD_STATUS_CARGA SMALLINT NOT NULL,
        CONSTRAINT PK7 PRIMARY KEY (NU_CARGA, ID_SISTEMA),
        CONSTRAINT RefCNT_STATUS_CARGA7 FOREIGN KEY (CD_STATUS_CARGA) REFERENCES {ctl}.CNT_STATUS_CARGA (CD_STATUS_CARGA),
        CONSTRAINT RefCNT_SISTEMA8 FOREIGN KEY (ID_SISTEMA) REFERENCES {ctl}.CNT_SISTEMA (ID_SISTEMA)""",
    "CNT_EXEC_PROCESSO": f"""
        NU_EXEC_PROCESSO BIGINT GENERATED ALWAYS AS IDENTITY NOT NULL,
        NU_CARGA INT NOT NULL,
        ID_SISTEMA INT NOT NULL,
        NU_PROCESSO BIGINT NOT NULL,
        DT_INICIO_EXEC TIMESTAMP_NTZ,
        DT_FIM_EXEC TIMESTAMP_NTZ,
        CD_STATUS_EXEC SMALLINT NOT NULL,
        CONSTRAINT PK8 PRIMARY KEY (NU_EXEC_PROCESSO, NU_CARGA, ID_SISTEMA, NU_PROCESSO),
        CONSTRAINT RefCNT_PROCESSO9 FOREIGN KEY (NU_PROCESSO) REFERENCES {ctl}.CNT_PROCESSO (NU_PROCESSO),
        CONSTRAINT RefCNT_STATUS_EXECUCAO10 FOREIGN KEY (CD_STATUS_EXEC) REFERENCES {ctl}.CNT_STATUS_EXECUCAO (CD_STATUS_EXEC),
        CONSTRAINT RefCNT_CARGA11 FOREIGN KEY (NU_CARGA, ID_SISTEMA) REFERENCES {ctl}.CNT_CARGA (NU_CARGA, ID_SISTEMA)""",
}

for nome, colunas in tabelas.items():
    spark.sql(f"CREATE TABLE IF NOT EXISTS {ctl}.{nome} ({colunas}) USING DELTA")

# COMMAND ----------

# Validações que o Delta aplica de fato (CHECK do script original)
checks = {
    ("CNT_SISTEMA", "ck_periodicidade"): "TP_PERIODICIDADE IN ('E', 'D', 'S', 'M')",
    ("CNT_PROCESSO", "ck_warning"): "ST_WARNING IN ('S', 'N')",
}

for (tabela, nome), regra in checks.items():
    propriedades = {p["key"].lower() for p in spark.sql(f"SHOW TBLPROPERTIES {ctl}.{tabela}").collect()}
    if f"delta.constraints.{nome}" not in propriedades:
        spark.sql(f"ALTER TABLE {ctl}.{tabela} ADD CONSTRAINT {nome} CHECK ({regra})")

# COMMAND ----------

# MAGIC %md ## Domínios

# COMMAND ----------

dominios = {
    ("CNT_TIPO_PROCESSO", "CD_TIPO_PROC", "DS_TIPO_PROC"): ["DIMENSIONS", "FACT BUILD", "JOB STREAM"],
    ("CNT_STATUS_CARGA", "CD_STATUS_CARGA", "DS_STATUS_CARGA"): ["NAO INICIADA", "EM EXECUCAO", "FINALIZADA", "ABORTADA"],
    ("CNT_STATUS_EXECUCAO", "CD_STATUS_EXEC", "DS_STATUS_EXEC"): [
        "EM EXECUCAO", "FINALIZADO COM SUCESSO", "FINALIZADO COM WARNINGS", "FALHA NA EXECUCAO",
    ],
}

for (tabela, codigo, descricao), valores in dominios.items():
    linhas = ", ".join(f"({i}, '{v}')" for i, v in enumerate(valores, 1))
    spark.sql(f"""
        MERGE INTO {ctl}.{tabela} t
        USING (SELECT CAST(col1 AS SMALLINT) AS cd, col2 AS ds FROM VALUES {linhas}) s
        ON t.{codigo} = s.cd
        WHEN NOT MATCHED THEN INSERT ({codigo}, {descricao}) VALUES (s.cd, s.ds)
    """)

display(spark.sql(f"SHOW TABLES IN {ctl}"))
