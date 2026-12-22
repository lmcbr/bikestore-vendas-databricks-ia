# Databricks notebook source
# MAGIC %md
# MAGIC # Funções de controle de carga
# MAGIC Equivalentes às funções `oracnt*` do documento "Data Manager - Automatização da Carga". Use com `%run`.
# MAGIC
# MAGIC | Status da carga | Status da execução |
# MAGIC |---|---|
# MAGIC | 1 não iniciada, 2 em execução, 3 finalizada, 4 abortada | 1 em execução, 2 sucesso, 3 warnings, 4 falha |
# MAGIC
# MAGIC **Período de referência:** `>= DT_REF_INICIO` e `< DT_REF_FIM`. O fim de uma carga é o início da próxima e nunca passa da data/hora atual.
# MAGIC
# MAGIC | Periodicidade | Fim da próxima carga |
# MAGIC |---|---|
# MAGIC | E (eventual) | data/hora atual; permite várias cargas por dia |
# MAGIC | D (diária) | data/hora atual; uma carga por dia |
# MAGIC | S (semanal) | fim anterior + 7 dias × `IN_PERIODICIDADE` |
# MAGIC | M (mensal) | fim anterior + `IN_PERIODICIDADE` meses |

# COMMAND ----------

import random
import time


class ControleCarga:
    def __init__(self, catalogo, esquema, sistema):
        self.ctl = f"{catalogo}.{esquema}"
        self.sistema = sistema
        # Datas de controle no horário de Brasília
        spark.conf.set("spark.sql.session.timeZone", "America/Sao_Paulo")

    def _consulta(self, sql, **args):
        return spark.sql(sql.replace("{ctl}", self.ctl), args=args).collect()

    def _grava(self, sql, **args):
        # Processos paralelos gravam nas mesmas tabelas; em conflito de concorrência o Delta recusa a gravação e tentamos de novo
        for tentativa in range(1, 16):
            try:
                return self._consulta(sql, **args)
            except Exception as erro:
                texto = str(erro).upper()
                conflito = "CONCURRENT" in texto or "METADATA_CHANGED" in texto or "METADATACHANGED" in texto
                if not conflito or tentativa == 15:
                    raise
                time.sleep(random.uniform(0.5, 1.5 + tentativa / 2))

    # ---------- sistema ----------
    def obter_id_sistema(self):
        linhas = self._consulta("SELECT ID_SISTEMA FROM {ctl}.CNT_SISTEMA WHERE NM_SISTEMA = :s", s=self.sistema)
        return linhas[0][0] if linhas else 0

    def cadastra_sistema(self, periodicidade, intervalo):
        if self.obter_id_sistema() == 0:
            self._grava(
                """INSERT INTO {ctl}.CNT_SISTEMA (ID_SISTEMA, NM_SISTEMA, TP_PERIODICIDADE, IN_PERIODICIDADE)
                   SELECT CAST(coalesce(max(ID_SISTEMA), 0) + 1 AS INT), :s, :p, CAST(:i AS INT) FROM {ctl}.CNT_SISTEMA""",
                s=self.sistema, p=periodicidade, i=intervalo,
            )
        return self.obter_id_sistema()

    # ---------- carga ----------
    def obter_ultima_carga(self):
        linhas = self._consulta(
            "SELECT * FROM {ctl}.CNT_CARGA WHERE ID_SISTEMA = :id ORDER BY NU_CARGA DESC LIMIT 1", id=self.obter_id_sistema()
        )
        return linhas[0] if linhas else None

    def _insere_carga(self, numero, ref_inicio, ref_fim, status):
        inicio = "localtimestamp()" if status == 2 else "NULL"
        self._grava(
            f"""INSERT INTO {{ctl}}.CNT_CARGA
                (NU_CARGA, ID_SISTEMA, DT_INICIO_CARGA, DT_REF_INICIO, DT_REF_FIM, CD_STATUS_CARGA)
                SELECT CAST(:n AS INT), CAST(:id AS INT), {inicio},
                       CAST(:ri AS TIMESTAMP_NTZ), CAST(:rf AS TIMESTAMP_NTZ), CAST(:st AS SMALLINT)""",
            n=numero, id=self.obter_id_sistema(), ri=str(ref_inicio), rf=str(ref_fim), st=status,
        )

    def cadastra_carga_inicial(self, ref_inicio, ref_fim):
        if self.obter_ultima_carga() is None:
            self._insere_carga(1, ref_inicio, ref_fim, 1)
        return self.obter_ultima_carga()

    def atualiza_status_carga(self, status):
        carga = self.obter_ultima_carga()
        extra = {2: ", DT_INICIO_CARGA = coalesce(DT_INICIO_CARGA, localtimestamp())", 3: ", DT_FIM_CARGA = localtimestamp()"}
        self._grava(
            f"""UPDATE {{ctl}}.CNT_CARGA SET CD_STATUS_CARGA = CAST(:st AS SMALLINT) {extra.get(status, '')}
                WHERE ID_SISTEMA = :id AND NU_CARGA = :n""",
            st=status, id=carga.ID_SISTEMA, n=carga.NU_CARGA,
        )

    def verifica_carga(self):
        """Inicia, continua ou cria a carga. Retorna 2 (em execução), -1 (sem carga inicial) ou -2 (carga em dia)."""
        carga = self.obter_ultima_carga()
        if carga is None:
            return -1
        if carga.CD_STATUS_CARGA in (1, 4):
            self.atualiza_status_carga(2)
        elif carga.CD_STATUS_CARGA == 3:
            proxima = self._consulta(
                """SELECT ref_fim,
                          ref_fim > CAST(:rf AS TIMESTAMP_NTZ)
                          AND ref_fim <= localtimestamp()
                          AND (tp <> 'D' OR CAST(ref_fim AS DATE) > CAST(:rf AS DATE)) AS pode_criar
                   FROM (SELECT TP_PERIODICIDADE AS tp,
                                CASE TP_PERIODICIDADE
                                    WHEN 'S' THEN CAST(:rf AS TIMESTAMP_NTZ) + make_dt_interval(7 * IN_PERIODICIDADE)
                                    WHEN 'M' THEN CAST(:rf AS TIMESTAMP_NTZ) + make_ym_interval(0, IN_PERIODICIDADE)
                                    ELSE localtimestamp()
                                END AS ref_fim
                         FROM {ctl}.CNT_SISTEMA WHERE ID_SISTEMA = :id)""",
                rf=str(carga.DT_REF_FIM), id=carga.ID_SISTEMA,
            )[0]
            if not proxima.pode_criar:
                return -2
            self._insere_carga(carga.NU_CARGA + 1, carga.DT_REF_FIM, proxima.ref_fim, 2)
        return 2

    # ---------- processo ----------
    def obter_status_processo(self, processo):
        """Status da última execução do processo na carga atual (None = não executado)."""
        carga = self.obter_ultima_carga()
        linhas = self._consulta(
            """SELECT e.CD_STATUS_EXEC FROM {ctl}.CNT_EXEC_PROCESSO e JOIN {ctl}.CNT_PROCESSO p ON p.NU_PROCESSO = e.NU_PROCESSO
               WHERE p.NM_PROCESSO = :p AND e.ID_SISTEMA = :id AND e.NU_CARGA = :n ORDER BY e.NU_EXEC_PROCESSO DESC LIMIT 1""",
            p=processo, id=carga.ID_SISTEMA, n=carga.NU_CARGA,
        )
        return linhas[0][0] if linhas else None

    def verifica_processo(self, processo, tipo=3, warning="N"):
        """Cadastra o processo, se preciso, e uma nova execução. Retorna False se já concluiu na carga atual."""
        if self.obter_status_processo(processo) in (2, 3):
            return False
        self._grava(
            """INSERT INTO {ctl}.CNT_PROCESSO (NM_PROCESSO, ST_WARNING, CD_TIPO_PROC)
               SELECT :p, :w, CAST(:t AS SMALLINT) WHERE NOT EXISTS (SELECT 1 FROM {ctl}.CNT_PROCESSO WHERE NM_PROCESSO = :p)""",
            p=processo, w=warning, t=tipo,
        )
        # Execução interrompida sem registrar o fim (ex.: job cancelado) é encerrada como falha
        if self.obter_status_processo(processo) == 1:
            self.atualiza_processo(processo, 4)
        carga = self.obter_ultima_carga()
        self._grava(
            """INSERT INTO {ctl}.CNT_EXEC_PROCESSO (NU_CARGA, ID_SISTEMA, NU_PROCESSO, DT_INICIO_EXEC, CD_STATUS_EXEC)
               SELECT CAST(:n AS INT), CAST(:id AS INT), NU_PROCESSO, localtimestamp(), CAST(1 AS SMALLINT)
               FROM {ctl}.CNT_PROCESSO WHERE NM_PROCESSO = :p""",
            n=carga.NU_CARGA, id=carga.ID_SISTEMA, p=processo,
        )
        return True

    def atualiza_processo(self, processo, status):
        """Encerra a execução em andamento do processo na carga atual."""
        carga = self.obter_ultima_carga()
        self._grava(
            """UPDATE {ctl}.CNT_EXEC_PROCESSO SET CD_STATUS_EXEC = CAST(:st AS SMALLINT), DT_FIM_EXEC = localtimestamp()
               WHERE ID_SISTEMA = :id AND NU_CARGA = :n AND CD_STATUS_EXEC = 1
                 AND NU_PROCESSO = (SELECT max(NU_PROCESSO) FROM {ctl}.CNT_PROCESSO WHERE NM_PROCESSO = :p)""",
            st=status, id=carga.ID_SISTEMA, n=carga.NU_CARGA, p=processo,
        )
