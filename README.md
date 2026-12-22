# Bike Store Vendas: controle de carga no Databricks

Este projeto carrega os arquivos CSV do Bike Store na camada raw, em tabelas Delta Lake, com um **controle de carga** que registra cada execução, sabe de onde continuar após uma falha e define o período dos dados incrementais.

O controle serve para vários sistemas (assuntos) ao mesmo tempo. O Bike Store Vendas é o primeiro.

**Conteúdo**

1. [Visão geral](#1-visão-geral)
2. [Como funciona o controle de carga](#2-como-funciona-o-controle-de-carga)
3. [Modelo de dados](#3-modelo-de-dados)
4. [Notebooks e funções](#4-notebooks-e-funções)
5. [Como implementar](#5-como-implementar)
6. [Operação do dia a dia](#6-operação-do-dia-a-dia)
7. [Consultas de monitoramento](#7-consultas-de-monitoramento)
8. [Problemas comuns](#8-problemas-comuns)
9. [Limitações e diferenças do modelo original](#9-limitações-e-diferenças-do-modelo-original)

---

## 1. Visão geral

### Recursos no Azure

Grupo de recursos `projeto_vendas`, região `eastus`.

| Recurso | Nome | Função |
|---|---|---|
| Storage (ADLS Gen2) | `stbikestorevendas` | Container `bikestore`, com as pastas `raw`, `silver` e `gold` |
| Azure Databricks (Premium) | `dbw-bikestore` | Notebooks, tabelas e job |
| Conector de acesso | `dbac-bikestore` | Identidade que o Databricks usa para acessar o storage, sem chaves no código |

No Unity Catalog, o conector está registrado como a credencial `cred_bikestore`, e o container como o local externo `ext_bikestore`.

### Onde fica cada coisa

| Item | Local |
|---|---|
| Arquivos de origem | `raw/arquivos/*.csv`, no container `bikestore` |
| Tabelas da camada raw | `dbw_bikestore.raw`, com os dados em `raw/<tabela>` no container |
| Banco de controle | `dbw_bikestore.controle_carga` |
| Notebooks de carga | `projeto_vendas/raw`, na pasta do usuário no workspace |
| Notebooks de controle | `projeto_vendas/controle`, na pasta do usuário no workspace |
| Pipeline | Job `carga_raw_bikestore` |

As camadas silver e gold ainda não têm tabelas.

### Estrutura do repositório

| Pasta | Conteúdo |
|---|---|
| `raw` | Notebooks de carga |
| `controle` | Notebooks do controle de carga |
| `jobs` | Definição do job e o script que a gera |
| `infra` | Template ARM dos recursos do Azure |
| `scripts` | Preparação do storage e do Databricks |

---

## 2. Como funciona o controle de carga

### Conceitos

| Conceito | O que é | Exemplo |
|---|---|---|
| **Sistema** | Assunto controlado, com sua periodicidade | Bike Store Vendas |
| **Carga** | Uma rodada do pipeline para um período de referência | Carga 2: janeiro de 2018 |
| **Processo** | Um notebook executado dentro da carga | `raw_orders_inc` |
| **Execução** | Cada tentativa de rodar um processo em uma carga | 1ª tentativa falhou, 2ª teve sucesso |

### Fluxo do pipeline

```mermaid
flowchart TD
    A[verifica_carga] --> B{carga_ativa?}
    B -- "não: carga em dia" --> Z[Fim, sem executar nada]
    B -- sim --> C["9 processos em paralelo<br/>(executa_processo)"]
    C --> D[finaliza_carga]
    D -- todos com sucesso --> E[Carga 3: finalizada]
    D -- algum sem sucesso --> F[Carga 4: abortada<br/>job termina com erro]
    F -. próxima execução continua a mesma carga .-> A
```

1. **`verifica_carga`** decide o que fazer conforme o status da última carga do sistema.
2. **`carga_ativa`** é a condição que interrompe o fluxo quando não há período novo para carregar.
3. **`executa_processo`** roda uma vez para cada notebook: cadastra a execução, executa o notebook e atualiza o status.
4. **`finaliza_carga`** confere se todos os processos tiveram sucesso e encerra a carga.

### O que `verifica_carga` faz em cada situação

| Situação da última carga | Ação | Retorno |
|---|---|---|
| Não existe carga | Erro: é preciso executar o `cad_sistema` | `-1` |
| 1 - Não iniciada | Inicia a carga | `2` |
| 2 - Em execução | Continua a mesma carga | `2` |
| 4 - Abortada | Retoma a mesma carga | `2` |
| 3 - Finalizada, com novo período disponível | Cria a próxima carga, já em execução | `2` |
| 3 - Finalizada, sem novo período | Não cria nada: a carga está em dia | `-2` |

### Período de referência

O período de uma carga é sempre:

```text
>= DT_REF_INICIO  e  < DT_REF_FIM
```

O fim **não entra** no período e vira o início da carga seguinte. Assim não há buraco entre as cargas, mesmo que a periodicidade mude.

| Periodicidade | Fim da próxima carga | Quando a carga é criada |
|---|---|---|
| **E** - eventual | Data e hora atuais | Sempre; permite várias cargas por dia |
| **D** - diária | Data e hora atuais | Uma vez por dia |
| **S** - semanal | Fim anterior + 7 dias × `IN_PERIODICIDADE` | Quando esse fim já passou |
| **M** - mensal | Fim anterior + `IN_PERIODICIDADE` meses | Quando esse fim já passou |

O fim nunca é maior que a data e hora atuais. As colunas de data do controle estão no **horário de Brasília**.

Exemplo de sequência mensal:

| Carga | `DT_REF_INICIO` | `DT_REF_FIM` | Dados carregados |
|---|---|---|---|
| 1 | 01/01/2016 | 01/01/2018 | Anos de 2016 e 2017 |
| 2 | 01/01/2018 | 01/02/2018 | Janeiro de 2018 |
| 3 | 01/02/2018 | 01/03/2018 | Fevereiro de 2018 |

### Falha e continuação

Quando um processo falha:

1. A execução dele recebe status 4 (falha), e a carga passa a 4 (abortada).
2. Os outros processos em paralelo continuam até o fim.
3. `finaliza_carga` termina com erro, e o job aparece como falho.
4. Na próxima execução do job, a **mesma carga** é retomada. Os processos que já tiveram sucesso são pulados, e só os que faltam rodam de novo.

Se o job for cancelado no meio, a execução fica como "em execução". Na retomada, ela é marcada como falha e o processo roda de novo.

### Quem usa as datas de referência

Só o `raw_orders_inc`. Ele lê o período da última carga em `CNT_CARGA`, filtra os pedidos por `order_date` e grava com `MERGE` por `order_id`: atualiza os existentes e insere os novos, sem duplicar.

> **Dia do início lido por inteiro.** `order_date` não tem hora. Se uma carga terminar às 15h, um pedido do mesmo dia que chegue às 17h ficaria fora da carga seguinte. Por isso, o filtro inclui todo o dia de `DT_REF_INICIO`.

Os outros 8 notebooks fazem carga completa: substituem a tabela a cada carga.

---

## 3. Modelo de dados

Banco `dbw_bikestore.controle_carga`, adaptado do script `DBCNT00 - SQL Server.sql`.

```mermaid
erDiagram
    CNT_SISTEMA ||--o{ CNT_CARGA : possui
    CNT_STATUS_CARGA ||--o{ CNT_CARGA : classifica
    CNT_CARGA ||--o{ CNT_EXEC_PROCESSO : registra
    CNT_PROCESSO ||--o{ CNT_EXEC_PROCESSO : executa
    CNT_STATUS_EXECUCAO ||--o{ CNT_EXEC_PROCESSO : classifica
    CNT_TIPO_PROCESSO ||--o{ CNT_PROCESSO : classifica
```

### Tabelas principais

**`CNT_SISTEMA`**: sistemas controlados

| Coluna | Descrição |
|---|---|
| `ID_SISTEMA` | Identificador (chave) |
| `NM_SISTEMA` | Nome usado no parâmetro `sistema` |
| `TP_PERIODICIDADE` | `E`, `D`, `S` ou `M` |
| `IN_PERIODICIDADE` | Quantidade de semanas ou meses por carga; ignorada em `E` e `D` |

**`CNT_CARGA`**: cargas de cada sistema

| Coluna | Descrição |
|---|---|
| `NU_CARGA`, `ID_SISTEMA` | Chave; a numeração recomeça em 1 para cada sistema |
| `DT_INICIO_CARGA`, `DT_FIM_CARGA` | Quando a carga começou e foi finalizada |
| `DT_REF_INICIO`, `DT_REF_FIM` | Período dos dados |
| `CD_STATUS_CARGA` | Status da carga |

**`CNT_PROCESSO`**: notebooks controlados, cadastrados automaticamente na primeira execução

| Coluna | Descrição |
|---|---|
| `NU_PROCESSO` | Identificador (chave) |
| `NM_PROCESSO` | Nome do notebook |
| `ST_WARNING` | `S` ou `N`; o pipeline grava `N` |
| `CD_TIPO_PROC` | Tipo; o pipeline grava 3 (JOB STREAM) |

**`CNT_EXEC_PROCESSO`**: cada tentativa de execução

| Coluna | Descrição |
|---|---|
| `NU_EXEC_PROCESSO` | Identificador da execução |
| `NU_CARGA`, `ID_SISTEMA`, `NU_PROCESSO` | Carga e processo executados |
| `DT_INICIO_EXEC`, `DT_FIM_EXEC` | Início e fim |
| `CD_STATUS_EXEC` | Status da execução |

### Domínios

| Código | `CNT_STATUS_CARGA` | `CNT_STATUS_EXECUCAO` | `CNT_TIPO_PROCESSO` |
|---|---|---|---|
| 1 | NAO INICIADA | EM EXECUCAO | DIMENSIONS |
| 2 | EM EXECUCAO | FINALIZADO COM SUCESSO | FACT BUILD |
| 3 | FINALIZADA | FINALIZADO COM WARNINGS | JOB STREAM |
| 4 | ABORTADA | FALHA NA EXECUCAO | - |

---

## 4. Notebooks e funções

### Pasta `controle`

| Notebook | Função | Quando executar |
|---|---|---|
| `cria_controle_carga` | Cria o banco, as tabelas e os domínios | Uma vez por ambiente |
| `cad_sistema` | Cadastra o sistema e a carga 1 | Uma vez por sistema |
| `verifica_carga` | Inicia, continua ou cria a carga | Pelo job |
| `executa_processo` | Executa um notebook com registro no controle | Pelo job |
| `finaliza_carga` | Finaliza ou aborta a carga | Pelo job |
| `funcoes_controle` | Classe `ControleCarga`, usada pelos demais | Não executar; é incluído com `%run` |

### Pasta `raw`

| Notebook | Tipo de carga | No pipeline |
|---|---|---|
| `raw_brands`, `raw_categories`, `raw_customers`, `raw_products`, `raw_stores`, `raw_staffs`, `raw_stocks`, `raw_order_items` | Completa | Sim |
| `raw_orders_inc` | Incremental, pelo período da carga | Sim |
| `raw_orders` | Completa | Não; use só para criar ou recriar a tabela `orders` |

### Funções da classe `ControleCarga`

Equivalem às funções `oracnt*` do documento "Data Manager - Automatização da Carga".

| Função | Função original | O que faz |
|---|---|---|
| `cadastra_sistema(periodicidade, intervalo)` | `oracntCadSistema` | Cadastra o sistema, se não existir |
| `cadastra_carga_inicial(ref_inicio, ref_fim)` | `oracntCadCargaInicial` | Cadastra a carga 1 como não iniciada |
| `verifica_carga()` | `oracntVerificaCarga` | Inicia, continua ou cria a carga |
| `verifica_processo(processo)` | `oracntVerificaProcesso` | Cadastra processo e execução; retorna `False` se já concluiu na carga |
| `atualiza_processo(processo, status)` | `oracntAtualizaProcesso` | Encerra a execução com o status informado |
| `atualiza_status_carga(status)` | `oracntAtualizaStatusCarga` e `oracntFinalizaCarga` | Altera o status da carga |
| `obter_ultima_carga()` | `oracntObterMaxNuCarga`, `oracntObterStatusCarga`, `oracntObterDataRefIni` e `oracntObterDataRefFim` | Retorna a última carga, com número, status e datas |
| `obter_status_processo(processo)` | `oracntObterStatusProcesso` | Status da última execução na carga atual |
| `obter_id_sistema()` | `oracntObterIdSistema` | Identificador do sistema; 0 se não existir |

### Parâmetros do job

| Parâmetro | Padrão | Função |
|---|---|---|
| `sistema` | `Bike Store Vendas` | Sistema a carregar |
| `catalogo` | `dbw_bikestore` | Catálogo das tabelas |
| `esquema_controle` | `controle_carga` | Banco de controle |
| `esquema` | `raw` | Esquema da tabela que o `raw_orders_inc` atualiza |

As datas de referência não são parâmetros: o `raw_orders_inc` as busca em `CNT_CARGA`.

---

## 5. Como implementar

### 5.1. Implantar do zero

Pré-requisitos: workspace com Unity Catalog, computação serverless e acesso do Databricks ao container.

1. **Crie os recursos do Azure** com o template `infra/main.json`. Os nomes são parâmetros; o do storage precisa ser único em todo o Azure.

   ```powershell
   az deployment group create -g projeto_vendas --template-file infra/main.json
   ```

2. **Prepare o storage.** O script cria as pastas `raw`, `silver` e `gold` e envia os CSVs para `raw/arquivos`. Os CSVs não estão no repositório; informe a pasta onde eles estão.

   ```powershell
   .\scripts\prepara_storage.ps1 -PastaCsv '<pasta-dos-csvs>'
   ```

3. **Prepare o Databricks.** O script registra a credencial e o local externo no Unity Catalog, importa os notebooks e cria o job.

   ```powershell
   .\scripts\prepara_databricks.ps1 -PastaProjeto '/Users/<seu-usuario>/projeto_vendas'
   ```

4. **Execute os 9 notebooks de carga completa** da pasta `raw`, incluindo `raw_orders`. O `raw_orders_inc` exige que a tabela `orders` já exista.
5. **Execute `cria_controle_carga`.**
6. **Execute `cad_sistema`**, informando a periodicidade e o período da carga 1.
7. **Execute o job** `carga_raw_bikestore`.

Os dois scripts mantêm o que já existe e podem ser executados de novo. Para substituir CSVs ou notebooks, use `-Sobrescrever`. Se você mudou os nomes no passo 1, informe-os também nos scripts; os notebooks e o job usam `stbikestorevendas` e `dbw_bikestore` como padrão.

### 5.2. Incluir um novo notebook no pipeline

1. **Crie o notebook** na pasta `raw`. Ele deve:
   - lançar um erro quando a carga falhar, pois é assim que o controle detecta a falha;
   - poder ser executado de novo sem duplicar dados;
   - terminar com `dbutils.notebook.exit(...)`, para o resultado aparecer na tarefa.
2. **Inclua a tarefa no job**, pela tela dele:

   - criar uma tarefa com o notebook `executa_processo` e o parâmetro `processo` = nome do notebook;
   - fazê-la depender de `carga_ativa` (verdadeiro);
   - incluí-la nas dependências de `finaliza_carga` e no parâmetro `processos` dessa tarefa, separado por vírgula e sem espaços.

> Se o nome não estiver em `processos`, a carga pode ser finalizada mesmo que esse notebook falhe.

Inclua também o nome na lista `PROCESSOS` de `jobs/gera_job.py` e execute `python jobs/gera_job.py`, para que o arquivo do job continue igual ao que está publicado.

Não é preciso cadastrar o processo: isso acontece na primeira execução.

### 5.3. Criar um notebook incremental

Use o período da carga em vez de datas fixas. O `%run` precisa ficar sozinho em uma célula:

```python
%run ../controle/funcoes_controle
```

```python
dbutils.widgets.text("catalogo", "dbw_bikestore")
dbutils.widgets.text("esquema_controle", "controle_carga")
dbutils.widgets.text("sistema", "Bike Store Vendas")

controle = ControleCarga(
    dbutils.widgets.get("catalogo"), dbutils.widgets.get("esquema_controle"), dbutils.widgets.get("sistema")
)
carga = controle.obter_ultima_carga()

inicio, fim = carga.DT_REF_INICIO, carga.DT_REF_FIM
```

Ao filtrar:

- **Coluna com data e hora:** use `>= inicio` e `< fim`.
- **Coluna só com data:** use `>= inicio.date()` e compare o fim como data e hora, como no `raw_orders_inc`.
- **Gravação:** prefira `MERGE` pela chave, porque uma carga retomada pode ler os mesmos registros de novo.

### 5.4. Controlar um novo sistema

As tabelas e os notebooks da pasta `controle` são os mesmos para todos os sistemas.

1. **Execute `cad_sistema`** com os dados do novo sistema. Por exemplo:

   | Parâmetro | Valor |
   |---|---|
   | `sistema` | `Financeiro` |
   | `periodicidade` | `M` |
   | `intervalo` | `1` |
   | `data_ref_inicio` | `2026-01-01` |
   | `data_ref_fim` | `2026-02-01` |

   Lembre-se de que o fim não entra no período: esse exemplo carrega janeiro inteiro.

2. **Crie um job próprio**, com a mesma estrutura: `verifica_carga`, `carga_ativa`, uma tarefa por processo e `finaliza_carga`.
3. **Informe no job** o parâmetro `sistema` com o mesmo nome do cadastro.
4. Se os notebooks estiverem em outra pasta, informe o parâmetro `pasta` nas tarefas `executa_processo`. O padrão é `../raw`.
5. **Mantenha o job com no máximo 1 execução simultânea.** Duas execuções do mesmo sistema ao mesmo tempo usariam a mesma carga.

---

## 6. Operação do dia a dia

### Executar

Em **Jobs e Pipelines > carga_raw_bikestore**, clique em **Executar agora**. O job não tem agendamento.

Executar um notebook da pasta `raw` diretamente carrega os dados, mas **não registra nada** no controle.

### Trocar a periodicidade

Faça o update **antes** de executar o job. A nova regra vale para a próxima carga, que começa no fim da última.

```sql
UPDATE dbw_bikestore.controle_carga.cnt_sistema
SET TP_PERIODICIDADE = 'M', IN_PERIODICIDADE = 1
WHERE NM_SISTEMA = 'Bike Store Vendas';
```

O `cad_sistema` não altera um sistema já cadastrado.

### Retomar uma carga abortada

Corrija a causa e execute o job de novo. Só os processos que faltam serão executados.

### Reprocessar um período de pedidos

Execute o `raw_orders_inc` diretamente, preenchendo `data_inicio` e `data_fim` (fim não incluído). Isso não altera o controle.

Use essa opção quando pedidos antigos mudarem na origem, como ao receber a data de envio: a carga incremental filtra por `order_date` e não percebe essa mudança.

### Ver o período e os parâmetros de uma execução

Abra a execução do job e clique na tarefa. O resultado mostra a carga, o processo, o período e as quantidades:

```text
carga 2 | raw_orders_inc | inicio=2018-01-01 00:00:00 fim=2018-02-01 00:00:00 extraidos=52 inseridos=0 total=1615
```

---

## 7. Consultas de monitoramento

**Última carga de cada sistema**

```sql
SELECT s.NM_SISTEMA, s.TP_PERIODICIDADE, c.NU_CARGA, st.DS_STATUS_CARGA,
       c.DT_REF_INICIO, c.DT_REF_FIM, c.DT_INICIO_CARGA, c.DT_FIM_CARGA
FROM dbw_bikestore.controle_carga.cnt_carga c
JOIN dbw_bikestore.controle_carga.cnt_sistema s ON s.ID_SISTEMA = c.ID_SISTEMA
JOIN dbw_bikestore.controle_carga.cnt_status_carga st ON st.CD_STATUS_CARGA = c.CD_STATUS_CARGA
QUALIFY row_number() OVER (PARTITION BY c.ID_SISTEMA ORDER BY c.NU_CARGA DESC) = 1
ORDER BY s.NM_SISTEMA;
```

**Processos de cada carga, com duração**

```sql
SELECT e.NU_CARGA, p.NM_PROCESSO, st.DS_STATUS_EXEC, e.DT_INICIO_EXEC, e.DT_FIM_EXEC,
       timestampdiff(SECOND, e.DT_INICIO_EXEC, e.DT_FIM_EXEC) AS DURACAO_SEGUNDOS
FROM dbw_bikestore.controle_carga.cnt_exec_processo e
JOIN dbw_bikestore.controle_carga.cnt_sistema s ON s.ID_SISTEMA = e.ID_SISTEMA
JOIN dbw_bikestore.controle_carga.cnt_processo p ON p.NU_PROCESSO = e.NU_PROCESSO
JOIN dbw_bikestore.controle_carga.cnt_status_execucao st ON st.CD_STATUS_EXEC = e.CD_STATUS_EXEC
WHERE s.NM_SISTEMA = 'Bike Store Vendas'
ORDER BY e.NU_CARGA DESC, e.NU_EXEC_PROCESSO;
```

**Falhas registradas**

```sql
SELECT s.NM_SISTEMA, e.NU_CARGA, p.NM_PROCESSO, e.DT_INICIO_EXEC, e.DT_FIM_EXEC
FROM dbw_bikestore.controle_carga.cnt_exec_processo e
JOIN dbw_bikestore.controle_carga.cnt_sistema s ON s.ID_SISTEMA = e.ID_SISTEMA
JOIN dbw_bikestore.controle_carga.cnt_processo p ON p.NU_PROCESSO = e.NU_PROCESSO
WHERE e.CD_STATUS_EXEC = 4
ORDER BY e.DT_INICIO_EXEC DESC;
```

O controle guarda o status, não a mensagem de erro. Para ver o erro, abra a tarefa na execução do job.

---

## 8. Problemas comuns

| Sintoma | Causa provável | O que fazer |
|---|---|---|
| O job termina com sucesso, mas não cria carga | A carga está em dia: o próximo período ainda não terminou ou a diária já rodou hoje | Aguardar, ou trocar a periodicidade para `E` |
| A carga foi criada com a periodicidade antiga | O update foi feito depois de iniciar o job | Fazer o update antes de executar |
| Os dados foram carregados, mas não há registro no controle | O notebook foi executado diretamente | Executar pelo job |
| "Não existe carga inicial cadastrada" | Sistema não cadastrado, ou nome diferente no parâmetro `sistema` | Executar `cad_sistema` ou corrigir o nome |
| "Não há carga em andamento" | `executa_processo` ou `finaliza_carga` foi executado fora do job | Executar pelo job |
| "Carga N abortada. Processos sem sucesso: ..." | Um ou mais processos falharam | Abrir a tarefa citada, corrigir e executar o job de novo |
| "A tabela ... não existe. Execute raw_orders" | A tabela `orders` foi apagada | Executar `raw_orders` e depois o job |
| `inseridos=0` no `raw_orders_inc` | Os pedidos do período já estavam na tabela e foram só atualizados | Nenhuma ação |

---

## 9. Limitações e diferenças do modelo original

- **Chaves:** no Unity Catalog, chaves primárias e estrangeiras são apenas informativas. Quem evita registros inválidos são as funções de controle; tenha cuidado ao alterar as tabelas manualmente.
- **Tipos:** `datetime` virou `TIMESTAMP_NTZ`, e as colunas `IDENTITY` são `BIGINT`. Os números de `IDENTITY` são únicos, mas podem ter intervalos.
- **`ST_ABORT` e contadores de registros:** são citados no documento original, mas não existem no script de criação e não foram implementados.
- **Status 3 (warnings):** é aceito como sucesso, mas nenhum notebook o grava hoje.
- **Periodicidade `P` (período):** é citada no documento, mas o script original não a permite.
- **Diária:** `IN_PERIODICIDADE` não é usado, e a carga vai até a data e hora atuais mesmo que haja vários dias em atraso.
- **Leitura do CSV:** o arquivo de pedidos é lido por inteiro a cada carga; o filtro reduz só o que é gravado.
- **Tempo limite:** cada notebook pode rodar por até 1 hora. O limite está em `executa_processo`.
- **Dados da raw:** todas as colunas são texto, inclusive o valor `NULL` dos arquivos. A conversão de tipos fica para a silver.
