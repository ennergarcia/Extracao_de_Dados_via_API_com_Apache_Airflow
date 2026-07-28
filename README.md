# ☕ Coffee Price ETL — Apache Airflow

Pipeline de ETL orquestrada com **Apache Airflow** que coleta, mensalmente, a série histórica do preço global do café via API pública, trata os dados e os persiste tanto em **CSV** quanto em um banco **SQLite**, pronta para consumo em análises ou dashboards.

## 📌 Visão geral

O projeto automatiza a extração do indicador **Global Price of Coffee** (Alpha Vantage API), executando de hora em hora uma DAG que:

1. Consulta a API e converte a resposta JSON em um DataFrame;
2. Trata valores ausentes/inconsistentes (ex.: pontos sem dado, representados como `"."`), convertendo-os para `0.00`;
3. Executa uma checagem simples de qualidade dos dados (dataframe vazio, valores nulos);
4. Persiste o resultado em modo *append*:
   - Arquivo `coffee2_dados.csv`
   - Tabela `coffee2_tabela` no banco `coffee2_database.db` (SQLite)

Toda a infraestrutura roda em containers Docker, orquestrados pelo Airflow (CeleryExecutor + PostgreSQL + Redis), usando o `docker-compose.yaml` oficial do projeto Apache Airflow.

## 🏗️ Arquitetura

```
API Alpha Vantage (COFFEE)
        │
        ▼
 coffee2_etl.py  ──► extração + tratamento + data quality
        │
        ▼
 coffee2_dag.py  ──► agenda a execução a cada 60 min (Airflow DAG)
        │
        ▼
 ┌─────────────┐     ┌───────────────────────┐
 │ coffee2_dados.csv │  coffee2_database.db (SQLite) │
 └─────────────┘     └───────────────────────┘
```

## 🛠️ Tecnologias utilizadas

- **Apache Airflow** (orquestração e agendamento)
- **Docker / Docker Compose** (containerização)
- **Python** — `pandas`, `requests`, `sqlite3`
- **SQLite** (persistência)
- **Alpha Vantage API** (fonte dos dados)

## 📂 Estrutura do projeto

```
coffee_airflow/
├── dags/
│   ├── coffee2_dag.py      # Definição da DAG e agendamento
│   ├── coffee2_etl.py      # Funções de extração, tratamento e carga
│   ├── coffee2_dados.csv   # Saída em CSV (gerada em runtime)
│   └── coffee2_database.db # Banco SQLite (gerado em runtime)
├── docker-compose.yaml     # Orquestração dos serviços Airflow
├── .env                    # Variáveis de ambiente (AIRFLOW_UID, etc.)
└── logs/                   # Logs de execução do Airflow
```

## 🚀 Como executar

**Pré-requisitos:** Docker e Docker Compose instalados.

```bash
# 1. Clone o repositório
git clone https://github.com/<seu-usuario>/coffee-airflow-etl.git
cd coffee-airflow-etl

# 2. Inicialize o banco de metadados do Airflow
docker compose up airflow-init

# 3. Suba os serviços
docker compose up
```

Acesse a interface web em [http://localhost:8080](http://localhost:8080):

- **Usuário:** `airflow`
- **Senha:** `airflow`

Ative a DAG `coffee2_dag` pela UI para iniciar as execuções agendadas (a cada 60 minutos).

> ⚠️ Se você já tiver um PostgreSQL rodando localmente na porta 5432, pare o serviço antes de subir os containers para evitar conflito de portas.

## 🔑 Configuração da API

O projeto consome a API da [Alpha Vantage](https://www.alphavantage.co/). Para uso próprio, gere uma chave gratuita e configure-a como variável de ambiente em vez de deixá-la fixa no código-fonte, por exemplo:

```python
API_KEY = os.environ["ALPHAVANTAGE_API_KEY"]
```

## 📊 Dados coletados

| Coluna | Descrição |
|---|---|
| `date` | Data de referência do dado (mensal) |
| `value` | Preço do café (cents per pound) |
| `name` | Nome do indicador |
| `interval` | Intervalo da série (monthly) |
| `unit` | Unidade de medida |
| `timestamp_coleta` | Data/hora em que o registro foi coletado |

## 📈 Possíveis evoluções

- Substituir a checagem de qualidade por validações mais robustas (ex.: `Great Expectations`)
- Trocar o SQLite por um banco relacional gerenciado
- Adicionar testes automatizados para as funções de ETL
- Construir um dashboard de visualização (Power BI) sobre o histórico coletado

## 👤 Autor

**Enner Sebastiao Garcia**
