# Projeto Data Lake — Acidentes Rodoviários (PRF) e Infraestrutura Viária (DNIT/SNV)

Data Lake estruturado na arquitetura **Medallion (Raw → Bronze → Silver → Gold)** com controle de metadados, dicionário de dados, consultas SQL analíticas e suporte híbrido ao **Supabase (Storage + PostgreSQL)** e **DuckDB/Parquet local**.

---

## 1. Perguntas da Equipe e Principais Achados

O projeto foi construído para responder a duas perguntas centrais (além de análises complementares em SQL sobre a camada Gold):

1. **Onde os acidentes são mais fatais no Brasil?**
   - **Por Unidade Federativa (`Q1`):** Os maiores índices de fatalidade ocorrem no **Pará (`18,45%` dos acidentes são fatais; `21,30` mortos/100 acidentes)** e no **Maranhão (`18,14%`; `21,46` mortos/100 acidentes)**, seguidos por **RR (`13,07%`)**, **TO (`12,12%`)** e **BA (`11,88%`)**. Em contraste, **DF (`3,86%`)**, **SC (`4,20%`)** e **SP (`4,53%`)** registram as menores taxas de letalidade.
   - **Por Rodovia Federal (`Q2`, mínimo 500 acidentes):** Destacam-se **BR-316/MA (`23,37%` fatais)**, **BR-010/PA (`22,79%`)**, **BR-222/MA (`21,70%`)**, **BR-230/MA (`20,70%`)** e **BR-135/PI (`18,65%`)**.

2. **Há correlação entre mais acidentes fatais e lugares com pistas de menor infraestrutura?**
   - **Sim.** Na análise por categoria de pista (`Q3`), acidentes em **Pista Simples (`9,81%` fatais)** e em trechos **Não Pavimentados / Em Implantação no SNV (`9,55%`)** têm mais do que o **dobro** da letalidade observada em **Pista Dupla (`4,77%`)** e **Pista Múltipla (`4,14%`)**.
   - **Correlação de Pearson em SQL (`Q4`):**
     - Entre as 27 UFs: `% de acidentes em pista de menor infraestrutura` × `taxa de fatalidade` apresenta **$r = 0{,}628$**; e `% da malha SNV não duplicada` × `taxa de fatalidade` apresenta **$r = 0{,}435$**.
     - Entre 161 rodovias `BR/UF` (com $\ge 200$ acidentes): **$r = 0{,}512$** (por ocorrência) e **$r = 0{,}396$** (pela extensão não duplicada no SNV).
   - **Agravo por período noturno e ausência de concessão (`Q5`):** Em pistas de menor infraestrutura, durante a **Noite/Transição** e em trechos **sem concessão**, a fatalidade chega a **`14,18%`** (`16,85` mortos/100 acidentes), frente a **`2,83%`** em pistas duplas/múltiplas durante o dia em vias concedidas.

---

## 2. Fontes de Dados

| Fonte | Origem | Arquivos e Cobertura | Observações Técnicas |
| :--- | :--- | :--- | :--- |
| **PRF (Polícia Rodoviária Federal)** | Google Drive (`1pIPT4MF_CgK-hNN3pf03JAq6Q5_dJvVj`) | `datatran2021.csv`, `acidentes2022.csv`, `datatran2023.csv`, `datatran2024.csv`, `acidentes2025.csv` (2021–2025) | `datatran*.csv` traz **1 linha por acidente** (30 colunas); `acidentes*.csv` traz **1 linha por pessoa/veículo** (35 colunas). Na camada Silver os dados de 2022 e 2025 são agregados ao grão de `acidente_id` para evitar duplicação. |
| **DNIT — SNV (Sistema Nacional de Viação)** | Google Drive (`1AvuXgmn9IuQ_JaE8exKnQvd0Ivxprrym`) | 26 planilhas `SNV_202001A.xls` a `SNV_202511A.xls` (`.xls` e `.xlsx`, 2020–2025) | Planilhas possuem metadados nas 2 primeiras linhas (cabeçalho real na linha 3) e pequenas variações de nome (`UF `, `OBRAS`/`Obras`, `Desc Coinc` opcional), tratadas na camada Silver. |

> **Nota de escopo:** O notebook exploratório inicial (`Cópia_de_Untitled6.ipynb`) continha uma requisição isolada para a API `open-meteo` sem uso posterior e referências inativas (`df_acidentes_rmm`). O pipeline oficial foca integralmente nas fontes PRF + SNV.

---

## 3. Arquitetura do Data Lake e Fluxo de Metadados

![Arquitetura do Data Lake](docs/arquitetura_datalake.png)

```mermaid
flowchart LR
    subgraph Fontes
        PRF["Google Drive PRF<br/>datatran*.csv + acidentes*.csv"]
        SNV["Google Drive DNIT/SNV<br/>26 planilhas .xls/.xlsx"]
    end

    subgraph Ingestao_Raw["Ingestão & Raw (src/ingest.py)"]
        RAW["data/raw/ + Supabase Storage<br/>Arquivos originais intactos (243,6 MB)"]
    end

    subgraph Bronze["Camada Bronze (src/bronze.py)"]
        BRZ["Parquet Snappy (31,9 MB) + Storage<br/>Texto puro + _source_file, _ingested_at, _run_id"]
    end

    subgraph Silver["Camada Silver (src/silver.py)"]
        SLV["silver.acidentes (342.670)<br/>silver.snv_trechos (193.474)<br/>Tipado, padronizado e sem duplicatas"]
    end

    subgraph Gold["Camada Gold (src/gold.py)"]
        GLD["gold.fato_acidentes_infraestrutura (342.670)<br/>gold.resumo_localidade_fatalidade (27)<br/>gold.resumo_rodovia_uf (277)"]
    end

    subgraph Consumo["Consultas SQL (sql/queries_gold.sql)"]
        SQL["src/run_queries.py<br/>Q1–Q5 (Supabase Postgres / DuckDB)"]
    end

    META[("Metadados<br/>metadata.etl_loads +<br/>docs/data_dictionary.md")]

    PRF --> RAW
    SNV --> RAW
    RAW --> BRZ
    BRZ --> SLV
    SLV --> GLD
    GLD --> SQL

    RAW -.->|"log + sha256 + linhas"| META
    BRZ -.->|"log + linhas"| META
    SLV -.->|"log + linhas"| META
    GLD -.->|"log + linhas"| META
```

### Justificativa das Escolhas de Arquitetura e Ferramentas (Opção A)
- **Arquitetura Medallion (Raw → Bronze → Silver → Gold):** Garante imutabilidade do dado original na `Raw`, rastreabilidade na `Bronze`, qualidade/deduplicação na `Silver` e modelagem analítica orientada às perguntas na `Gold`.
- **Supabase Híbrido (Storage + PostgreSQL) dentro do Free Tier:**
  - Os arquivos brutos (`243,6 MB` locais; `130,1 MB` no Storage com compactação `gzip` sem perdas para os 2 arquivos >45 MB devido ao limite de `50 MB`/objeto do plano gratuito) + Bronze em Parquet comprimido (`31,9 MB`) somam **`162,02 MB` no Supabase Storage** (limite de `1 GB`).
  - As camadas tratadas/prontas (`silver`, `gold`) e a tabela de controle (`metadata.etl_loads`) estão no **Supabase PostgreSQL**, totalizando **`335 MB`** (limite de `500 MB`), carregadas via streaming `COPY` (`psycopg`).
- **Python + Pandas + PyArrow + DuckDB:**
  - `gdown` automatiza a coleta no Google Drive.
  - `DuckDB` executa as transformações SQL e o cruzamento temporal por faixa de quilometragem (`a.km BETWEEN s.km_inicial AND s.km_final`, com >99,5% de cobertura em todos os anos) localmente em segundos, além de funcionar como motor SQL local caso as credenciais do Supabase não estejam preenchidas.

---

## 4. Estrutura do Projeto

```text
Projeto_Data_Lake/
├── .env.example                 # Modelo de variáveis de ambiente (Supabase e caminhos)
├── .gitignore                   # Ignora .env, .venv/, data/ e temporários
├── requirements.txt             # Dependências Python
├── README.md                    # Documentação principal
├── docs/
│   ├── arquitetura_datalake.png # Diagrama visual da arquitetura e fluxo de metadados
│   └── data_dictionary.md       # Dicionário de dados completo (Gold, Silver, Bronze, Metadata)
├── sql/
│   └── queries_gold.sql         # 5 consultas SQL respondendo às perguntas da equipe
└── src/
    ├── config.py                # Caminhos, IDs de origem e leitura do .env
    ├── storage.py               # Upload Supabase Storage + carga rápida COPY no PostgreSQL
    ├── metadata.py              # Controle de cargas em metadata.etl_loads
    ├── ingest.py                # Download bruto intacto -> data/raw/ e Storage
    ├── bronze.py                # Conversão literal para Parquet + colunas de rastreabilidade
    ├── silver.py                # Limpeza, tipagem, agregação de grão e deduplicação
    ├── gold.py                  # Cruzamento PRF × SNV e tabelas analíticas prontas
    ├── pipeline.py              # Orquestrador ponta a ponta (Raw -> Bronze -> Silver -> Gold)
    └── run_queries.py           # Executor das queries SQL (Supabase Postgres ou DuckDB)
```

---

## 5. Como Rodar o Projeto

### 5.1 Pré-requisitos e Instalação
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 5.2 Configuração do Supabase (`.env`)
Copie o arquivo modelo e preencha suas credenciais (nunca versione o `.env`):
```powershell
Copy-Item .env.example .env
```
No `.env`:
- **`SUPABASE_DB_URL`**: URI do *Session Pooler* no painel do Supabase (*Connect → Session Pooler*), ex.:
  `postgresql://postgres.<PROJECT_REF>:[SUA_SENHA]@aws-0-<REGIAO>.pooler.supabase.com:5432/postgres`
- **`SUPABASE_URL`** e **`SUPABASE_SERVICE_ROLE_KEY`**: necessários para subir `raw/` e `bronze/` para o bucket `datalake` no **Supabase Storage**.

> **Execução local sem credenciais:** se `SUPABASE_DB_URL` e `SUPABASE_URL` ficarem vazios, o pipeline funciona integralmente em modo local gravando as camadas em `data/` (Parquet + `data/datalake.duckdb`) e executando o SQL via DuckDB.

### 5.3 Execução do Pipeline Completo
```powershell
# Executa Ingestão (Raw) -> Bronze -> Silver -> Gold e atualiza metadata.etl_loads
python -m src.pipeline

# (Opcional) Forçar novo download dos arquivos brutos do Google Drive
python -m src.pipeline --force-ingest
```

Também é possível rodar etapas isoladas:
```powershell
python -m src.ingest
python -m src.bronze
python -m src.silver
python -m src.gold
```

### 5.4 Executar as Consultas SQL na Camada Gold
```powershell
# Usa Supabase PostgreSQL automaticamente se SUPABASE_DB_URL estiver no .env, ou DuckDB local
python -m src.run_queries

# Forçar motor específico:
python -m src.run_queries --target postgres
python -m src.run_queries --target duckdb
```

---

## 6. Referências Adicionais
- **Dicionário de Dados:** [docs/data_dictionary.md](docs/data_dictionary.md)
- **Consultas SQL:** [sql/queries_gold.sql](sql/queries_gold.sql)
- **Tabela de Controle de Metadados:** `metadata.etl_loads` (também exportada em `data/metadata/etl_loads.csv` e `data/metadata/etl_loads.parquet` após a execução).
