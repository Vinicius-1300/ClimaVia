# Dicionário de Dados do Data Lake

Este documento descreve todas as tabelas da camada **Gold (pronta)** — detalhando **o que cada linha representa** e o significado de cada coluna — bem como a estrutura das camadas **Silver**, **Bronze**, **Raw** e da tabela de controle **Metadata**.

---

## 1. Camada Gold (Pronta para Análise SQL)

### 1.1 `gold.fato_acidentes_infraestrutura`
- **Granularidade (o que cada linha representa):** **1 acidente único** registrado pela Polícia Rodoviária Federal (PRF) entre 2021 e 2025 (`342.670` linhas), já deduplicado entre os arquivos `datatran` e `acidentes` e enriquecido com os atributos do trecho rodoviário correspondente do **SNV/DNIT** vigente no mês do acidente.
- **Chave primária lógica:** `acidente_id`.

| Coluna | Tipo | Descrição |
| :--- | :--- | :--- |
| `acidente_id` | `BIGINT` | Identificador único do acidente na PRF. |
| `data_ocorrencia` | `DATE` | Data da ocorrência do acidente. |
| `ano` | `INTEGER` | Ano da ocorrência (`2021` a `2025`). |
| `mes` | `INTEGER` | Mês da ocorrência (`1` a `12`). |
| `dia_semana` | `VARCHAR` | Dia da semana por extenso em minúsculas. |
| `horario` | `VARCHAR` | Horário do acidente (`HH:MM:SS`). |
| `fase_dia` | `VARCHAR` | Fase do dia registrada pela PRF (`Pleno dia`, `Plena Noite`, `Amanhecer`, `Anoitecer`). |
| `periodo_dia` | `VARCHAR` | Classificação resumida do período (`Dia`, `Noite / Transição`, `Não Informado`). |
| `regiao` | `VARCHAR` | Macrorregião brasileira derivada da UF (`Norte`, `Nordeste`, `Centro-Oeste`, `Sudeste`, `Sul`). |
| `uf` | `VARCHAR` | Sigla da Unidade Federativa onde ocorreu o acidente. |
| `municipio` | `VARCHAR` | Nome do município em maiúsculas. |
| `br` | `INTEGER` | Número da rodovia federal (ex.: `10`, `116`, `316`). |
| `km` | `DOUBLE` | Quilômetro aproximado da ocorrência na rodovia. |
| `latitude` | `DOUBLE` | Latitude geográfica validada para o território brasileiro (`-35.0` a `6.0`). |
| `longitude` | `DOUBLE` | Longitude geográfica validada para o território brasileiro (`-75.0` a `-28.0`). |
| `uso_solo` | `VARCHAR` | Indicador PRF de perímetro urbano (`Sim`) ou rural (`Não`). |
| `causa_acidente` | `VARCHAR` | Causa provável principal do acidente segundo a PRF. |
| `tipo_acidente` | `VARCHAR` | Tipo/dinâmica principal da ocorrência (ex.: `Colisão frontal`, `Capotamento`, `Atropelamento`). |
| `classificacao_acidente` | `VARCHAR` | Classificação oficial PRF (`Com Vítimas Fatais`, `Com Vítimas Feridas`, `Sem Vítimas`, `Não Informado`). |
| `teve_obito` | `BOOLEAN` | `TRUE` quando `qtd_mortos > 0`; `FALSE` caso contrário. |
| `qtd_mortos` | `INTEGER` | Total de óbitos no acidente. |
| `qtd_feridos_graves` | `INTEGER` | Total de pessoas com ferimentos graves. |
| `qtd_feridos_leves` | `INTEGER` | Total de pessoas com ferimentos leves. |
| `qtd_feridos_total` | `INTEGER` | Total de pessoas feridas (`leves + graves`). |
| `qtd_ilesos` | `INTEGER` | Total de pessoas ilesas envolvidas no acidente. |
| `qtd_pessoas` | `INTEGER` | Quantidade total de pessoas envolvidas no acidente. |
| `qtd_veiculos` | `INTEGER` | Quantidade de veículos envolvidos no acidente. |
| `gravidade_acidente` | `VARCHAR` | Categoria derivada de gravidade (`Fatal`, `Com Feridos Graves`, `Com Feridos Leves`, `Sem Vítimas`). |
| `indice_severidade` | `INTEGER` | Pontuação ponderada de gravidade (`qtd_mortos * 10 + qtd_feridos_graves * 3 + qtd_feridos_leves`). |
| `tipo_pista_prf` | `VARCHAR` | Tipo de pista registrado pela PRF no local (`Simples`, `Dupla`, `Múltipla`). |
| `tracado_via` | `VARCHAR` | Traçado/geometria da via (`Reta`, `Curva`, `Cruzamento`, `Rotatória`, etc.). |
| `condicao_meteorologica` | `VARCHAR` | Condição climática no momento do acidente (`Céu Claro`, `Chuva`, `Nublado`, etc.). |
| `snv_encontrado` | `BOOLEAN` | `TRUE` quando houve cruzamento por `uf + br + km` na versão SNV vigente. |
| `versao_snv` | `INTEGER` | Versão temporal `YYYYMM` do SNV utilizada no cruzamento (última versão $\le$ mês do acidente). |
| `versao_snv_label` | `VARCHAR` | Identificador textual da versão SNV (ex.: `202410A`). |
| `codigo_snv` | `VARCHAR` | Código do segmento rodoviário no DNIT (ex.: `010BDF0010`). |
| `tipo_trecho_snv` | `VARCHAR` | Tipo de trecho no SNV (`Eixo Principal`, `Contorno`, `Acesso`, `Anel`, `Variante`, `Travessia Urbana`). |
| `superficie_federal_snv` | `VARCHAR` | Sigla federal de superfície do SNV: `DUP` (Duplicada), `PAV` (Pavimentada), `IMP` (Implantada), `LEN` (Leito Natural), `TRV` (Travessia), `PLA` (Planejada). |
| `superficie_snv` | `VARCHAR` | Resumo de superfície no SNV (`PAV` = Pavimentada, `N_PAV` = Não Pavimentada, `PLA` = Planejada). |
| `em_obras_snv` | `BOOLEAN` | `TRUE` quando há código de obra ativo no trecho do SNV. |
| `codigo_obras_snv` | `VARCHAR` | Sigla da obra no SNV (`EOD` = Em Obras de Duplicação, `EOP` = Pavimentação, `EOI` = Implantação). |
| `jurisdicao_snv` | `VARCHAR` | Jurisdição administrativa da via (`Federal`, `Estadual`, `Municipal`, `Distrital`). |
| `administracao_snv` | `VARCHAR` | Responsável pela gestão (`Federal`, `Concessão Federal`, `Estadual`, `Convênio`, etc.). |
| `em_concessao_snv` | `BOOLEAN` | `TRUE` quando `administracao_snv` indica concessão rodoviária. |
| `categoria_infraestrutura` | `VARCHAR` | Classificação combinada PRF+SNV (`1 - Não Pavimentada / Implantação (SNV)`, `2 - Pista Simples`, `3 - Pista Dupla`, `4 - Pista Múltipla`, `9 - Não Informado`). |
| `nivel_infraestrutura_num` | `INTEGER` | Escala ordinal numérica de infraestrutura (`1` = menor infraestrutura até `4` = maior). |
| `pista_menor_infraestrutura` | `BOOLEAN` | `TRUE` quando o acidente ocorreu em `Pista Simples` ou em trecho não pavimentado/em implantação no SNV. |
| `arquivo_origem` | `VARCHAR` | Nome do arquivo CSV bruto da PRF que originou o registro. |
| `data_carga_gold` | `TIMESTAMPTZ` | Data e hora (UTC) de geração da linha na camada Gold. |

---

### 1.2 `gold.resumo_localidade_fatalidade`
- **Granularidade (o que cada linha representa):** **1 Unidade Federativa (`uf`)** do Brasil (`27` linhas), consolidando os indicadores de acidentes/fatalidade (2021–2025) e a extensão oficial da malha federal do Eixo Principal na versão mais recente do SNV (`202511A`).
- **Chave primária lógica:** `uf`.

| Coluna | Tipo | Descrição |
| :--- | :--- | :--- |
| `regiao` | `VARCHAR` | Macrorregião brasileira da UF. |
| `uf` | `VARCHAR` | Sigla da Unidade Federativa. |
| `total_acidentes` | `BIGINT` | Total de acidentes únicos registrados na UF (2021–2025). |
| `acidentes_fatais` | `BIGINT` | Quantidade de acidentes com ao menos 1 óbito. |
| `total_mortos` | `BIGINT` | Total acumulado de vítimas fatais na UF. |
| `total_feridos_graves` | `BIGINT` | Total de feridos graves na UF. |
| `total_feridos` | `BIGINT` | Total de feridos (leves + graves) na UF. |
| `taxa_fatalidade_pct` | `DOUBLE` | Percentual de acidentes que resultaram em óbito (`acidentes_fatais / total_acidentes * 100`). |
| `mortos_por_100_acidentes` | `DOUBLE` | Razão de óbitos por 100 ocorrências (`total_mortos / total_acidentes * 100`). |
| `acidentes_pista_simples` | `BIGINT` | Contagem de acidentes em pista simples (PRF). |
| `acidentes_pista_dupla` | `BIGINT` | Contagem de acidentes em pista dupla (PRF). |
| `acidentes_pista_multipla` | `BIGINT` | Contagem de acidentes em pista múltipla (PRF). |
| `acidentes_menor_infra` | `BIGINT` | Contagem de acidentes em pista de menor infraestrutura (`pista_menor_infraestrutura = TRUE`). |
| `pct_acidentes_menor_infra` | `DOUBLE` | Percentual dos acidentes da UF ocorridos em pista de menor infraestrutura. |
| `extensao_total_snv_km` | `DOUBLE` | Extensão total do Eixo Principal federal na UF segundo o SNV mais recente (km). |
| `extensao_duplicada_snv_km` | `DOUBLE` | Extensão com superfície `DUP` na UF segundo o SNV (km). |
| `extensao_simples_pav_snv_km` | `DOUBLE` | Extensão com superfície `PAV` (pista simples pavimentada) na UF (km). |
| `extensao_nao_pav_snv_km` | `DOUBLE` | Extensão não pavimentada / implantação / planejada no SNV (km). |
| `pct_malha_duplicada_snv` | `DOUBLE` | Percentual da extensão da malha federal na UF que é duplicada (`DUP`). |
| `pct_malha_menor_infra_snv` | `DOUBLE` | Percentual da extensão da malha federal na UF que não é duplicada (`PAV simples + não pavimentada`). |
| `data_carga_gold` | `TIMESTAMPTZ` | Data e hora (UTC) de geração da linha na camada Gold. |

---

### 1.3 `gold.resumo_rodovia_uf`
- **Granularidade (o que cada linha representa):** **1 rodovia federal dentro de uma UF (`br + uf`)** (ex.: `BR-316/MA`, `BR-101/SC`; `277` linhas), consolidando volume, letalidade, proporção de concessão e extensão/infraestrutura no SNV mais recente.
- **Chave primária lógica:** `(uf, br)`.

| Coluna | Tipo | Descrição |
| :--- | :--- | :--- |
| `regiao` | `VARCHAR` | Macrorregião brasileira da UF. |
| `uf` | `VARCHAR` | Sigla da Unidade Federativa. |
| `br` | `INTEGER` | Número da rodovia federal. |
| `rodovia_uf` | `VARCHAR` | Identificador formatado `BR-XXX/UF` (ex.: `BR-316/MA`). |
| `total_acidentes` | `BIGINT` | Total de acidentes únicos registrados na rodovia dentro da UF. |
| `acidentes_fatais` | `BIGINT` | Acidentes com ao menos 1 óbito nessa `BR/UF`. |
| `total_mortos` | `BIGINT` | Total de mortos nessa `BR/UF`. |
| `total_feridos_graves` | `BIGINT` | Total de feridos graves nessa `BR/UF`. |
| `taxa_fatalidade_pct` | `DOUBLE` | Percentual de acidentes fatais na `BR/UF`. |
| `mortos_por_100_acidentes` | `DOUBLE` | Razão de óbitos por 100 acidentes na `BR/UF`. |
| `acidentes_menor_infra` | `BIGINT` | Total de acidentes em pista de menor infraestrutura nessa `BR/UF`. |
| `pct_acidentes_menor_infra` | `DOUBLE` | Percentual dos acidentes dessa `BR/UF` em pista de menor infraestrutura. |
| `pct_acidentes_concessao` | `DOUBLE` | Percentual dos acidentes dessa `BR/UF` em trechos sob concessão segundo o SNV. |
| `extensao_total_snv_km` | `DOUBLE` | Extensão total do Eixo Principal dessa `BR/UF` no SNV mais recente (km). |
| `extensao_duplicada_snv_km` | `DOUBLE` | Extensão duplicada (`DUP`) dessa `BR/UF` no SNV (km). |
| `pct_malha_duplicada_snv` | `DOUBLE` | Percentual duplicado da `BR/UF` no SNV. |
| `pct_malha_menor_infra_snv` | `DOUBLE` | Percentual não duplicado (`PAV simples + não pavimentada`) da `BR/UF` no SNV. |
| `data_carga_gold` | `TIMESTAMPTZ` | Data e hora (UTC) de geração da linha na camada Gold. |

---

## 2. Demais Camadas e Metadados (Recomendado)

### 2.1 Camada Raw (`data/raw/` e bucket `datalake/raw/`)
- `raw/prf/`: 5 CSVs originais da PRF (`datatran2021.csv`, `acidentes2022.csv`, `datatran2023.csv`, `datatran2024.csv`, `acidentes2025.csv`) mantidos bit a bit sem alterações localmente. No bucket `datalake` do Supabase Storage, `acidentes2022.csv` e `acidentes2025.csv` são armazenados como `.csv.gz` (compactação `gzip` sem perdas) para respeitar o limite de `50 MB`/arquivo do plano gratuito, preservando o `sha256` do arquivo original em `metadata.etl_loads`.
- `raw/snv/`: 26 planilhas originais do DNIT/SNV (`SNV_202001A.xls` a `SNV_202511A.xls`) mantidas sem alterações.

### 2.2 Camada Bronze (`data/bronze/` e bucket `datalake/bronze/`)
- Parquets comprimidos em `snappy` com **todos os campos originais mantidos como texto puro (`VARCHAR`)**, sem alteração de valores ou tipos, acrescidos das 4 colunas de rastreabilidade:
  - `_source_file` (nome do arquivo de origem)
  - `_source_system` (`PRF` ou `DNIT_SNV`)
  - `_ingested_at` (timestamp UTC da carga Bronze)
  - `_run_id` (identificador da execução do pipeline)

### 2.3 Camada Silver (`silver.acidentes` e `silver.snv_trechos` no Postgres / DuckDB / Parquet)
- **`silver.acidentes`** (`342.670` linhas): 1 linha por acidente único (`acidente_id`). Padroniza colunas em `snake_case`, converte datas/horários e decimais com vírgula (`,` → `.`), valida faixas geográficas e **agrega os arquivos `acidentes2022.csv` e `acidentes2025.csv` (granularidade de pessoa/veículo)** para o nível de ocorrência antes de unir com `datatran2021/2023/2024.csv`, eliminando duplicatas por `acidente_id`.
- **`silver.snv_trechos`** (`193.474` linhas): 1 linha por segmento e versão do SNV (`(versao_snv, codigo_snv, tipo_trecho, km_inicial, km_final)`). Unifica as variações de cabeçalho das 26 planilhas (`UF `, `OBRAS`/`Obras`, presença opcional de `Desc Coinc`), converte KMs/extensões para numérico e remove duplicatas.

### 2.4 Tabela de Controle de Metadados (`metadata.etl_loads`)
Registra todas as cargas das etapas `raw`, `bronze`, `silver` e `gold` com as colunas: `load_id`, `run_id`, `fonte`, `camada`, `tabela_destino`, `arquivo_origem`, `tamanho_bytes`, `sha256`, `data_hora_inicio`, `data_hora_fim`, `duracao_segundos`, `num_linhas_lidas`, `num_linhas_gravadas`, `status` e `mensagem`.
