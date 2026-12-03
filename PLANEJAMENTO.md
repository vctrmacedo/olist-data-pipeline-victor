# Projeto de portfólio: pipeline de dados de e-commerce (Olist) com PySpark

> Documento de planejamento. Atualize os checkboxes conforme o projeto avança.

## 1. Objetivo

Construir um pipeline de dados completo, do jeito que se faz em empresa, usando os dados de um e-commerce brasileiro (Olist):

1. **Servir** os dados da Olist por uma **API própria** (FastAPI), simulando o sistema de vendas da empresa.
2. **Coletar** os dados da API com um script Python.
3. **Guardar** os dados brutos num banco **Postgres**, junto com a configuração do pipeline (um texto YAML guardado numa tabela).
4. **Transformar** com **PySpark** rodando no **Kubernetes** (kind), lendo a configuração do banco.
5. **Salvar** cada camada (Bronze, Silver e Gold) no **MinIO**, o data lake.
6. **Disponibilizar** a Gold para um **BI** (Metabase), copiando-a para o Postgres.
7. **Documentar** tudo no GitHub.

Projeto individual: todas as partes ficam com você.

**Requisito:** o projeto deve ser *plug and play*. Quem clonar o repositório em outra máquina precisa conseguir instalar e rodar com o mínimo de passos.

### Perguntas de negócio

| Área | Perguntas |
|---|---|
| **Vendas** | Como evoluíram o faturamento e o número de pedidos mês a mês? Qual foi o efeito da Black Friday de 2017? Quais categorias e estados vendem mais? Qual é o ticket médio? |
| **Logística** | Qual é o prazo real de entrega versus o prometido, por estado? Qual é o percentual de atrasos por estado e por vendedor? Quanto o frete pesa no pedido? |
| **Clientes** | Qual é a nota média por categoria e por vendedor? **Atraso derruba a nota?** |
| **Pagamentos** | Qual é a participação de cartão, boleto, débito e voucher? Quantas parcelas em média, por faixa de valor? |
| **Vendedores** | Ranking de vendedores. Curva ABC: poucos vendedores concentram a maior parte da receita? |

---

## 2. Fonte de dados

### 2.1 O conjunto de dados: Olist

| Item | Detalhe |
|---|---|
| O que é | Dados reais e anonimizados de um marketplace brasileiro |
| Onde baixar | https://www.kaggle.com/olistbr/brazilian-ecommerce (precisa de conta gratuita no Kaggle) |
| Período | ~100 mil pedidos, de set/2016 a out/2018 |
| Formato | 9 arquivos CSV relacionados |
| Licença | CC BY-NC-SA 4.0 (uso não comercial). **Citar a Olist no README** |

| Arquivo | Linhas (aprox.) | Conteúdo |
|---|---|---|
| `olist_orders_dataset.csv` | 99 mil | **Pedidos**: status e as datas de cada etapa (compra, aprovação, envio, entrega, prazo prometido) |
| `olist_order_items_dataset.csv` | 112 mil | **Itens**: produto, vendedor, preço e frete |
| `olist_order_payments_dataset.csv` | 104 mil | **Pagamentos**: forma, parcelas e valor |
| `olist_order_reviews_dataset.csv` | 99 mil | **Avaliações**: nota de 1 a 5 e comentário |
| `olist_customers_dataset.csv` | 99 mil | **Clientes**: cidade, estado e prefixo do CEP |
| `olist_sellers_dataset.csv` | 3 mil | **Vendedores**: cidade e estado |
| `olist_products_dataset.csv` | 33 mil | **Produtos**: categoria, peso, medidas e fotos |
| `olist_geolocation_dataset.csv` | 1 milhão | **Geolocalização**: prefixo do CEP com latitude e longitude (para mapas) |
| `product_category_name_translation.csv` | 71 | **Categorias**: nome em português e em inglês |

**Relacionamento entre as tabelas:**

```
clientes ──< pedidos >── pagamentos
               │  └──── avaliações
               │
             itens >── produtos >── categorias
               └────── vendedores
```

### 2.2 A API própria (FastAPI)

Como a Olist vem em CSV, você cria uma API que carrega esses arquivos e os entrega como um sistema de vendas faria.

| Endpoint | Retorna | Filtros |
|---|---|---|
| `GET /pedidos` | Pedidos | `data_inicio`, `data_fim`, `pagina`, `tamanho` |
| `GET /itens` | Itens de pedido | `data_inicio`, `data_fim`, `pagina`, `tamanho` |
| `GET /pagamentos` | Pagamentos | `data_inicio`, `data_fim`, `pagina`, `tamanho` |
| `GET /avaliacoes` | Avaliações | `data_inicio`, `data_fim`, `pagina`, `tamanho` |
| `GET /clientes` | Clientes | `pagina`, `tamanho` |
| `GET /vendedores` | Vendedores | `pagina`, `tamanho` |
| `GET /produtos` | Produtos | `pagina`, `tamanho` |
| `GET /categorias` | Tradução de categorias | — |
| `GET /geolocalizacao` | CEPs e coordenadas | `pagina`, `tamanho` |
| `GET /docs` | **Documentação automática (Swagger)** | — |

Formato da resposta (igual para todos os endpoints):

```json
{
  "pagina": 1,
  "tamanho": 1000,
  "total": 99441,
  "dados": [ { "order_id": "e481f51c...", "order_status": "delivered", "...": "..." } ]
}
```

**Detalhes de implementação:**
- Os CSVs são carregados na memória (pandas) uma única vez, quando a API sobe.
- Todas as colunas são lidas como texto (`dtype=str`), para não perder o zero à esquerda do CEP. Vazios viram `None` no JSON.
- Os dados são ordenados pela chave, para a paginação ser estável.
- O filtro `data_inicio` / `data_fim` permite coletar **dia a dia**, simulando uma carga incremental. Em itens, pagamentos e avaliações, ele usa a data de compra do pedido.
- A API roda no cluster kind, como um Deployment, lendo os CSVs de uma pasta montada no cluster.
- Os CSVs **vão para o repositório** (`api/dados/`, marcados `-text` no `.gitattributes`), com crédito à Olist e sob a mesma licença (CC BY-NC-SA 4.0). Quem clona já tem os dados.

---

## 3. Arquitetura

```mermaid
flowchart LR
    subgraph kind [Cluster kind]
        A[API Olist<br/>FastAPI] -->|Job de coleta| B[(Postgres<br/>dados brutos)]
        C[(Postgres<br/>config_pipeline<br/>texto YAML)] --> D
        B --> D[PySpark<br/>Spark Operator]
        S[Secret<br/>usuário e senha] --> D
        D --> E[MinIO<br/>bronze / silver / gold]
        D -->|cópia da Gold| G[(Postgres<br/>schema gold)]
        G --> F[Metabase / BI]
    end
```

| Peça | Função |
|---|---|
| API Olist (FastAPI) | Simula o sistema de vendas da empresa, entregando os dados em páginas |
| Script de coleta (Python) | Chama a API e grava no Postgres |
| Postgres | Guarda os dados brutos, a configuração (YAML) e uma cópia da Gold para o BI |
| PySpark | **Faz** o trabalho: lê, limpa, junta e agrega |
| Kubernetes (k8s) | Roda **todos** os serviços e jobs do projeto |
| kind | Cria o cluster Kubernetes local, dentro do Docker |
| Helm | Instala os serviços de terceiros (Postgres, MinIO, Metabase e Spark Operator) |
| Kustomize | Organiza os manifestos dos componentes próprios (API, coleta e jobs) |
| Spark Operator | Executa cada job PySpark declarado em um YAML (`SparkApplication`) |
| Secret (k8s) | Guarda usuário e senha, fora do código |
| MinIO | **Guarda** os arquivos de cada camada (Bronze, Silver e Gold). Não transforma nada |
| Metabase | Ferramenta de BI gratuita que lê a Gold no Postgres e monta os painéis |

**Por que copiar a Gold para o Postgres?** A maioria das ferramentas de BI não lê Parquet direto do MinIO. No Postgres, qualquer BI se conecta (Metabase, Superset, Power BI).

### Ambiente

Há **um único ambiente: o cluster kind**, sem Docker Compose. Assim não existe diferença entre o que se desenvolve e o que se entrega.

- **Um único comando** cria o cluster e sobe tudo. Pode ser repetido sem quebrar o que já existe.
- **Pré-requisitos:** Docker (Docker Desktop no Windows), kind, kubectl e Helm. A memória do Docker fica dinâmica, sem reserva fixa (hoje o Docker enxerga cerca de 5,7 GB numa máquina de 12 GB). A memória dos pods é **adaptativa**: cada serviço pede pouco (`requests`, o que o cluster reserva) e pode crescer até um teto maior (`limits`), em vez de reservar o máximo. A API pede 512 MiB e chega a 1 GiB (medido: cerca de 520 MiB em uso, com os CSVs carregados). Os executores do Spark seguem o mesmo padrão. Rever os valores na prática.
- **Versões fixadas:** imagem do cluster, charts, imagens e bibliotecas.
- **Segredos** gerados na subida. Nenhuma senha vai para o GitHub.
- **Testes** das transformações com pytest e Spark local, sem precisar do cluster.
- **CI:** o GitHub Actions sobe um kind e roda o pipeline com uma amostra dos dados.
- Apagar o cluster apaga os dados. O pipeline precisa conseguir recriar tudo do zero.

**Ordem de construção:** cluster com Postgres e MinIO → API e coleta → Spark Operator e camadas, com testes → Metabase → CI.

---

## 4. Modelo de dados

### 4.1 Postgres: configuração do pipeline (YAML dentro do banco)

Em vez de um arquivo `config.yaml` solto, o **texto do YAML fica guardado numa coluna** do banco. Uma linha por pipeline.

```sql
CREATE TABLE config_pipeline (
    pipeline      VARCHAR(100) PRIMARY KEY,
    config_yaml   TEXT NOT NULL,
    atualizado_em TIMESTAMP DEFAULT NOW()
);

INSERT INTO config_pipeline (pipeline, config_yaml) VALUES ('olist', '
origem:
  schema: raw
  tabelas: [pedidos, itens, pagamentos, avaliacoes, clientes, vendedores, produtos, categorias, geolocalizacao]
periodo:
  data_inicio: 2017-01-01
  data_fim: 2018-08-31
destino:
  bucket: datalake
  schema_gold_postgres: gold
qualidade:
  nota_minima: 1
  nota_maxima: 5
');
```

O PySpark lê essa linha no início do job e transforma o texto em dicionário Python:

```python
import yaml

linha = (spark.read.format("jdbc")
         .option("url", URL_POSTGRES)
         .option("query", "SELECT config_yaml FROM config_pipeline WHERE pipeline = 'olist'")
         .option("user", USUARIO).option("password", SENHA)
         .load()
         .first())

config = yaml.safe_load(linha["config_yaml"])
tabelas = config["origem"]["tabelas"]
```

**Vantagens:** não precisa levar arquivo para dentro do Kubernetes, e para mudar um parâmetro basta um `UPDATE` no banco.

### 4.2 Postgres: dados brutos (schema `raw`)

Regra da camada bruta: **guardar como veio**. Todas as colunas são `TEXT`, com os nomes originais em inglês. A conversão de tipos acontece na Silver.

Exemplo (pedidos):

```sql
CREATE SCHEMA raw;

CREATE TABLE raw.pedidos (
    raw_id                          BIGINT GENERATED ALWAYS AS IDENTITY,
    order_id                        TEXT PRIMARY KEY,
    customer_id                     TEXT,
    order_status                    TEXT,
    order_purchase_timestamp        TEXT,
    order_approved_at               TEXT,
    order_delivered_carrier_date    TEXT,
    order_delivered_customer_date   TEXT,
    order_estimated_delivery_date   TEXT,
    row_hash                        TEXT,
    coletado_em                     TIMESTAMP DEFAULT NOW()
);
```

As outras tabelas seguem o mesmo padrão:

| Tabela | Colunas |
|---|---|
| `raw.itens` | order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value |
| `raw.pagamentos` | order_id, payment_sequential, payment_type, payment_installments, payment_value |
| `raw.avaliacoes` | review_id, order_id, review_score, review_comment_title, review_comment_message, review_creation_date, review_answer_timestamp |
| `raw.clientes` | customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state |
| `raw.vendedores` | seller_id, seller_zip_code_prefix, seller_city, seller_state |
| `raw.produtos` | product_id, product_category_name, product_name_lenght, product_description_lenght, product_photos_qty, product_weight_g, product_length_cm, product_height_cm, product_width_cm |
| `raw.categorias` | product_category_name, product_category_name_english |
| `raw.geolocalizacao` | geolocation_zip_code_prefix, geolocation_lat, geolocation_lng, geolocation_city, geolocation_state |

Todas recebem também as colunas `raw_id`, `row_hash` e `coletado_em`.

#### Carga idempotente (rodar de novo não duplica)

1. `COPY` das linhas para uma tabela temporária.
2. `INSERT ... ON CONFLICT DO UPDATE` pela chave natural, atualizando só quando o `row_hash` mudar.
3. Registro na tabela `controle_coleta`: tabela, data, linhas e status.
4. O `raw_id` numérico permite ao Spark ler em paralelo.

| Tabela | Chave natural (confirmar na exploração) |
|---|---|
| `raw.pedidos` | order_id |
| `raw.itens` | order_id + order_item_id |
| `raw.pagamentos` | order_id + payment_sequential |
| `raw.avaliacoes` | review_id + order_id |
| `raw.clientes` | customer_id |
| `raw.vendedores` | seller_id |
| `raw.produtos` | product_id |
| `raw.categorias` | product_category_name |
| `raw.geolocalizacao` | Não tem: apagar e recarregar |

### 4.3 Problemas conhecidos para tratar na Silver

Bom material para mostrar no portfólio. **Confirme cada um na exploração dos dados.**

- **Nomes com erro de digitação:** `product_name_lenght` e `product_description_lenght` (renomear).
- **Avaliações duplicadas:** o mesmo `review_id` aparece em mais de um pedido.
- **Geolocalização repetida:** vários registros por CEP e nomes de cidade escritos de formas diferentes (com e sem acento, por exemplo).
- **Produtos sem categoria:** categoria nula em parte dos produtos (usar "sem_categoria").
- **Datas faltando:** pedidos sem data de entrega (cancelados, extraviados ou com status inconsistente).
- **Cliente duplicado:** `customer_id` muda a cada pedido. O cliente real é o `customer_unique_id`.

#### Confirmado na exploração (`notebooks/01_exploracao.ipynb`)

| Tema | Resultado |
|---|---|
| Colunas | Todas as tabelas batem com o MD, na mesma ordem |
| Chaves naturais | Valem para as 8 tabelas com chave. A `geolocalizacao` não tem chave (999 mil das 1 milhão de linhas repetem o CEP) |
| Avaliações | 789 `review_id` aparecem em mais de um pedido (1.603 linhas); 547 pedidos têm 2 ou 3 avaliações, sem empate na data de resposta; 768 pedidos não têm avaliação |
| Pedidos sem itens | 775: 603 `unavailable`, 164 `canceled` e 8 em outros status. Todos têm pagamento. O único pedido do conjunto sem pagamento é um `delivered` que tem itens |
| Valor pago x itens + frete | Bate (±R$ 0,01) em 99,7% dos pedidos; vale como fonte do valor para pedidos sem itens |
| Datas | 1.359 pedidos postados antes da aprovação, 23 entregues antes de postados, 8 `delivered` sem data de entrega e 6 com data de entrega e status diferente de `delivered`. Nenhuma data é inválida |
| Vários vendedores ou categorias | 1.278 pedidos com mais de um vendedor e 727 com mais de uma categoria |
| Produtos | 610 sem categoria (1.603 itens vendidos) e 2 categorias sem tradução (`pc_gamer`, `portateis_cozinha_e_preparadores_de_alimentos`) |
| CEP | 24% dos CEPs de clientes começam com 0, então o texto é obrigatório |
| Geolocalização | 262 mil linhas 100% repetidas, 2.037 cidades com grafia variável, 42 coordenadas fora do Brasil e 157 CEPs de clientes sem geolocalização |
| Período | De 2016-09 a 2018-10. Em 2016 há só 3 meses com pedidos (set e dez quase vazios, out com 324) e nenhum em novembro; 2018-09 e 2018-10 somam só 20 pedidos. O pico é a Black Friday (2017-11-24, 1.176 pedidos). O `periodo` do YAML (`data_inicio: 2017-01-01` e `data_fim: 2018-08-31`) descarta o ruído de 2016 e os 20 pedidos de 2018-09 e 2018-10 |
| Memória da API | Os CSVs carregados como texto ocupam cerca de 300 MB no processo (o `memory_usage` do pandas mostra 535 MB porque conta cada texto repetido várias vezes). O container da API usa cerca de 520 MiB medidos. Ver a decisão de memória adaptativa na seção 3 |

**Decisões tomadas a partir da exploração:**

- **Geolocalização:** a Silver gera **uma linha por CEP**. Descartam-se as coordenadas fora do Brasil (latitude entre -34 e 6 e longitude entre -74 e -34); depois, `lat` e `lng` são a **mediana** do CEP, que resiste a pontos fora do lugar. Cidade e estado são a **grafia mais frequente** do CEP, comparada sem acento nem caixa, e a cidade é gravada também normalizada (`cidade_norm`) para cruzar com outras tabelas. CEP sem nenhuma coordenada válida fica sem `lat` e `lng`, mas permanece na tabela.
- **Datas incoerentes:** não se descarta nada. A Silver marca o pedido com `data_incoerente` (sim/não) e `motivo_data` (por exemplo, "postado antes da aprovação" ou "entregue antes de postado"). A conferência de qualidade apenas **conta e reporta** os marcados.
- **Memória:** adaptativa (ver seção 3).

### 4.4 MinIO: camadas

| Camada | Caminho | Conteúdo |
|---|---|---|
| Bronze | `datalake/bronze/<tabela>/` | Cópia de cada tabela `raw` em Parquet, com `_ingestao_ts` |
| Silver | `datalake/silver/pedidos/` | Um pedido por linha, já com tipos corretos e: estado do cliente, quantidade de itens, vendedores e categorias (para marcar os pedidos com mais de um), valor dos itens, frete total, valor pago, `valor_total` e sua `origem_valor` (itens ou pagamento), forma de pagamento principal, nota da avaliação, dias de entrega, dias de atraso, `atrasado` (sim/não), `data_incoerente` (sim/não) e `motivo_data`. Particionado por ano e mês |
| Silver | `datalake/silver/itens/` | Um item por linha, com categoria (pt/en), vendedor e estado do vendedor |
| Silver | `datalake/silver/pagamentos/` | Um pagamento por linha (pedido + sequência), com forma, parcelas e valor |
| Silver | `datalake/silver/avaliacoes/` | Todas as avaliações (nada se perde), com `eh_ultima_do_pedido` e `conta_na_media`: **a nota que entra nas médias é a `conta_na_media`** (a mais recente de cada pedido, contada uma só vez quando o mesmo `review_id` aparece em vários pedidos) |
| Silver | `datalake/silver/clientes/`, `vendedores/`, `produtos/` | Dimensões limpas e sem duplicatas |
| Silver | `datalake/silver/geolocalizacao/` | Um CEP por linha: mediana de `lat`/`lng` (sem coordenadas fora do Brasil), cidade e estado mais frequentes e `cidade_norm` |
| Gold | `datalake/gold/vendas_diaria/` | Faturamento e pedidos por dia (para ver a Black Friday de 24/11/2017) |
| Gold | `datalake/gold/fato_itens/` | Tabela fato: um item por linha, com pedido, data, estado, categoria, vendedor, preço e frete |
| Gold | `datalake/gold/vendas_mensal/` | Faturamento, pedidos e ticket médio por mês e estado |
| Gold | `datalake/gold/vendas_categoria/` | Faturamento, pedidos e ticket médio por mês e categoria |
| Gold | `datalake/gold/perdas/` | Receita perdida por mês, estado do cliente e motivo (cancelamento ou indisponibilidade) |
| Gold | `datalake/gold/logistica_vendedor/` | % de atraso e prazo de postagem por vendedor e mês |
| Gold | `datalake/gold/logistica_estado/` | Prazo real vs prometido, % de atraso e peso do frete, por estado e mês |
| Gold | `datalake/gold/satisfacao/` | Nota média por categoria, vendedor e faixa de atraso |
| Gold | `datalake/gold/pagamentos/` | Participação por forma de pagamento e média de parcelas por faixa de valor |
| Gold | `datalake/gold/ranking_vendedores/` | Ranking e curva ABC de vendedores (window function) |

> Lembrete: o MinIO só **armazena**. Quem cria cada camada é o PySpark.

**Grão (o que uma linha representa):** a contagem de pedidos e o ticket médio não podem ser somados entre categorias, pois um pedido pode ter várias. Para recortes livres, o BI usa a `fato_itens` e conta pedidos distintos.

**Período:** Bronze e Silver guardam tudo. O filtro de período do YAML é aplicado **só na Gold**, por uma única função, usada também na conferência de qualidade.

### 4.5 Postgres: schema `gold` (para o BI)

As mesmas tabelas Gold do MinIO são gravadas também em `gold.fato_itens`, `gold.vendas_diaria`, `gold.vendas_mensal`, `gold.vendas_categoria`, `gold.perdas`, `gold.logistica_estado`, `gold.logistica_vendedor`, `gold.satisfacao`, `gold.pagamentos` e `gold.ranking_vendedores`. O Metabase se conecta aqui.

### 4.6 Painel no Metabase

| Aba | Gráficos |
|---|---|
| **Vendas** | Faturamento por mês (linha), faturamento por dia na Black Friday (linha), top 10 categorias (barras), faturamento por estado (mapa), ticket médio (número), frete total (número), receita perdida por motivo (barras) |
| **Logística** | Prazo real vs prometido por estado (barras), % de atraso por mês (linha), vendedores com mais atraso (barras) |
| **Clientes** | Nota média com e sem atraso (barras), nota por categoria (barras) |
| **Pagamentos** | Participação por forma de pagamento (barras), parcelas por faixa de valor (barras) |
| **Vendedores** | Ranking de vendedores (tabela), curva ABC (barras + linha acumulada) |

O mapa por estado usa um **GeoJSON** do Brasil com a sigla de cada UF, para cruzar com `customer_state`. A conexão e os painéis são recriados por script e o mapa é cadastrado pelo Helm (ver Fase 8, porque a API do Metabase recusa endereços internos).

### 4.7 Regras de negócio: faturamento

| Medida | Definição |
|---|---|
| Faturamento sem frete | Soma de `price` dos itens |
| Frete total | Soma de `freight_value` dos itens |
| Faturamento com frete | Faturamento sem frete + frete total |
| Perda por cancelamento | Valor dos pedidos cancelados (receita que deixou de entrar) |
| Perda por indisponibilidade | Valor dos pedidos indisponíveis. Detalhar a causa se houver; senão, registrar como "indisponível" |

Atenção na exploração: o conjunto não tem coluna com o motivo do cancelamento ou da indisponibilidade, e parte desses pedidos pode não ter itens.

### 4.8 Regras de negócio: avaliações

- Pedido com várias avaliações: vale a mais recente (`review_answer_timestamp`).
- Mesmo `review_id` em vários pedidos: conta **uma vez** nas médias.
- Pedido com vários vendedores ou categorias: a nota conta uma vez para cada um (não uma por item), e o pedido fica marcado.

---

## 5. Estrutura de pastas do repositório

```
pipeline-olist/
├── README.md                 # explicação do projeto (vitrine do portfólio)
├── PLANEJAMENTO.md           # este arquivo
├── .gitignore                # inclui api/dados/*.csv
├── requirements-dev.txt      # testes e exploração
├── kind-config.yaml          # definição do cluster
├── scripts/
│   ├── subir.ps1 / subir.sh          # verifica pré-requisitos e sobe tudo
│   └── derrubar.ps1 / derrubar.sh    # apaga o cluster
├── helm/                     # values.yaml de cada serviço de terceiros
├── k8s/
│   ├── base/                 # API, coleta, init do banco e SparkApplications
│   └── overlays/             # ajustes por ambiente: local e ci
├── api/
│   ├── main.py               # FastAPI com os endpoints
│   ├── Dockerfile
│   ├── requirements.txt
│   └── dados/                # CSVs da Olist (fora do Git)
├── sql/
│   ├── 01_config_pipeline.sql
│   ├── 02_schema_raw.sql
│   └── 03_schema_gold.sql
├── coleta/
│   ├── coletar.py            # percorre os endpoints e grava no schema raw
│   ├── Dockerfile
│   └── requirements.txt
├── spark/
│   ├── config.py             # lê o YAML da config_pipeline e as variáveis do Secret
│   ├── bronze.py
│   ├── silver.py
│   ├── gold.py
│   ├── qualidade.py          # verificações entre camadas
│   ├── Dockerfile
│   └── requirements.txt
├── tests/                    # pytest e amostra pequena de dados
└── notebooks/
    └── 01_exploracao.ipynb   # primeira olhada nos dados
```

---

## 6. Fases e tarefas

### Fase 0: Preparação
- [x] Criar o repositório no GitHub
- [x] Instalar Docker Desktop, kind, kubectl, Helm, Python 3.11+, VS Code e DBeaver
- [x] Definir a memória do Docker (decisão: dinâmica)
- [x] Criar conta no Kaggle e baixar o conjunto da Olist para `api/dados/`
- [x] Explorar os CSVs num notebook: tamanho, colunas, nulos e duplicatas (`notebooks/01_exploracao.ipynb`)

### Fase 1: Infraestrutura (cluster kind)
- [x] `kind-config.yaml` com a versão do cluster fixada, as portas expostas e a pasta dos CSVs montada
- [x] Gerar os Secrets na subida (Postgres e MinIO)
- [x] Instalar o Postgres com Helm
- [x] Instalar o MinIO com Helm e criar o bucket `datalake` automaticamente
- [x] Rodar os scripts SQL automaticamente, de forma que possam ser repetidos
- [x] Criar os scripts de subir (com verificação dos pré-requisitos) e derrubar (`scripts/subir.*`, `derrubar.*` e `credenciais.*`)
- [x] Conectar no Postgres pelo DBeaver e no MinIO pelo navegador
- [x] Apagar o cluster e subir de novo, para validar o *plug and play* (testado com `.ps1` e `.sh`; recriar do zero leva cerca de 5 minutos, quase tudo download de imagens)

### Fase 2: API Olist (FastAPI)
- [x] `api/main.py` com os 9 endpoints, paginação e filtro de data em pedidos, itens, pagamentos e avaliações
- [x] Criar a imagem e carregá-la no cluster (`kind load docker-image`); a tag é um hash do código, então só reconstrói quando algo muda
- [x] Criar o Deployment e o Service (`k8s/base/api/`), com usuário sem privilégios e sistema de arquivos somente leitura
- [x] Testar pelo Swagger (`http://localhost:8000/docs`) e com pytest (22 testes em `tests/test_api.py`; conferido também com os dados reais: paginação completa sem repetir linhas e filtro de data igual ao CSV)

### Fase 3: Coleta (API → Postgres)
- [x] `coletar.py`: percorre todas as páginas de cada endpoint e grava no schema `raw` (`coleta/coletar.py`)
- [x] Carga com `COPY` + upsert e registro na `controle_coleta` (uma transação por tabela; só atualiza a linha se o `row_hash` mudou)
- [x] Rodar a coleta duas vezes e confirmar que nada duplica (2ª execução: `novas=0 atualizadas=0` nas 8 tabelas com chave; `raw_id` e `coletado_em` intactos; a geolocalização, sem chave, é apagada e recarregada)
- [x] Tratar erros: repetir a chamada se falhar (5 tentativas, espera de 1 a 8 s) e registrar quantas linhas vieram, ou o erro, em `controle_coleta`
- [x] Rodar a coleta como um Job no cluster (`scripts/coletar.*`; roda no fim do `subir.*`, exceto com `-SemColeta`). Aceita `--tabelas`, `--data-inicio` e `--data-fim` para coletar um dia
- [x] Conferir se as contagens batem com a tabela da seção 2.1 (conferido linha a linha com os CSVs: as 9 tabelas, 1,5 milhão de linhas, são idênticas). Você pode olhar também no DBeaver: `select tabela, status, linhas, mensagem from controle_coleta`

### Fase 4: Spark Operator e Bronze
- [x] Instalar o Spark Operator com Helm (chart 2.6.0, sem o webhook; instalado pelo `subir.*`)
- [x] Criar a imagem do Spark com o driver JDBC do Postgres e os JARs `hadoop-aws` (Spark 3.5.10 com Java 17, Hadoop 3.3.4, `hadoop-aws` 3.3.4, SDK AWS 1.12.262 e driver Postgres 42.7.15; os JARs são baixados do Maven Central com conferência do SHA-1)
- [x] Configurar o pytest com Spark local: roda **dentro da imagem** (`.\scripts\spark.ps1 -Acao testar`), então não precisa de Java no Windows. 19 testes, incluindo leitura do Postgres e escrita no MinIO
- [x] `config.py` lê o YAML da `config_pipeline` e as credenciais das variáveis de ambiente (vindas do Secret)
- [x] `bronze.py` lê cada tabela `raw` do Postgres (JDBC, em paralelo pelo `raw_id`) e grava Parquet no MinIO
- [x] Adicionar a coluna `_ingestao_ts`
- [x] Declarar o job como `SparkApplication` (`k8s/base/spark/bronze.yaml`; roda com `.\scripts\spark.ps1 -Acao rodar -Job bronze`)

**Resultado:** as 9 tabelas (1,5 milhão de linhas) em 148 MiB de Parquet. O job confere, tabela a tabela, que o Parquet tem as mesmas linhas do Postgres. Conferido também linha a linha contra os CSVs originais, com Spark: idêntico (os `\r\n` dentro dos comentários das avaliações são preservados). O processamento das 9 tabelas leva cerca de 75 s, mais a subida dos pods; a primeira execução também carrega a imagem de 1,9 GB no cluster (alguns minutos).

### Fase 5: Silver
- [x] Converter tipos (datas, números): datas em `timestamp`, valores em `decimal(12,2)`, contagens em inteiro
- [x] Tratar os problemas da seção 4.3 (nomes `lenght` renomeados, avaliações duplicadas, geolocalização, produtos sem categoria, datas faltando e cliente duplicado)
- [x] Montar `silver/geolocalizacao` (um CEP por linha, com a mediana das coordenadas): 19.015 CEPs; 5 ficam sem `lat`/`lng` por só terem coordenadas fora do Brasil
- [x] Montar `silver/pedidos` com os joins e as métricas de entrega (dias de entrega, atraso)
- [x] Marcar `data_incoerente` e `motivo_data` nos pedidos: 1.396 marcados (1.359 postados antes da aprovação, 23 entregues antes de postados, 8 `delivered` sem data de entrega e 6 com data de entrega e status diferente de `delivered`); nenhum foi descartado
- [x] Montar `silver/itens` com a categoria traduzida e o estado do vendedor
- [x] Montar `silver/pagamentos`
- [x] Garantir que nenhuma avaliação seja contada em duplicidade: `silver/avaliacoes` marca `conta_na_media` (98.095 de 99.224 avaliações). A nota média sobe de 4,0864 (contando todas as linhas) para 4,0887 (contando certo)
- [x] Particionar os pedidos por ano e mês (25 partições, de 2016-09 a 2018-10)
- [x] Testar as transformações com pytest (22 testes em `tests/spark/test_silver.py`, com amostras escritas à mão para cada regra)
- [x] Declarar o job como `SparkApplication` (`k8s/base/spark/silver.yaml`; roda com `.\scripts\spark.ps1 -Acao rodar -Job silver`, cerca de 2 minutos)

**Conferido nos dados reais:** 99.441 pedidos sem repetição; 775 pedidos sem itens usam o valor pago (`origem_valor = pagamento`); 98.673 pedidos com nota e 768 sem; o valor dos itens fecha em R$ 13.591.643,70 entre `itens` e `pedidos`; e `valor_total` coincide com o valor pago em 98.362 de 98.665 pedidos (os mesmos números da exploração).

**Detalhe de `qtd_categorias`:** `sem_categoria` conta como uma categoria. Por isso há 786 pedidos com mais de uma categoria; ignorando `sem_categoria`, são os 727 da exploração.

**Lições desta fase (MinIO):** sobrescrever uma saída que já existe **falhava na segunda execução** com o committer padrão do Hadoop. A solução foi o algoritmo 2 do committer (`mapreduce.fileoutputcommitter.algorithm.version=2`), em `spark/config.py`, com um teste que sobrescreve 3 vezes. Também houve um executor morto por falta de memória (`OOMKilled`) na Silver; a causa era o teto do container (heap + Python), corrigido com `spark.executor.memoryOverhead`.

### Fase 6: Gold
- [x] Função única de filtro de período, lida do YAML (`filtrar_periodo` em `spark/gold.py`)
- [x] `fato_itens`
- [x] `vendas_diaria`
- [x] `vendas_mensal` (com e sem frete, frete total e perdas)
- [x] `vendas_categoria`
- [x] `perdas` (tabela a mais: perda por mês, estado e motivo, para o gráfico de receita perdida)
- [x] `logistica_estado`
- [x] `logistica_vendedor`
- [x] `satisfacao`
- [x] `pagamentos`
- [x] `ranking_vendedores` (window function + curva ABC)
- [x] Gravar todas também no Postgres (schema `gold`)
- [x] Testar as agregações com pytest (`tests/spark/test_gold.py`, 30 testes; a suíte do Spark tem 71)
- [x] Declarar o job como `SparkApplication` (`k8s/base/spark/gold.yaml`; roda com `.\scripts\spark.ps1 -Acao rodar -Job gold`, cerca de 1,5 minuto)

**Regras aplicadas:**

- **Receita** = pedidos que não são `canceled` nem `unavailable`. Os itens desses dois status ficam na `fato_itens` com `conta_receita = falso` e entram só em `perdas`.
- **Perdas** usam o `valor_total` da Silver (itens + frete, ou o valor pago quando o pedido não tem itens). O motivo é o próprio status, pois o conjunto não traz a causa.
- **Ticket médio** = faturamento com frete / pedidos (há também `ticket_medio_sem_frete`).
- **Logística** usa só pedidos `delivered` com data de entrega e **sem `data_incoerente`**. Os 1.396 marcados distorceriam os prazos.
- **Postagem do vendedor:** o atraso do pedido e a data de postagem são atribuídos a cada vendedor do pedido; o prazo é o maior `data_limite_postagem` dos itens dele.
- **Satisfação** (formato longo: `dimensao` = categoria, vendedor ou faixa_atraso): só a avaliação `conta_na_media`; a nota conta uma vez por categoria e por vendedor do pedido. Traz `soma_notas` e `qtd_avaliacoes` para o BI recalcular a média ao somar meses.
- **Curva ABC:** vendedor é A enquanto o faturamento acumulado *antes* dele é menor que 80% do total, B até 95%, C depois (assim quem cruza o limite fica na classe de cima).
- **Contagem de pedidos não soma** entre categorias, vendedores ou formas de pagamento.
- No Postgres, a carga usa `TRUNCATE` e recarrega (a tabela e o que o BI configurou sobre ela permanecem).

**Conferido nos dados reais** (SQL independente sobre `raw`, sem usar o código da Gold): faturamento sem frete R$ 13.449.529,68 e frete R$ 2.234.177,06 idênticos; 97.905 pedidos com receita idênticos; perda por indisponibilidade R$ 124.221,54 idêntica. A perda por cancelamento difere em R$ 32,01 (0,02%) porque a Gold usa itens + frete e a conferência usou o valor pago, e os dois divergem em 0,3% dos pedidos. Período: 99.092 pedidos dentro e 349 fora (só na Silver). Black Friday: 2017-11-24 com 1.166 pedidos com receita (1.176 contando cancelados). Atraso geral 6,86%. Curva ABC: 537 vendedores A (80% do faturamento), 750 B, 1.742 C. Notas: 4,158 por faixa de atraso, 4,099 por categoria, 4,091 por vendedor (as bases diferem de propósito: pedidos entregues, e pedidos com vários vendedores contam em cada um).

### Fase 7: Qualidade
- [x] Nenhum `order_id` nulo ou duplicado na `silver/pedidos`
- [x] Notas sempre entre 1 e 5 (limites vindos do YAML: `qualidade.nota_minima` e `nota_maxima`)
- [x] Nenhum preço ou frete negativo (nem nulo; o mesmo vale para o valor dos pagamentos)
- [x] Reportar (sem parar o pipeline) quantos pedidos têm `data_incoerente` (e também pedidos sem valor e itens sem categoria)
- [x] Faturamento da Gold igual à soma dos itens da Silver (mensal, diária, por categoria e ranking, com o mesmo filtro de período da Gold)
- [x] Pipeline para com erro se alguma regra falhar
- [x] O script de subida roda Bronze, Silver e Gold em sequência, esperando cada job terminar (`spark.* rodar todos`, chamado no fim do `subir.*`)
- [x] `scripts/spark.sh`, o espelho do `spark.ps1` (fecha a pendência de Linux e macOS)

**Como funciona:** `spark/qualidade.py` roda em duas etapas, cada uma como um `SparkApplication` (`qualidade-silver` e `qualidade-gold`). Cada regra é uma função que recebe DataFrames e devolve um resultado (nome, passou, detalhe, grave), então é testada com amostras pequenas (`tests/spark/test_qualidade.py`, 14 testes, cada regra com um caso que passa e um que falha). Se uma regra **grave** falha, o job termina com erro, o `SparkApplication` fica `FAILED` e o `spark.*` interrompe o pipeline. Os **avisos** só aparecem no relatório.

**Ordem do pipeline:** `bronze` → `silver` → `qualidade-silver` → `gold` → `qualidade-gold`. A qualidade da Silver roda **antes** da Gold: dado ruim não chega ao Postgres nem ao BI.

| Etapa | Regras (graves) |
|---|---|
| `qualidade-silver` | `order_id` preenchido e único; nota entre o mínimo e o máximo do YAML; preço, frete e valor pago nem nulos nem negativos; todo item, pagamento e avaliação pertence a um pedido que existe |
| `qualidade-gold` | `fato_itens` = itens da Silver no período; `vendas_mensal`, `vendas_diaria`, `vendas_categoria` e `ranking_vendedores` = receita dos itens da Silver; `perdas` = valor dos pedidos cancelados e indisponíveis; `fato_itens` só tem pedidos do período; `satisfacao` com média dentro dos limites |

**Pipeline completo:** `./scripts/spark.sh rodar todos` (rodado no Git Bash, o que também valida o `spark.sh`) executou os cinco jobs em sequência, com saída 0, em cerca de 12 minutos com a imagem já carregada no cluster.

**Verificado de verdade:** nos dados reais, as 8 regras da Silver e as 8 da Gold passam (avisos: 1.396 pedidos com data incoerente, 1,40%; 0 pedidos sem valor; 1.603 itens sem categoria). Para provar que a falha **para** o pipeline, baixei temporariamente `nota_maxima` para 4 no YAML: a regra reprovou 57.328 avaliações, o job terminou `FAILED` e o `spark.ps1` abortou. O YAML foi restaurado.

### Fase 8: BI
- [x] Instalar o Metabase com Helm, guardando os dados dele no Postgres (chart `pmint93/metabase` 2.27.8, imagem `metabase/metabase:v0.61.21.2`; banco `metabase` e usuário `metabase` próprios)
- [x] Conectar o Metabase ao Postgres (schema `gold`) por um usuário **somente leitura** (`bi_leitor`, com `SELECT` no schema `gold` e nada mais)
- [x] Cadastrar o GeoJSON dos estados do Brasil (`api/mapas/brasil-estados.geojson`, 27 estados, 119 KB, servido pela API do projeto)
- [x] Montar as 5 abas da seção 4.6 (19 perguntas em `bi/paineis.py`, painel "Olist: visão geral")
- [x] Recriar a conexão e os painéis automaticamente na subida (`scripts/metabase.*`, chamado no fim do `subir.*` depois do pipeline; idempotente)
- [x] Testar (`tests/test_paineis.py`, 30 testes: estrutura, coerência com o Helm e o SQL de cada pergunta rodando na Gold real)

**Como funciona:**

- `bi/paineis.py` só tem **dados**: o SQL de cada pergunta, o tipo de gráfico, as abas e a posição de cada gráfico na grade de 24 colunas. `bi/configurar_metabase.py` (só biblioteca padrão do Python) lê isso e usa a API do Metabase: cria o administrador no primeiro acesso, a conexão com a Gold, a coleção "Olist", as perguntas e o painel com as abas. Tudo é procurado **pelo nome** e atualizado, então rodar de novo não duplica nada.
- No cluster ele roda como o Job `metabase-setup` (imagem `python:3.12.16-slim-bookworm` com os dois arquivos num ConfigMap), pelo `scripts/metabase.ps1` ou `.sh`.
- Ordem na subida: o Metabase é instalado e configurado **depois** do pipeline do Spark (por memória, ver abaixo) e a configuração só roda quando as tabelas da Gold já existem, pois o Metabase só enxerga o que existe. Com `-SemColeta` ou `-SemPipeline` o Metabase é instalado, mas a configuração dos painéis é pulada, com a instrução de rodar `scripts/metabase.*` depois.
- Login: `admin@olist.local` e a senha em `.\scripts\credenciais.ps1` (gerada aleatoriamente na subida, como as outras).

**O mapa e a proteção SSRF:** a API do Metabase (`PUT /api/setting/custom-geojson`) **recusa** qualquer endereço interno (`api`, `*.svc.cluster.local`, `127.0.0.1`, `host.docker.internal`) com a mensagem "hosts que fornecem metadados de hospedagem interna são proibidos". Só aceitava uma URL pública (por exemplo o `raw.githubusercontent.com` deste repositório), o que amarraria o painel à internet e ao repositório. A saída foi cadastrar o mapa pela variável de ambiente `MB_CUSTOM_GEOJSON` no `helm/metabase-values.yaml`, que o Metabase aceita sem essa validação: o Metabase baixou os 27 estados de `http://api:8000/mapas/brasil-estados.geojson`, dentro do cluster, sem internet. Um teste garante que o Helm e `bi/paineis.py` concordam. O arquivo vem do repositório `codeforamerica/click_that_hood` (malha dos estados do IBGE) e foi simplificado por `bi/simplificar_mapa.py` (de 3,4 MB e 85 mil pontos para 119 KB e 6,7 mil pontos).

**Conferido de verdade:** executei o script duas vezes (continua 19 perguntas e 1 painel) e rodei cada pergunta pela API do Metabase: as 19 devolveram dados, com os mesmos números da Gold (por exemplo R$ 2.234.177,06 de frete, 97.905 pedidos, 537 vendedores na classe A). O painel tem as 5 abas e 19 gráficos posicionados.

**Memória (medida):** o Metabase usa cerca de 1,2 GiB (heap de 768 MB com `-Xmx`, mais a memória fora do heap; teto do contêiner em 1,5 GiB). Rodei o pipeline inteiro do Spark **com o Metabase já ligado** e amostrei o nó do kind a cada 8 s: pico de **4,97 GiB de 5,65 GiB (88%)**, sem reinício nem `OOMKilled`. Passou, mas apertado para quem tem menos memória no Docker Desktop. Por isso a subida instala o Metabase **depois** do pipeline: o pico do Spark sozinho fica em torno de 3,7 GiB. Quem tiver menos de 6 GiB para o Docker deve usar `-SemPipeline` e rodar o pipeline antes de configurar o Metabase.

### Fase 9: CI (GitHub Actions): **descartada**
Decisão do autor: o projeto é para rodar **localmente** (clonar o repositório e rodar `subir`), então não há integração contínua. Os testes rodam à mão: `pytest` no computador (API, coleta, painéis) e `.\scripts\spark.ps1 -Acao testar` dentro da imagem do Spark.

### Fase 10: Vitrine
- [x] README com o problema de negócio, o diagrama da arquitetura, como rodar e os principais achados
- [ ] Prints do painel do Metabase
- [x] Citar a Olist (licença CC BY-NC-SA 4.0)
- [x] ~~Publicar o Release com os CSVs~~ **Mudou:** os CSVs entram direto no repositório (`api/dados/`, 121 MB, o maior arquivo tem 58 MB), marcados como `-text` no `.gitattributes` para o Git não converter o fim de linha (os comentários das avaliações têm `
` dentro do texto). Quem clona já tem os dados, sem download

### Fase 11: Extras (depois que tudo funcionar)
- [ ] Carga incremental: coletar pedidos dia a dia usando o filtro de data da API
- [ ] Gerar pedidos novos com Faker (`pt_BR`) no mesmo formato, para a empresa "continuar vendendo"
- [ ] Trocar Parquet por Delta Lake (para usar `MERGE`)
- [x] Orquestrar com Airflow (scheduler do pipeline; detalhes abaixo)
- [ ] Análise dos comentários das avaliações (palavras mais comuns nas notas baixas)

#### Airflow: o scheduler do pipeline

Decisão do autor: o Airflow roda **dentro do kind** (local, sem conta em nuvem), no mesmo espírito do restante: clonar e rodar. O Cloud Composer (Airflow gerenciado do Google) foi descartado porque exige conta e cobrança no Google Cloud e só enxerga serviços na nuvem, enquanto o Postgres, o MinIO e o Spark deste projeto rodam no computador.

- **Instalação:** chart oficial `apache-airflow/airflow` 1.22.0 (Airflow 3.2.2), com `LocalExecutor` (as tarefas rodam no próprio scheduler, sem Celery nem Redis), sem triggerer, flower, statsd e pgbouncer. O histórico fica no Postgres do projeto (banco e usuário `airflow`). Login `admin`, senha aleatória em `.\scripts\credenciais.ps1`, interface em http://127.0.0.1:8080. `scripts/airflow.*` faz tudo e é repetível; o `subir.*` o chama no fim (`-SemAirflow` pula).
- **DAG `olist_pipeline`** (`airflow/dags/`): pausar o Metabase → coletar → bronze → silver → qualidade-silver → gold → qualidade-gold → religar o Metabase (teardown). Agenda `0 3 * * *` (São Paulo), `catchup=False`, `max_active_runs=1`, uma nova tentativa após 2 minutos. **Nasce pausado**; o "Trigger" aceita `tabelas`, `data_inicio`, `data_fim` e `pausar_metabase`.
- **Como as etapas rodam:** `airflow/dags/olist_k8s.py` cria o SparkApplication (ou o Job de coleta) pela API do Kubernetes, espera o fim, mostra o log do driver sem o ruído do log4j e falha a tarefa se o job falhar. Reaproveita os **mesmos manifestos** de `k8s/base` (montados por ConfigMap) e a tag da imagem do ConfigMap `imagens`, escrito por `spark.*` e `coletar.*` quando constroem as imagens. O RBAC (`k8s/base/airflow/rbac.yaml`) só permite o necessário: SparkApplications, Jobs, pods e log, o ConfigMap `imagens` e escalar o Deployment `metabase`.
- **Testes:** `tests/test_airflow.py` (23): manifestos, espera, filtro de log, RBAC mínimo, estrutura do DAG, e `rodar_spark` e `escalar_metabase` com um Kubernetes de mentira.
- **Verificado:** o primeiro "despausar" já disparou a execução agendada, que terminou com sucesso (18 min). Depois, uma execução manual com o ciclo completo (Metabase desligado e religado) terminou com **as 8 tarefas em `success`**; o pico de memória do nó foi **4,94 GiB de 5,65** (Metabase desligado). Login pela API do Airflow e DAG com a agenda correta conferidos.

**Lições do Airflow (cada uma custou uma tentativa):**

1. **Pasta de DAG montada de ConfigMap** faz o Airflow acusar "Detected recursive loop" (os links `..data` do ConfigMap parecem um laço). Cada arquivo do DAG é montado com `subPath`; como `subPath` não se atualiza sozinho, o hash do DAG vai numa anotação dos pods (`dags-hash`) e eles reiniciam quando o DAG muda.
2. **Jobs de migração e de criação do usuário** do chart são imutáveis se não forem *hooks*: `helm upgrade` falhava. Com os hooks padrão (apagados após o sucesso), repetir a instalação funciona. Mas os hooks **não combinam com `helm --wait`**: a migração roda depois da instalação e os pods só ficam prontos depois dela, então uma instalação **nova** ficaria parada até o tempo estourar. Foi achado numa revisão (as atualizações sobre um banco já criado funcionavam). Os scripts instalam sem `--wait` e esperam os pods com `kubectl rollout status`.
3. **Corrida ao reexecutar:** apagar o SparkApplication e criar outro com o mesmo nome logo em seguida falhava com "driver pod already exist", porque o pod driver antigo some **depois**. O DAG e os scripts `spark.*` agora esperam o pod sumir.
4. **Memória:** Airflow + Spark + Metabase passam do teto do Docker (5,65 GiB). Por isso o DAG desliga o Metabase durante a execução e o religa no fim, **mesmo se uma etapa falhar** (teardown, que não esconde a falha no estado do DAG). Com 8 GiB ou mais no Docker, `pausar_metabase` pode ser desmarcado.
5. **Testes de saúde sob carga:** o `liveness` padrão do scheduler estourava o tempo durante o Spark, o pod reiniciava e levava a tarefa junto. Prazos e tolerância maiores no `helm/airflow-values.yaml`.
6. **Plano de controle do kind:** o `kube-controller-manager` e o `kube-scheduler` reiniciavam por `leaderelection lost` (22 e 25 reinícios em 24 h) sob a carga do Spark. Enquanto estavam fora, nada era criado: o Metabase **não foi religado** (a mudança de réplicas ficou esperando) até o plano de controle voltar. A eleição de líder agora tem prazos folgados (`lease` de 120 s) no `kind-config.yaml` (`kubeadmConfigPatches`), validado num cluster descartável e aplicado ao cluster atual. Em clusters criados antes disso, a mudança só vale ao recriar o cluster (`derrubar` + `subir`).

**Ainda não verificado:** uma segunda execução completa do DAG já com o plano de controle endurecido, e a subida do zero com o Airflow no `subir`.


---

## 7. Decisões em aberto

| Pergunta | Opções | Decisão |
|---|---|---|
| Tipos na camada `raw` | Tudo `TEXT` / já tipado | `TEXT` (fiel ao "como veio") |
| Datas dos pedidos | Manter 2016–2018 / a API soma alguns anos para parecerem recentes | Manter 2016–2018 |
| Tamanho da página da API | 500 / 1.000 / 5.000 linhas | 1.000 |
| Coletar a geolocalização? | Sim (mapa mais preciso) / não (usar só o estado) | **Sim** (mudou: a Silver passou a ter `silver/geolocalizacao`, um CEP por linha). A coleta leva cerca de 40 s para 1 milhão de linhas |
| Kubernetes local | kind / Docker Desktop / k3d / minikube | kind (Kubernetes oficial, sobre o Docker) |
| Ambiente | Docker Compose + Kubernetes / só Kubernetes | Só o kind |
| Postgres e MinIO no k8s? | Dentro do cluster / fora | Dentro do cluster |
| Instalação no cluster | Manifestos à mão / Helm / Kustomize | Helm (terceiros) e Kustomize (próprios) |
| Execução do Spark | `spark-submit` / Spark Operator | Spark Operator |
| Como o Spark recebe as credenciais | Secret como variável de ambiente / arquivo montado | Variável de ambiente (mais simples) |
| Ferramenta de BI | Metabase / Superset / Power BI | Metabase |
| Chart do Postgres | Bitnami / CloudPirates / manifesto próprio | **CloudPirates `postgres` 0.22.1**, com a imagem oficial `postgres:18.7` (o Bitnami restringiu as imagens gratuitas) |
| Armazenamento S3 | MinIO oficial / fork `pgsty/minio` / RustFS / SeaweedFS | **Fork `pgsty/minio` (`RELEASE.2026-08-04`)** com o chart oficial `minio/minio` 5.4.0 (as imagens oficiais do MinIO foram removidas do Docker Hub e do quay.io). Mesma API e mesmos comandos; se o fork ficar sem manutenção, a alternativa é o RustFS (Apache 2.0), trocando só `helm/minio-values.yaml` |
| Memória dos pods | Reserva fixa / adaptativa | Adaptativa: `requests` baixos e `limits` altos |
| Versão do Spark | 3.5.10 (Java 17) / 4.x | **3.5.10**: Hadoop 3.3.4 com o SDK AWS 1.x, a combinação mais testada com S3 de terceiros. O Spark 4 usa o SDK v2, com problemas conhecidos com MinIO. Atualizar fica como extra |
| Testes do Spark | Java no Windows / dentro da imagem do Spark | Dentro da imagem (o Java local é o 8, e o Spark em Windows pede `winutils`) |
| Committer do Spark no MinIO | Padrão (algoritmo 1) / algoritmo 2 | **Algoritmo 2**: o padrão falha ao sobrescrever uma saída existente (`No such file ... _temporary/0/task_...`); com o 2, três sobrescritas seguidas passam. Contrapartida: o commit não é atômico, o que não importa aqui porque cada job refaz a saída inteira |
| Avaliações na Silver | Descartar as repetidas / marcar | Marcar: `silver/avaliacoes` guarda todas e a Gold usa `conta_na_media` |
| Operator sem webhook | Com / sem | Sem: os Secrets chegam por `spark.kubernetes.driver.secretKeyRef.*`, sem certificados para gerenciar |
| Geolocalização na Silver | Manter tudo / um CEP por linha | Um CEP por linha, com a mediana das coordenadas |
| Datas incoerentes | Descartar / marcar | Marcar (`data_incoerente` e `motivo_data`) |
| Como outra máquina obtém os CSVs | Download manual do Kaggle / script baixa de um Release do GitHub / CSVs no próprio repositório | **CSVs no repositório** (`api/dados/`, sem conversão de fim de linha): clonar e rodar, sem download |
| Como recriar os painéis | Script na API do Metabase / restaurar o banco do Metabase | Script (`bi/configurar_metabase.py`, idempotente) |
| Chart do Metabase | `pmint93/metabase` (comunidade) / outro | `pmint93/metabase` 2.27.8, com imagem oficial `metabase/metabase` fixada (o Metabase não publica chart oficial) |
| Usuário do Metabase na Gold | Usuário `postgres` / usuário só de leitura | `bi_leitor`, só `SELECT` no schema `gold` |
| Cadastro do mapa | API do Metabase / variável `MB_CUSTOM_GEOJSON` | Variável de ambiente no Helm (a API recusa URLs internas) |
| Servir o GeoJSON | Internet (raw do GitHub) / API do projeto | API do projeto (`/mapas/brasil-estados.geojson`): sem internet nem dependência do repositório |
| Onde roda o Airflow | Cloud Composer (Google) / Docker Compose / dentro do kind | Dentro do kind, com o chart oficial (local, sem custo, enxerga o Spark Operator) |
| Executor do Airflow | Celery / Kubernetes / Local | LocalExecutor (cabe na memória; as etapas já são jobs do Kubernetes) |
| DAG pausado ao nascer | Ativo / pausado | Pausado: ligar é uma escolha (a máquina pode não estar ligada às 03:00) |
| CI (GitHub Actions) | Com / sem | **Sem**: projeto para rodar local (clonar e rodar); testes à mão |
| Grão da Gold | Uma tabela única / fato por item + agregadas | Fato por item + agregadas |
| Onde filtrar o período | Silver / Gold | Gold |
| Reexecução da coleta | Apagar e recarregar / upsert | `COPY` + upsert, com tabela de controle |
| Coleta diária | Agora / nos extras | Filtro na API agora, rotina nos extras |
| Status e valor das perdas | `delivered` = realizado, demais não perdidos = em andamento; sem itens, usar o valor do pagamento | |

---

## 8. Glossário rápido

| Termo | Em uma frase |
|---|---|
| API | Porta de entrada para pedir dados a outro sistema |
| Endpoint | Um "endereço" específico da API, como `/pedidos` |
| FastAPI | Biblioteca Python para criar APIs que gera a documentação sozinha |
| Swagger | A página de documentação interativa que o FastAPI cria em `/docs` |
| Paginação | Entregar os dados em partes (páginas), em vez de tudo de uma vez |
| Postgres | Banco de dados com tabelas, consultado com SQL |
| Schema | Uma "pasta" dentro do banco para organizar tabelas (`raw`, `gold`) |
| YAML | Formato de texto para configurações. Aqui, fica guardado dentro de uma coluna do Postgres |
| PySpark | Python + Spark, para processar muitos dados dividindo o trabalho |
| Kubernetes (k8s) | "Gerente" que roda e reinicia programas em vários servidores |
| kind | *Kubernetes in Docker*: cluster Kubernetes que roda no seu computador |
| Pod | A menor unidade do Kubernetes: um ou mais containers rodando juntos |
| Deployment | Mantém um programa sempre no ar (aqui, a API) |
| Job | Roda uma tarefa até o fim (aqui, a coleta) |
| Helm | Instalador de pacotes do Kubernetes. Cada pacote é um *chart* |
| Kustomize | Reaproveita manifestos, ajustando o que muda em cada ambiente |
| Spark Operator | Extensão do Kubernetes que sabe executar jobs do Spark |
| pytest | Biblioteca Python para testes automáticos |
| CI | Verificação automática a cada envio de código (aqui, GitHub Actions) |
| Secret | Lugar seguro do k8s para guardar senhas |
| MinIO | Armazenamento de arquivos (data lake) com a mesma interface do S3 da Amazon |
| Bucket | Pasta principal dentro do MinIO |
| Parquet | Formato de arquivo compacto e rápido para análise |
| JDBC | O "conector" que o Spark usa para ler do Postgres |
| Join | Juntar duas tabelas por uma coluna em comum (como o PROCV) |
| groupBy / agg | Agrupar e resumir (como a tabela dinâmica) |
| Window function | Cálculo que compara uma linha com as vizinhas, por exemplo um ranking |
| Curva ABC | Classificar itens (aqui, vendedores) pela fatia da receita: A = poucos que vendem muito |
| Ticket médio | Faturamento dividido pelo número de pedidos |
| Metabase | Ferramenta de BI gratuita para criar painéis a partir do banco |
| Docker | Empacota e roda programas em containers |
