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
- Os CSVs **não** vão para o código no GitHub (estão no `.gitignore`). O script de subida os baixa de um Release do repositório, publicado com crédito à Olist e sob a mesma licença.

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
- **Pré-requisitos:** Docker (Docker Desktop no Windows), kind, kubectl e Helm. A memória do Docker fica dinâmica, sem reserva fixa (hoje o Docker enxerga cerca de 5,7 GB numa máquina de 12 GB). Definir limites de memória por serviço e rever se faltar.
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
  tabelas: [pedidos, itens, pagamentos, avaliacoes, clientes, vendedores, produtos, categorias]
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

### 4.4 MinIO: camadas

| Camada | Caminho | Conteúdo |
|---|---|---|
| Bronze | `datalake/bronze/<tabela>/` | Cópia de cada tabela `raw` em Parquet, com `_ingestao_ts` |
| Silver | `datalake/silver/pedidos/` | Um pedido por linha, já com tipos corretos e: estado do cliente, valor total, frete total, forma de pagamento principal, nota da avaliação, dias de entrega, dias de atraso e `atrasado` (sim/não). Particionado por ano e mês |
| Silver | `datalake/silver/itens/` | Um item por linha, com categoria (pt/en), vendedor e estado do vendedor |
| Silver | `datalake/silver/pagamentos/` | Um pagamento por linha (pedido + sequência), com forma, parcelas e valor |
| Silver | `datalake/silver/clientes/`, `vendedores/`, `produtos/` | Dimensões limpas e sem duplicatas |
| Gold | `datalake/gold/vendas_diaria/` | Faturamento e pedidos por dia (para ver a Black Friday de 24/11/2017) |
| Gold | `datalake/gold/fato_itens/` | Tabela fato: um item por linha, com pedido, data, estado, categoria, vendedor, preço e frete |
| Gold | `datalake/gold/vendas_mensal/` | Faturamento, pedidos e ticket médio por mês e estado |
| Gold | `datalake/gold/vendas_categoria/` | Faturamento, pedidos e ticket médio por mês e categoria |
| Gold | `datalake/gold/logistica_vendedor/` | % de atraso e prazo de postagem por vendedor e mês |
| Gold | `datalake/gold/logistica_estado/` | Prazo real vs prometido, % de atraso e peso do frete, por estado e mês |
| Gold | `datalake/gold/satisfacao/` | Nota média por categoria, vendedor e faixa de atraso |
| Gold | `datalake/gold/pagamentos/` | Participação por forma de pagamento e média de parcelas por faixa de valor |
| Gold | `datalake/gold/ranking_vendedores/` | Ranking e curva ABC de vendedores (window function) |

> Lembrete: o MinIO só **armazena**. Quem cria cada camada é o PySpark.

**Grão (o que uma linha representa):** a contagem de pedidos e o ticket médio não podem ser somados entre categorias, pois um pedido pode ter várias. Para recortes livres, o BI usa a `fato_itens` e conta pedidos distintos.

**Período:** Bronze e Silver guardam tudo. O filtro de período do YAML é aplicado **só na Gold**, por uma única função, usada também na conferência de qualidade.

### 4.5 Postgres: schema `gold` (para o BI)

As mesmas tabelas Gold do MinIO são gravadas também em `gold.fato_itens`, `gold.vendas_diaria`, `gold.vendas_mensal`, `gold.vendas_categoria`, `gold.logistica_estado`, `gold.logistica_vendedor`, `gold.satisfacao`, `gold.pagamentos` e `gold.ranking_vendedores`. O Metabase se conecta aqui.

### 4.6 Painel no Metabase

| Aba | Gráficos |
|---|---|
| **Vendas** | Faturamento por mês (linha), faturamento por dia na Black Friday (linha), top 10 categorias (barras), faturamento por estado (mapa), ticket médio (número), frete total (número), receita perdida por motivo (barras) |
| **Logística** | Prazo real vs prometido por estado (barras), % de atraso por mês (linha), vendedores com mais atraso (barras) |
| **Clientes** | Nota média com e sem atraso (barras), nota por categoria (barras) |
| **Pagamentos** | Participação por forma de pagamento (barras), parcelas por faixa de valor (barras) |
| **Vendedores** | Ranking de vendedores (tabela), curva ABC (barras + linha acumulada) |

O mapa por estado usa um **GeoJSON** do Brasil com a sigla de cada UF, para cruzar com `customer_state`. A conexão, o mapa e os painéis são recriados por script (cadastro automático do mapa a confirmar na implementação).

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
├── .github/workflows/ci.yml  # testes e pipeline num kind
└── notebooks/
    └── exploracao.ipynb      # primeira olhada nos dados
```

---

## 6. Fases e tarefas

### Fase 0: Preparação
- [x] Criar o repositório no GitHub
- [x] Instalar Docker Desktop, kind, kubectl, Helm, Python 3.11+, VS Code e DBeaver
- [x] Definir a memória do Docker (decisão: dinâmica)
- [ ] Criar conta no Kaggle e baixar o conjunto da Olist para `api/dados/`
- [ ] Explorar os CSVs num notebook: tamanho, colunas, nulos e duplicatas

### Fase 1: Infraestrutura (cluster kind)
- [ ] `kind-config.yaml` com a versão do cluster fixada, as portas expostas e a pasta dos CSVs montada
- [ ] Gerar os Secrets na subida (Postgres e MinIO)
- [ ] Instalar o Postgres com Helm
- [ ] Instalar o MinIO com Helm e criar o bucket `datalake` automaticamente
- [ ] Rodar os scripts SQL automaticamente, de forma que possam ser repetidos
- [ ] Criar os scripts de subir (com verificação dos pré-requisitos) e derrubar
- [ ] Conectar no Postgres pelo DBeaver e no MinIO pelo navegador
- [ ] Apagar o cluster e subir de novo, para validar o *plug and play*

### Fase 2: API Olist (FastAPI)
- [ ] `api/main.py` com os 9 endpoints, paginação e filtro de data em pedidos, itens, pagamentos e avaliações
- [ ] Criar a imagem e carregá-la no cluster (`kind load docker-image`)
- [ ] Criar o Deployment e o Service
- [ ] Testar pelo Swagger (`http://localhost:8000/docs`) e com pytest

### Fase 3: Coleta (API → Postgres)
- [ ] `coletar.py`: percorre todas as páginas de cada endpoint e grava no schema `raw`
- [ ] Carga com `COPY` + upsert e registro na `controle_coleta`
- [ ] Rodar a coleta duas vezes e confirmar que nada duplica
- [ ] Tratar erros: repetir a chamada se falhar e registrar quantas linhas vieram
- [ ] Rodar a coleta como um Job no cluster
- [ ] Conferir no DBeaver se as contagens batem com a tabela da seção 2.1

### Fase 4: Spark Operator e Bronze
- [ ] Instalar o Spark Operator com Helm
- [ ] Criar a imagem do Spark com o driver JDBC do Postgres e os JARs `hadoop-aws` (mesma versão do Hadoop do Spark)
- [ ] Configurar o pytest com Spark local (exige Java)
- [ ] `config.py` lê o YAML da `config_pipeline` e as credenciais das variáveis de ambiente (vindas do Secret)
- [ ] `bronze.py` lê cada tabela `raw` do Postgres (JDBC) e grava Parquet no MinIO
- [ ] Adicionar a coluna `_ingestao_ts`
- [ ] Declarar o job como `SparkApplication`

### Fase 5: Silver
- [ ] Converter tipos (datas, números)
- [ ] Tratar os problemas da seção 4.3
- [ ] Montar `silver/pedidos` com os joins e as métricas de entrega (dias de entrega, atraso)
- [ ] Montar `silver/itens` com a categoria traduzida e o estado do vendedor
- [ ] Montar `silver/pagamentos`
- [ ] Garantir que nenhuma avaliação seja contada em duplicidade
- [ ] Particionar os pedidos por ano e mês
- [ ] Testar as transformações com pytest
- [ ] Declarar o job como `SparkApplication`

### Fase 6: Gold
- [ ] Função única de filtro de período, lida do YAML
- [ ] `fato_itens`
- [ ] `vendas_diaria`
- [ ] `vendas_mensal` (com e sem frete, frete total e perdas)
- [ ] `vendas_categoria`
- [ ] `logistica_estado`
- [ ] `logistica_vendedor`
- [ ] `satisfacao`
- [ ] `pagamentos`
- [ ] `ranking_vendedores` (window function + curva ABC)
- [ ] Gravar todas também no Postgres (schema `gold`)
- [ ] Testar as agregações com pytest
- [ ] Declarar o job como `SparkApplication`

### Fase 7: Qualidade
- [ ] Nenhum `order_id` nulo ou duplicado na `silver/pedidos`
- [ ] Notas sempre entre 1 e 5 (limites vindos do YAML)
- [ ] Nenhum preço ou frete negativo
- [ ] Faturamento da Gold igual à soma dos itens da Silver
- [ ] Pipeline para com erro se alguma regra falhar
- [ ] O script de subida roda Bronze, Silver e Gold em sequência, esperando cada job terminar

### Fase 8: BI
- [ ] Instalar o Metabase com Helm, guardando os dados dele no Postgres
- [ ] Conectar o Metabase ao Postgres (schema `gold`)
- [ ] Cadastrar o GeoJSON dos estados do Brasil
- [ ] Montar as 5 abas da seção 4.6
- [ ] Recriar a conexão e os painéis automaticamente na subida

### Fase 9: CI (GitHub Actions)
- [ ] Rodar o pytest a cada envio de código
- [ ] Criar uma amostra pequena dos dados para o CI
- [ ] Subir um kind e rodar o pipeline com a amostra

### Fase 10: Vitrine
- [ ] README com o problema de negócio, o diagrama da arquitetura, como rodar e os principais achados
- [ ] Prints do painel do Metabase
- [ ] Citar a Olist (licença CC BY-NC-SA 4.0)
- [ ] Publicar o Release com os CSVs e fazer o script de subida baixá-los

### Fase 11: Extras (depois que tudo funcionar)
- [ ] Carga incremental: coletar pedidos dia a dia usando o filtro de data da API
- [ ] Gerar pedidos novos com Faker (`pt_BR`) no mesmo formato, para a empresa "continuar vendendo"
- [ ] Trocar Parquet por Delta Lake (para usar `MERGE`)
- [ ] Orquestrar com Airflow
- [ ] Análise dos comentários das avaliações (palavras mais comuns nas notas baixas)

---

## 7. Decisões em aberto

| Pergunta | Opções | Decisão |
|---|---|---|
| Tipos na camada `raw` | Tudo `TEXT` / já tipado | `TEXT` (fiel ao "como veio") |
| Datas dos pedidos | Manter 2016–2018 / a API soma alguns anos para parecerem recentes | Manter 2016–2018 |
| Tamanho da página da API | 500 / 1.000 / 5.000 linhas | 1.000 |
| Coletar a geolocalização? | Sim (mapa mais preciso) / não (usar só o estado) | Começar sem |
| Kubernetes local | kind / Docker Desktop / k3d / minikube | kind (Kubernetes oficial, sobre o Docker) |
| Ambiente | Docker Compose + Kubernetes / só Kubernetes | Só o kind |
| Postgres e MinIO no k8s? | Dentro do cluster / fora | Dentro do cluster |
| Instalação no cluster | Manifestos à mão / Helm / Kustomize | Helm (terceiros) e Kustomize (próprios) |
| Execução do Spark | `spark-submit` / Spark Operator | Spark Operator |
| Como o Spark recebe as credenciais | Secret como variável de ambiente / arquivo montado | Variável de ambiente (mais simples) |
| Ferramenta de BI | Metabase / Superset / Power BI | Metabase |
| Quais charts do Helm usar | Verificar manutenção e disponibilidade das imagens antes de fixar | |
| Como outra máquina obtém os CSVs | Download manual do Kaggle / script baixa de um Release do GitHub | Release do GitHub |
| Como recriar os painéis | Script na API do Metabase / restaurar o banco do Metabase | Script |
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
