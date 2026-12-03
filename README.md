# Pipeline de dados de e-commerce (Olist)

Pipeline de dados completo, do jeito que se faz em empresa, rodando **inteiro no seu computador**: uma API própria serve os dados de um marketplace brasileiro, um coletor os guarda num banco, o **PySpark** (em **Kubernetes**) os transforma em camadas **Bronze → Silver → Gold** num data lake, regras de **qualidade** conferem o resultado, o **Airflow** agenda tudo e o **Metabase** mostra os painéis.

```
clonar o repositório  →  um comando  →  painéis prontos em http://127.0.0.1:3000
```

## O que o projeto responde

| Área | Perguntas |
|---|---|
| **Vendas** | Como evoluíram o faturamento e os pedidos mês a mês? Qual foi o efeito da Black Friday de 2017? Quais categorias e estados vendem mais? Qual é o ticket médio? |
| **Logística** | Prazo real x prometido por estado? Percentual de atraso por estado e por vendedor? Quanto o frete pesa no pedido? |
| **Clientes** | Nota média por categoria e por vendedor. **Atraso derruba a nota?** |
| **Pagamentos** | Participação de cartão, boleto, débito e voucher. Parcelas médias por faixa de valor. |
| **Vendedores** | Ranking e **curva ABC**: poucos vendedores concentram a maior parte da receita? |

## Principais achados

Período analisado: **jan/2017 a ago/2018** (o filtro vem da configuração; os dados de 2016 e de set/out de 2018 são quase vazios).

- **R$ 13,45 milhões** de faturamento sem frete (R$ 15,68 milhões com frete, que somou R$ 2,23 milhões) em **97.905 pedidos**, com ticket médio de **R$ 160,19**.
- **Black Friday (24/11/2017):** 1.166 pedidos num único dia, o recorde da série.
- **Atraso derruba a nota:** pedido entregue no prazo tem nota média **4,29**; com 1 a 3 dias de atraso cai para **3,29**; com 4 a 7 dias, **2,11**. Cerca de **6,9%** dos pedidos entregues chegam atrasados.
- **Cartão de crédito** responde por **78,5%** do valor pago; no cartão, quanto maior a compra, mais parcelas (de 1,7 parcela em média até R$ 50 a 7,2 acima de R$ 500).
- **Curva ABC:** **537 de 3.029 vendedores (18%)** fazem 80% do faturamento (classe A).
- **Receita perdida:** R$ 133 mil em 580 pedidos cancelados e R$ 124 mil em 602 pedidos indisponíveis.

## Arquitetura

```mermaid
flowchart LR
    subgraph kind ["Cluster Kubernetes local (kind)"]
        A[API Olist<br/>FastAPI] -->|Job de coleta| B[(Postgres<br/>schema raw)]
        C[(Postgres<br/>config_pipeline<br/>YAML)] --> D
        B --> D[PySpark<br/>Spark Operator]
        D --> E[MinIO<br/>bronze / silver / gold<br/>Parquet]
        D -->|cópia da Gold| G[(Postgres<br/>schema gold)]
        G --> F[Metabase]
        H[Airflow<br/>scheduler] -.->|agenda e acompanha| D
        H -.->|coleta| A
    end
```

| Peça | Função |
|---|---|
| **API Olist** (FastAPI) | Simula o sistema de vendas da empresa: entrega os 9 CSVs em páginas, com filtro de data |
| **Coleta** (Python) | Lê a API e grava no schema `raw` do Postgres. Pode repetir sem duplicar (upsert por `row_hash`) |
| **Postgres** | Dados brutos (`raw`), configuração do pipeline (`config_pipeline`, um YAML) e cópia da Gold (`gold`) para o BI |
| **PySpark** + Spark Operator | Transforma os dados; cada etapa é um `SparkApplication` no cluster |
| **MinIO** | Data lake (compatível com S3): guarda os arquivos Parquet de cada camada |
| **Metabase** | Painéis. Lê a Gold no Postgres por um usuário **somente leitura** |
| **Airflow** | Scheduler: roda o pipeline inteiro (coleta, Bronze, Silver, qualidade, Gold, qualidade) todo dia às 03:00, tenta de novo se uma etapa falha e guarda o histórico |
| **Helm / Kustomize** | Instalam os serviços de terceiros e os manifestos do projeto |

### As camadas

| Camada | O que guarda |
|---|---|
| **Bronze** | Cópia fiel de cada tabela `raw`, em Parquet, com o instante da ingestão |
| **Silver** | Dados tipados e limpos, nada descartado: problemas viram **marcas** (data incoerente, produto sem categoria, avaliação repetida). Um CEP por linha na geolocalização |
| **Gold** | 10 tabelas prontas para o BI (`fato_itens`, `vendas_diaria`, `vendas_mensal`, `vendas_categoria`, `perdas`, `logistica_estado`, `logistica_vendedor`, `satisfacao`, `pagamentos`, `ranking_vendedores`). O filtro de período é aplicado só aqui |

### Qualidade

Duas etapas rodam entre as camadas e **interrompem o pipeline** se uma regra grave falhar: depois da Silver (ids únicos, notas entre 1 e 5, valores não negativos, integridade entre tabelas) e depois da Gold (o faturamento da Gold fecha, ao centavo, com os itens da Silver). Os problemas conhecidos dos dados (1.396 pedidos com datas incoerentes, 1.603 itens sem categoria) são **reportados**, sem parar nada.

## Como rodar

### Pré-requisitos

- **Docker Desktop** ligado, com **cerca de 6 GiB de memória** disponíveis para o Docker. O desenvolvimento foi feito com 5,65 GiB: o pipeline do Spark sozinho cabe, e o **Airflow** (que desliga o Metabase enquanto roda, ver abaixo) também. Com menos memória, use `-SemAirflow` e `-SemPipeline` e rode as etapas uma a uma. No Windows, o limite do Docker (WSL2) é metade da RAM do computador; dá para aumentar em `%UserProfile%\.wslconfig` (`[wsl2]` e `memory=8GB`).
- **kind**, **kubectl** e **Helm** no `PATH`.
- Windows (PowerShell) ou Linux/macOS (bash). Python só é necessário para rodar os testes.
- Internet na primeira vez (imagens e dependências).

Exemplo no Windows (uma linha por programa): `winget install Kubernetes.kind`, `winget install Kubernetes.kubectl` e `winget install Helm.Helm`.

### Subir tudo

```powershell
git clone https://github.com/vctrmacedo/olist-data-pipeline-victor.git
cd olist-data-pipeline-victor
Set-ExecutionPolicy -Scope Process Bypass   # só no Windows: libera os scripts nesta janela
.\scripts\subir.ps1          # Linux/macOS: ./scripts/subir.sh
```

Sem a linha do `Set-ExecutionPolicy`, um Windows com a configuração padrão recusa os arquivos `.ps1`. Ela vale só para a janela aberta: repita ao abrir outra.

O script é **repetível** (pode rodar de novo sem quebrar nada) e faz, em ordem: confere os pré-requisitos → cria o cluster kind → gera senhas aleatórias (Secrets) → instala Postgres, MinIO e Spark Operator → cria os schemas → publica a API → **coleta** os dados → roda o **pipeline** (Bronze, Silver, qualidade, Gold, qualidade) → instala e configura o **Metabase**. O pipeline sozinho leva cerca de 12 minutos; a primeira subida demora mais por causa do download das imagens.

Opções: `-SemColeta` (`--sem-coleta`) sobe só a infraestrutura; `-SemPipeline` (`--sem-pipeline`) coleta, mas não roda o Spark; `-SemAirflow` (`--sem-airflow`) não instala o Airflow.

### Onde acessar

| O quê | Endereço | Para quê |
|---|---|---|
| **Metabase** | http://127.0.0.1:3000 | Os painéis (abas Vendas, Logística, Clientes, Pagamentos e Vendedores) |
| **Console do MinIO** | http://127.0.0.1:9001 | Ver os arquivos de cada camada (`datalake/bronze`, `silver`, `gold`) |
| **Airflow** | http://127.0.0.1:8080 | O agendador: DAG `olist_pipeline`, execuções e logs de cada etapa (usuário `admin`) |
| **API** | http://127.0.0.1:8000/docs | Documentação interativa da API |
| **Postgres** | 127.0.0.1:5432, banco `olist` | Consultar `raw.*` e `gold.*` no DBeaver ou no `psql` |

As senhas são geradas na subida e **não** ficam no repositório: `.\scripts\credenciais.ps1` (ou `./scripts/credenciais.sh`) mostra todas. O login do Metabase é `admin@olist.local`, e o do Airflow é `admin`.

### Comandos úteis

| Comando | O que faz |
|---|---|
| `.\scripts\spark.ps1 -Acao rodar -Job todos` | Roda o pipeline inteiro (para no primeiro erro) |
| `.\scripts\spark.ps1 -Acao rodar -Job silver` | Roda uma etapa (`bronze`, `silver`, `qualidade-silver`, `gold`, `qualidade-gold`) |
| `.\scripts\coletar.ps1 -Tabelas pedidos -DataInicio 2017-11-24 -DataFim 2017-11-24` | Coleta de novo, só um recorte |
| `.\scripts\metabase.ps1` | Reconfigura a conexão e os painéis do Metabase |
| `.\scriptsirflow.ps1` | Instala ou atualiza o Airflow e publica o DAG |
| `.\scripts\spark.ps1 -Acao testar` | Roda os testes do Spark dentro da imagem |
| `.\scripts\derrubar.ps1` | Apaga o cluster e os dados dele |

Em Linux/macOS use os `.sh` equivalentes (`./scripts/spark.sh rodar todos`, etc.).

### Agendamento (Airflow)

O DAG **`olist_pipeline`** encadeia: *pausar o Metabase* → *coletar* → *bronze* → *silver* → *qualidade-silver* → *gold* → *qualidade-gold* → *religar o Metabase*. Se uma etapa falha, as seguintes não rodam (o Metabase é religado de qualquer jeito) e o Airflow tenta de novo uma vez após 2 minutos. Cada etapa é um job no cluster, e o log do Spark aparece na tela do Airflow.

- Ele nasce **pausado**. Para o agendamento diário (às 03:00, horário de São Paulo), abra http://127.0.0.1:8080 e ligue a chave do DAG. Para rodar agora, use **Trigger** (dá para restringir a coleta a `tabelas`, `data_inicio` e `data_fim`).
- O Metabase fica **desligado durante a execução** (cerca de 15 minutos), porque Airflow, Spark e Metabase juntos passam da memória do nó. Com 8 GiB ou mais no Docker, desmarque `pausar_metabase` no Trigger.
- Rodar de novo é seguro: a coleta faz upsert e as camadas são reescritas por inteiro.
- Se você mudar o DAG (`airflow/dags/`), rode `.\scriptsirflow.ps1` de novo: ele publica a versão nova e reinicia o que for preciso.

### Testes

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements-dev.txt      # Linux/macOS: .venv/bin/python
.venv\Scripts\python -m pytest                                   # API, coleta, painéis e DAG do Airflow
.\scripts\spark.ps1 -Acao testar                                 # Bronze, Silver, Gold e qualidade (dentro da imagem do Spark)
```

Os testes marcados "com serviços" usam o Postgres e o MinIO do cluster e são pulados quando ele não está no ar (no pytest local, defina `PGPASSWORD` com a senha do Postgres para que eles rodem; sem ela, 34 testes são pulados).

## Usando no dia a dia

### Desligar e religar (sem perder nada)

O cluster é um container do Docker. Parar e iniciar **mantém os dados, os painéis e as senhas**; não é preciso rodar o `subir` de novo.

```powershell
docker stop olist-control-plane     # desliga e libera memória e portas
docker start olist-control-plane    # religa (com o Docker Desktop aberto)
```

Depois de reiniciar o computador ou o Docker Desktop, rode o `docker start`. Os serviços voltam sozinhos, cada um no seu tempo (medido no computador de desenvolvimento): a **API** em cerca de 1 minuto, o **MinIO** em cerca de 3, e o **Airflow** e o **Metabase** em cerca de **8 minutos**. Enquanto isso, a página não abre: é só esperar.

> `.\scripts\derrubar.ps1` é diferente: **apaga** o cluster e todos os dados dele.

### Links de acesso

| Serviço | Link | Login | O que fazer lá |
|---|---|---|---|
| **Metabase** | [127.0.0.1:3000](http://127.0.0.1:3000) | `admin@olist.local` | Ver o painel |
| **Airflow** | [127.0.0.1:8080](http://127.0.0.1:8080) | `admin` | Agendar e acompanhar o pipeline |
| **Console do MinIO** | [127.0.0.1:9001](http://127.0.0.1:9001) | `olist` | Navegar pelos arquivos das camadas |
| **API** (documentação) | [127.0.0.1:8000/docs](http://127.0.0.1:8000/docs) | sem login | Testar as rotas |
| **API** (saúde) | [127.0.0.1:8000/saude](http://127.0.0.1:8000/saude) | sem login | Ver se está no ar e quantas linhas carregou |
| **Postgres** | `127.0.0.1:5432`, banco `olist` | `postgres` | Consultar pelo DBeaver ou `psql` |

Todas as senhas: `.\scripts\credenciais.ps1` (Linux/macOS: `./scripts/credenciais.sh`). Os endereços só funcionam no próprio computador.

### No Metabase

Entre, abra a coleção **Olist** (ou use a busca) e o painel **"Olist: visão geral"**. As abas:

| Aba | O que mostra |
|---|---|
| **Vendas** | Faturamento, pedidos, ticket médio e frete; evolução por mês; Black Friday; categorias; mapa por estado; receita perdida |
| **Logística** | Prazo real x prometido por estado, atraso por mês e vendedores com mais atraso |
| **Clientes** | Nota média por faixa de atraso e por categoria |
| **Pagamentos** | Participação de cada forma de pagamento e parcelas por faixa de valor |
| **Vendedores** | Ranking e curva ABC |

Alterações feitas à mão nas perguntas criadas pelo projeto são sobrescritas por `.\scripts\metabase.ps1`. Para um gráfico seu, salve com outro nome, ou edite `bi/paineis.py`.

### No Airflow

Abra o DAG **`olist_pipeline`**. A chave ao lado do nome liga o agendamento diário; **Trigger** roda agora. Clique numa execução e numa tarefa para ver o log.

Se http://127.0.0.1:8080 não abrir num cluster criado **antes** de o Airflow entrar no projeto (a porta é definida na criação), use um túnel e mantenha a janela aberta:

```powershell
kubectl --context kind-olist -n olist port-forward svc/airflow-api-server 8080:8080
```

### No MinIO e no Postgres

No console do MinIO, o bucket **`datalake`** tem as pastas `bronze/`, `silver/` e `gold/`, uma pasta por tabela, com arquivos Parquet. Para ver as linhas, consulte o Postgres:

```sql
SELECT mes, SUM(faturamento_com_frete) AS faturamento FROM gold.vendas_mensal GROUP BY mes ORDER BY mes;
SELECT posicao, seller_id, faturamento_sem_frete, curva_abc FROM gold.ranking_vendedores ORDER BY posicao LIMIT 10;
```

### Problemas comuns

| Sintoma | Causa provável | O que fazer |
|---|---|---|
| Nenhum endereço abre | Docker desligado ou cluster parado | Abra o Docker Desktop e rode `docker start olist-control-plane` |
| Só o Metabase não abre | Ainda está iniciando, ou o Airflow o desligou porque o pipeline está rodando | Espere. Se nada estiver rodando e ele não voltar: `kubectl --context kind-olist -n olist scale deployment metabase --replicas=1` |
| `subir` diz que a porta está em uso | Outro programa usa 3000, 5432, 8000, 8080, 9000 ou 9001 | Feche o programa (ou o Postgres instalado no computador) e rode de novo |
| Painel vazio | O pipeline ainda não gravou a Gold | `.\scripts\spark.ps1 -Acao rodar -Job todos` e depois `.\scripts\metabase.ps1` |
| Um job do Spark falhou | Veja a mensagem no log do driver | `kubectl --context kind-olist -n olist logs silver-driver` (troque `silver` pela etapa) |
| Computador lento ou pods reiniciando | Pouca memória para o Docker | Feche outros programas, aumente a memória do Docker, ou suba com `-SemAirflow` |
| Quero ver o que está rodando | — | `kubectl --context kind-olist -n olist get pods` |

## O que tem em cada pasta

```
api/            API FastAPI, os 9 CSVs da Olist (api/dados) e o mapa dos estados (api/mapas)
coleta/         Coletor: lê a API e grava no Postgres (upsert idempotente)
spark/          Jobs PySpark: bronze.py, silver.py, gold.py, qualidade.py, config.py, Dockerfile
airflow/dags/    DAG do Airflow (olist_pipeline.py) e as funções que rodam os jobs no cluster (olist_k8s.py)
bi/             Definição dos painéis (paineis.py) e script que configura o Metabase pela API
sql/            Schemas e a configuração do pipeline (YAML na tabela config_pipeline)
k8s/            Manifestos Kubernetes: API, coleta, SparkApplications, Jobs de apoio
helm/           Valores do Helm: Postgres, MinIO, Spark Operator e Metabase (versões fixadas)
scripts/        subir, derrubar, credenciais, coletar, spark, metabase, airflow (.ps1 e .sh)
tests/          Testes (pytest)
notebooks/      Exploração inicial dos dados
kind-config.yaml, PLANEJAMENTO.md
```

O **PLANEJAMENTO.md** guarda o plano, as decisões e as lições de cada fase.

## Decisões técnicas que valem a pena conhecer

- **Parquet nas camadas** (colunar, compacto, preserva tipos) e **texto YAML na tabela `config_pipeline`** para os parâmetros (período, tabelas, limites de nota): mudar o período não exige reconstruir imagem.
- **Spark 3.5.10** com Hadoop 3.3.4: a combinação mais testada com S3 de terceiros. **MinIO** pelo fork `pgsty/minio` (as imagens oficiais foram removidas dos registries), com versão fixada.
- **Sobrescrever saída no MinIO** falhava na segunda execução com o committer padrão do Hadoop; o job usa o algoritmo 2 do `FileOutputCommitter`, coberto por teste.
- **Nada é descartado antes da Gold:** o que está estranho é marcado (`data_incoerente`, `sem_categoria`). Avaliações repetidas (o mesmo `review_id` em vários pedidos) contam **uma vez** nas médias.
- **Airflow enxuto:** `LocalExecutor` (as tarefas rodam no próprio scheduler, sem Celery nem Redis), sem triggerer, e o histórico no Postgres do projeto. As etapas são jobs do Kubernetes disparados por código próprio (`olist_k8s.py`), reaproveitando os mesmos manifestos que os scripts usam.
- **Memória adaptativa:** `requests` baixos e `limits` altos nos pods. O Metabase só é instalado depois do pipeline, porque Spark e Metabase juntos chegaram a 4,97 GiB no nó do kind (de 5,65 GiB).
- **Mapa dos estados:** a API do Metabase recusa endereços internos por proteção SSRF, então o mapa é cadastrado pela variável `MB_CUSTOM_GEOJSON` no Helm e servido pela própria API do projeto.
- **Segredos nunca vão para o código:** senhas aleatórias em Secrets do Kubernetes, e o Metabase lê a Gold com um usuário só de leitura.

## Limitações e estado de validação

- Desenvolvido e testado no **Windows 11 com Docker Desktop**. Os scripts `.sh` espelham os `.ps1` e foram validados em partes (o `spark.sh` rodou o pipeline completo no Git Bash), mas **não foram executados de ponta a ponta em Linux ou macOS**.
- A subida completa de um cluster novo, num único comando, foi validada **por partes**.
- Os dados são um recorte histórico: não há carga contínua. Ideias para evoluir: carga incremental dia a dia (a API já filtra por data), Delta Lake e análise dos comentários das avaliações.

## Dados e licença

Os dados são o [**Brazilian E-Commerce Public Dataset by Olist**](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), publicado pela **Olist** no Kaggle sob a licença [**CC BY-NC-SA 4.0**](https://creativecommons.org/licenses/by-nc-sa/4.0/) (atribuição, **uso não comercial**, compartilhamento pela mesma licença). Os arquivos estão em `api/dados/` sem alteração. Por causa dessa licença, o uso deste repositório é para fins **educacionais e de portfólio, não comerciais**.

O contorno dos estados (`api/mapas/brasil-estados.geojson`) deriva da malha do IBGE, via o repositório [click_that_hood](https://github.com/codeforamerica/click_that_hood), simplificado por `bi/simplificar_mapa.py`.
