-- Configuração do pipeline: o texto do YAML fica numa coluna do banco.
-- Pode ser executado várias vezes: não sobrescreve uma configuração já alterada.

CREATE TABLE IF NOT EXISTS config_pipeline (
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
')
ON CONFLICT (pipeline) DO NOTHING;
