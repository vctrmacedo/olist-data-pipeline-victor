-- Camada bruta: guarda como veio. Todas as colunas são TEXT, com os nomes originais.
-- Cada tabela tem também raw_id (leitura paralela no Spark), row_hash (detecta mudança
-- no upsert) e coletado_em. Chaves naturais confirmadas em notebooks/01_exploracao.ipynb.
-- Pode ser executado várias vezes.

CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.pedidos (
    raw_id                          BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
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

CREATE TABLE IF NOT EXISTS raw.itens (
    raw_id                BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    order_id              TEXT,
    order_item_id         TEXT,
    product_id            TEXT,
    seller_id             TEXT,
    shipping_limit_date   TEXT,
    price                 TEXT,
    freight_value         TEXT,
    row_hash              TEXT,
    coletado_em           TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (order_id, order_item_id)
);

CREATE TABLE IF NOT EXISTS raw.pagamentos (
    raw_id                 BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    order_id               TEXT,
    payment_sequential     TEXT,
    payment_type           TEXT,
    payment_installments   TEXT,
    payment_value          TEXT,
    row_hash               TEXT,
    coletado_em            TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (order_id, payment_sequential)
);

CREATE TABLE IF NOT EXISTS raw.avaliacoes (
    raw_id                    BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    review_id                 TEXT,
    order_id                  TEXT,
    review_score              TEXT,
    review_comment_title      TEXT,
    review_comment_message    TEXT,
    review_creation_date      TEXT,
    review_answer_timestamp   TEXT,
    row_hash                  TEXT,
    coletado_em               TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (review_id, order_id)
);

CREATE TABLE IF NOT EXISTS raw.clientes (
    raw_id                     BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    customer_id                TEXT PRIMARY KEY,
    customer_unique_id         TEXT,
    customer_zip_code_prefix   TEXT,
    customer_city              TEXT,
    customer_state             TEXT,
    row_hash                   TEXT,
    coletado_em                TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.vendedores (
    raw_id                   BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    seller_id                TEXT PRIMARY KEY,
    seller_zip_code_prefix   TEXT,
    seller_city              TEXT,
    seller_state             TEXT,
    row_hash                 TEXT,
    coletado_em              TIMESTAMP DEFAULT NOW()
);

-- Os nomes product_name_lenght e product_description_lenght são os originais (com erro de
-- digitação); a Silver renomeia.
CREATE TABLE IF NOT EXISTS raw.produtos (
    raw_id                       BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    product_id                   TEXT PRIMARY KEY,
    product_category_name        TEXT,
    product_name_lenght          TEXT,
    product_description_lenght   TEXT,
    product_photos_qty           TEXT,
    product_weight_g             TEXT,
    product_length_cm            TEXT,
    product_height_cm            TEXT,
    product_width_cm             TEXT,
    row_hash                     TEXT,
    coletado_em                  TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.categorias (
    raw_id                         BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    product_category_name          TEXT PRIMARY KEY,
    product_category_name_english  TEXT,
    row_hash                       TEXT,
    coletado_em                    TIMESTAMP DEFAULT NOW()
);

-- Sem chave natural (um CEP tem vários registros): a coleta apaga e recarrega a tabela.
CREATE TABLE IF NOT EXISTS raw.geolocalizacao (
    raw_id                        BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    geolocation_zip_code_prefix   TEXT,
    geolocation_lat               TEXT,
    geolocation_lng               TEXT,
    geolocation_city              TEXT,
    geolocation_state             TEXT,
    row_hash                      TEXT,
    coletado_em                   TIMESTAMP DEFAULT NOW()
);

-- Registro de cada coleta: tabela, dia coletado, linhas e status.
CREATE TABLE IF NOT EXISTS controle_coleta (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tabela         TEXT NOT NULL,
    data_coletada  DATE,
    linhas         BIGINT,
    status         TEXT NOT NULL,
    mensagem       TEXT,
    iniciado_em    TIMESTAMP DEFAULT NOW(),
    finalizado_em  TIMESTAMP
);
