-- Schema da Gold: o PySpark grava aqui uma cópia das tabelas Gold (fase 6), e o Metabase lê daqui.
-- As tabelas são criadas pelo próprio job (a estrutura vem do DataFrame).
-- Pode ser executado várias vezes.

CREATE SCHEMA IF NOT EXISTS gold;
