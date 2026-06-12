-- 1. Création de la table d'atterrissage (Landing / Raw)
CREATE OR REPLACE TABLE CRYPTO_RAW_STREAM (
    INGEST_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    SRC_DATA VARIANT
);

-- 2. Création de la vue d'exposition (Clean / Analytics)
-- C'est ici que ton expertise Snowflake brille en typant proprement le JSON
CREATE OR REPLACE VIEW VW_CRYPTO_TRADES AS
SELECT
    INGEST_TIMESTAMP,
    SRC_DATA:trade_id::NUMBER AS TRADE_ID,
    SRC_DATA:pair::VARCHAR AS TRADING_PAIR,
    SRC_DATA:price::FLOAT AS TRADE_PRICE,
    SRC_DATA:volume::FLOAT AS TRADE_VOLUME,
    SRC_DATA:side::VARCHAR AS TRADE_SIDE,
    SRC_DATA:timestamp::TIMESTAMP_TZ AS TRANSACTION_TIME
FROM CRYPTO_RAW_STREAM;