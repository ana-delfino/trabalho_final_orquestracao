CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ops;

-- SILVER: limpo, tipado e sem duplicatas
CREATE TABLE IF NOT EXISTS silver.municipios (
    cod_ibge char(7) PRIMARY KEY, nome text NOT NULL, uf char(2) NOT NULL);

CREATE TABLE IF NOT EXISTS silver.custeio (
    mes date, cod_ibge char(7), cultura text, programa text, subprograma text,
    fonte text, tipo_seguro text, modalidade text,
    safra int NOT NULL, valor numeric(16,2) NOT NULL CHECK (valor >= 0),
    area_ha numeric(14,2) NOT NULL CHECK (area_ha >= 0),
    atualizado_em timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (mes, cod_ibge, cultura, programa, subprograma, fonte, tipo_seguro, modalidade));
CREATE INDEX IF NOT EXISTS custeio_safra ON silver.custeio (safra);

CREATE TABLE IF NOT EXISTS silver.pam (
    ano int, cod_ibge char(7), cultura text,
    area_plantada_ha numeric, area_colhida_ha numeric, producao_t numeric,
    produtividade_kg_ha numeric, valor_producao_mil numeric,
    atualizado_em timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (ano, cod_ibge, cultura));

-- GOLD: crédito e produção lado a lado
CREATE TABLE IF NOT EXISTS gold.credito_producao (
    safra int, cod_ibge char(7), cultura text, ano_pam int NOT NULL, provisorio boolean NOT NULL,
    valor_financiado numeric(16,2) NOT NULL, area_financiada_ha numeric(14,2) NOT NULL,
    area_plantada_ha numeric, producao_t numeric, produtividade_kg_ha numeric, valor_producao numeric,
    PRIMARY KEY (safra, cod_ibge, cultura));

-- OPS: controle e histórico das execuções
CREATE TABLE IF NOT EXISTS ops.pam_versoes (
    ano int PRIMARY KEY, versao text NOT NULL, atualizado_em timestamptz NOT NULL DEFAULT now());

CREATE TABLE IF NOT EXISTS ops.gold_versoes (
    safra int PRIMARY KEY, ano_pam int NOT NULL, versao_pam text NOT NULL,
    construido_em timestamptz NOT NULL DEFAULT now());

CREATE TABLE IF NOT EXISTS ops.cargas (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, run_id text NOT NULL, etapa text NOT NULL,
    particao text NOT NULL, metricas jsonb NOT NULL, registrado_em timestamptz NOT NULL DEFAULT now(),
    UNIQUE (run_id, etapa, particao));

CREATE TABLE IF NOT EXISTS ops.alertas (
    chave text PRIMARY KEY, tipo text NOT NULL, mensagem text NOT NULL,
    criado_em timestamptz NOT NULL DEFAULT now());

-- Indicadores por safra, município e cultura
CREATE OR REPLACE VIEW gold.vw_indicadores AS
WITH base AS (
    SELECT g.*, m.nome AS municipio, m.uf,
           g.valor_financiado / NULLIF(g.area_plantada_ha, 0) AS credito_por_ha,
           g.valor_financiado / NULLIF(g.valor_producao, 0) AS alavancagem,
           g.area_financiada_ha / NULLIF(g.area_plantada_ha, 0) AS area_coberta,
           g.produtividade_kg_ha / NULLIF(h.media, 0) - 1 AS variacao_produtividade
    FROM gold.credito_producao g
    JOIN silver.municipios m USING (cod_ibge)
    LEFT JOIN LATERAL (  -- produtividade média dos 3 anos anteriores (exige ao menos 2)
        SELECT CASE WHEN count(*) >= 2 THEN avg(p.produtividade_kg_ha) END AS media
        FROM silver.pam p
        WHERE p.cod_ibge = g.cod_ibge AND p.cultura = g.cultura
          AND p.ano BETWEEN g.ano_pam - 3 AND g.ano_pam - 1 AND p.produtividade_kg_ha > 0
    ) h ON true
), comparavel AS (  -- fora: lavouras muito pequenas e quem não tomou crédito
    SELECT safra, cod_ibge, cultura,
           percent_rank() OVER (PARTITION BY safra, cultura ORDER BY alavancagem) AS posicao
    FROM base
    WHERE area_plantada_ha >= 100 AND valor_financiado > 0 AND alavancagem IS NOT NULL
)
SELECT b.safra || '/' || b.safra + 1 AS safra, b.provisorio, b.uf, b.municipio, b.cod_ibge, b.cultura,
       b.valor_financiado, b.area_financiada_ha, b.area_plantada_ha, b.produtividade_kg_ha,
       b.valor_producao, round(b.credito_por_ha, 2) AS credito_por_ha,
       round(b.alavancagem * 100, 1) AS alavancagem_pct,
       round(b.area_coberta * 100, 1) AS area_coberta_pct,
       round(b.variacao_produtividade * 100, 1) AS variacao_produtividade_pct,
       CASE WHEN c.posicao IS NULL THEN 'não avaliado'
            WHEN c.posicao >= 0.75 AND b.variacao_produtividade <= -0.10 THEN 'alto'
            WHEN c.posicao >= 0.75 OR b.variacao_produtividade <= -0.10 THEN 'atenção'
            ELSE 'normal' END AS risco
FROM base b LEFT JOIN comparavel c USING (safra, cod_ibge, cultura);

-- Concentração do crédito por safra e cultura
CREATE OR REPLACE VIEW gold.vw_concentracao AS
WITH c AS (
    SELECT safra, cultura, uf, risco, valor_financiado, provisorio,
           valor_financiado / NULLIF(sum(valor_financiado) OVER w, 0) AS fatia,
           row_number() OVER (PARTITION BY safra, cultura ORDER BY valor_financiado DESC) AS posicao
    FROM gold.vw_indicadores WINDOW w AS (PARTITION BY safra, cultura)
)
SELECT safra, cultura, bool_or(provisorio) AS provisorio,
       round(sum(valor_financiado) / 1e6, 1) AS credito_milhoes,
       count(*) FILTER (WHERE valor_financiado > 0) AS municipios_com_credito,
       round(sum(fatia) FILTER (WHERE posicao <= 10) * 100, 1) AS fatia_10_maiores_pct,
       round(sum(fatia * fatia) * 10000, 1) AS hhi,
       round(coalesce(sum(fatia) FILTER (WHERE risco = 'alto'), 0) * 100, 1) AS fatia_risco_alto_pct
FROM c GROUP BY safra, cultura;
