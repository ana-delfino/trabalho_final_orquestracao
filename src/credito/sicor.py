"""Crédito rural de custeio por município e produto (Banco Central, SICOR)."""
import logging
from datetime import date

import pandas as pd
import requests

from credito import bronze, config, safra as calendario
from credito.db import DadoInvalido, sincronizar, transacao

log = logging.getLogger(__name__)

LIMITE = 500_000
COLUNAS = ["nomeProduto", "MesEmissao", "AnoEmissao", "cdPrograma", "cdSubPrograma", "cdFonteRecurso",
           "cdTipoSeguro", "cdModalidade", "codIbge", "VlCusteio", "AreaCusteio"]
CHAVE = ["mes", "cod_ibge", "cultura", "programa", "subprograma", "fonte", "tipo_seguro", "modalidade"]


def _caminho(mes: str):
    ano, m = map(int, mes.split("-"))
    inicio = calendario.da_data(date(ano, m, 1))
    return bronze.caminho("sicor", safra=f"{inicio}-{inicio + 1}", mes=mes)


def extrair(mes: str, hoje: date) -> int:
    """Baixa um mês inteiro para a bronze."""
    ano, m = mes.split("-")
    # URL montada à mão: a API recusa aspas codificadas (%27).
    url = (f"{config.SICOR_URL}/CusteioMunicipioProduto?$format=json&$top={LIMITE}"
           f"&$filter=AnoEmissao%20eq%20'{ano}'%20and%20MesEmissao%20eq%20'{m}'")
    resp = requests.get(url, timeout=(15, 180))
    resp.raise_for_status()
    # Em erro, a API às vezes responde texto; o json() falha e o Airflow tenta de novo.
    dados = resp.json()["value"]
    if len(dados) >= LIMITE:
        raise DadoInvalido(f"{mes}: resposta no limite de {LIMITE} linhas, pode estar cortada")
    if not dados and not calendario.mes_recente(mes, hoje):
        raise OSError(f"{mes}: a API não devolveu nada para um mês já encerrado")

    df = pd.DataFrame(dados)
    if not df.empty and (faltando := set(COLUNAS) - set(df.columns)):
        raise DadoInvalido(f"O Banco Central mudou o formato: faltam {sorted(faltando)}")
    bronze.gravar(df, _caminho(mes))
    log.info("%s: %d linhas", mes, len(df))
    return len(df)


def limpar(bruto: pd.DataFrame, mes: str) -> pd.DataFrame:
    """Mantém as culturas do projeto, padroniza nomes e valida cada campo."""
    colunas = CHAVE + ["safra", "valor", "area_ha"]
    if bruto.empty:
        return pd.DataFrame(columns=colunas)
    culturas = {sicor: nome for nome, (sicor, _) in config.CULTURAS.items()}
    # O nome do produto vem com aspas dentro do texto: "SOJA"
    df = bruto.assign(cultura=bruto.nomeProduto.str.strip('" ').map(culturas)).dropna(subset=["cultura"])
    ano, m = map(int, mes.split("-"))

    if not ((df.AnoEmissao.astype(int) == ano) & (df.MesEmissao.astype(int) == m)).all():
        raise DadoInvalido(f"{mes}: a API devolveu registros de outro mês")
    if not df.codIbge.str.fullmatch(r"\d{7}").all():
        raise DadoInvalido(f"{mes}: código de município inválido")
    valor, area = pd.to_numeric(df.VlCusteio), pd.to_numeric(df.AreaCusteio)
    if valor.isna().any() or area.isna().any() or (valor < 0).any() or (area < 0).any():
        raise DadoInvalido(f"{mes}: valor ou área ausente ou negativo")

    df = pd.DataFrame({
        "mes": date(ano, m, 1), "cod_ibge": df.codIbge, "cultura": df.cultura, "programa": df.cdPrograma,
        "subprograma": df.cdSubPrograma, "fonte": df.cdFonteRecurso, "tipo_seguro": df.cdTipoSeguro,
        "modalidade": df.cdModalidade, "safra": calendario.da_data(date(ano, m, 1)),
        "valor": valor, "area_ha": area})
    # Linhas com a mesma chave são parcelas do mesmo total: somam.
    return df.groupby(CHAVE + ["safra"], as_index=False)[["valor", "area_ha"]].sum()[colunas]


def carregar(mes: str) -> dict:
    """Leva um mês da bronze para a silver."""
    df = limpar(pd.read_parquet(_caminho(mes)), mes)
    linhas = [tuple(l) for l in df.round({"valor": 2, "area_ha": 2}).astype(object).itertuples(index=False)]
    particao = date.fromisoformat(f"{mes}-01")
    with transacao(f"sicor/{mes}") as cur:
        resumo = sincronizar(cur, "silver.custeio", list(df.columns), CHAVE, linhas, ("mes", particao))
        if resumo["removidos"] > config.TOLERANCIA_REMOCAO * resumo["antes"]:
            # A exceção desfaz a transação: nada é apagado.
            raise DadoInvalido(f"{mes}: a carga apagaria {resumo['removidos']} de {resumo['antes']} registros")
    return resumo
