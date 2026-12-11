"""Produção agrícola (PAM) e municípios, do IBGE."""
import hashlib
import logging

import pandas as pd
import requests
from psycopg2.extras import execute_values

from credito import bronze, config
from credito.db import DadoInvalido, registrar_alerta, sincronizar, transacao

log = logging.getLogger(__name__)

VALORES = list(config.VARIAVEIS_PAM.values())


def _json(url: str):
    resp = requests.get(url, timeout=(15, 120))
    resp.raise_for_status()
    return resp.json()


def carregar_municipios() -> int:
    dados = _json(f"{config.IBGE_URL}/v1/localidades/municipios?view=nivelado")
    linhas = [(str(d["municipio-id"]), d["municipio-nome"], d["UF-sigla"]) for d in dados]
    with transacao("municipios") as cur:
        execute_values(cur, "INSERT INTO silver.municipios (cod_ibge, nome, uf) VALUES %s ON CONFLICT (cod_ibge) "
                            "DO UPDATE SET nome = EXCLUDED.nome, uf = EXCLUDED.uf", linhas)
    return len(linhas)


def ultimo_ano() -> int:
    """Último ano que o IBGE já publicou."""
    return int(_json(f"{config.IBGE_URL}/v3/agregados/5457/metadados")["periodicidade"]["fim"])


def extrair(ano: int) -> int:
    """Uma consulta por cultura, para ficar abaixo do limite de 100 mil valores da API."""
    partes = []
    for _, categoria in config.CULTURAS.values():
        url = (f"{config.SIDRA_URL}/t/5457/n6/all/v/{','.join(config.VARIAVEIS_PAM)}/p/{ano}"
               f"/c782/{categoria}/f/c/h/n?formato=json")
        partes.append(pd.DataFrame(_json(url)))
    df = pd.concat(partes, ignore_index=True)
    bronze.gravar(df, bronze.caminho("pam", ano=ano))
    return len(df)


def limpar(bruto: pd.DataFrame, ano: int) -> pd.DataFrame:
    faltando = {"V", "D1C", "D2C", "D3C", "D4C"} - set(bruto.columns)
    if faltando or not (bruto.D3C == str(ano)).all():
        raise DadoInvalido(f"PAM {ano}: formato inesperado")
    culturas = {cat: nome for nome, (_, cat) in config.CULTURAS.items()}
    # No IBGE, "-" é zero de verdade; "..." e "X" são valores não disponíveis.
    valor = pd.to_numeric(bruto.V.replace("-", "0"), errors="coerce")
    df = pd.DataFrame({"cod_ibge": bruto.D1C, "cultura": bruto.D4C.map(culturas),
                       "variavel": bruto.D2C.map(config.VARIAVEIS_PAM), "valor": valor})
    df = df.pivot(index=["cod_ibge", "cultura"], columns="variavel", values="valor").reset_index()
    df = df[df.area_plantada_ha > 0]
    return df.assign(ano=ano)[["ano", "cod_ibge", "cultura", *VALORES]].sort_values(
        ["cod_ibge", "cultura"], ignore_index=True)


def carregar(ano: int) -> dict:
    """Leva um ano da bronze para a silver e percebe retificações do IBGE."""
    df = limpar(pd.read_parquet(bronze.caminho("pam", ano=ano)), ano)
    if len(df) < 1000:
        raise DadoInvalido(f"PAM {ano}: só {len(df)} registros")
    versao = hashlib.sha256(df.to_csv(index=False).encode()).hexdigest()[:16]
    linhas = [tuple(l) for l in df.astype(object).where(df.notna(), None).itertuples(index=False)]
    with transacao(f"pam/{ano}") as cur:
        resumo = sincronizar(cur, "silver.pam", list(df.columns), ["ano", "cod_ibge", "cultura"],
                             linhas, ("ano", ano))
        cur.execute("SELECT versao FROM ops.pam_versoes WHERE ano = %s", (ano,))
        anterior = cur.fetchone()
        cur.execute("INSERT INTO ops.pam_versoes (ano, versao) VALUES (%s, %s) ON CONFLICT (ano) DO UPDATE "
                    "SET versao = EXCLUDED.versao, atualizado_em = now()", (ano, versao))
    if anterior and anterior[0] != versao:
        registrar_alerta(f"retificacao/{ano}/{versao}", "retificacao",
                         f"O IBGE alterou a PAM {ano}: {resumo}")
    return {**resumo, "versao": versao}
