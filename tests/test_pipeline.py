from datetime import date

import pandas as pd
import pytest

from credito import config, ibge, safra, sicor
from credito.db import DadoInvalido


def credito(**troca):
    linha = {"nomeProduto": '"SOJA"', "MesEmissao": "09", "AnoEmissao": "2025", "cdPrograma": "0999",
             "cdSubPrograma": "0", "cdFonteRecurso": "0201", "cdTipoSeguro": "9", "cdModalidade": "01",
             "codIbge": "5107925", "VlCusteio": 1000.0, "AreaCusteio": 10.0}
    return {**linha, **troca}


@pytest.mark.parametrize("dia, esperado", [
    (date(2025, 6, 30), 2024), (date(2025, 7, 1), 2025), (date(2026, 1, 1), 2025)])
def test_safra_comeca_em_julho(dia, esperado):
    assert safra.da_data(dia) == esperado


def test_meses_da_safra_nao_passam_de_hoje():
    assert safra.meses(2024, date(2026, 12, 10)) == [
        "2024-07", "2024-08", "2024-09", "2024-10", "2024-11", "2024-12",
        "2025-01", "2025-02", "2025-03", "2025-04", "2025-05", "2025-06"]
    assert safra.meses(2026, date(2026, 8, 5)) == ["2026-07", "2026-08"]


def test_ano_da_pam_usa_o_ultimo_publicado():
    assert safra.ano_pam(2024, 2025) == 2025
    assert safra.ano_pam(2026, 2025) == 2025


def test_mes_recente():
    assert safra.mes_recente("2026-12", date(2027, 1, 5))
    assert not safra.mes_recente("2026-11", date(2027, 1, 5))


def test_sicor_filtra_culturas_e_tira_aspas():
    df = sicor.limpar(pd.DataFrame([credito(), credito(nomeProduto='"BOVINOS"')]), "2025-09")
    assert df.cultura.tolist() == ["soja"]
    assert df.safra.tolist() == [2025]


def test_sicor_soma_linhas_com_a_mesma_chave():
    df = sicor.limpar(pd.DataFrame([credito(), credito(VlCusteio=500.0)]), "2025-09")
    assert df.valor.tolist() == [1500.0]


@pytest.mark.parametrize("troca", [{"VlCusteio": -1}, {"AreaCusteio": None}, {"codIbge": "51079"},
                                   {"MesEmissao": "08"}])
def test_sicor_recusa_dado_invalido(troca):
    with pytest.raises(DadoInvalido):
        sicor.limpar(pd.DataFrame([credito(**troca)]), "2025-09")


def test_sicor_aceita_mes_vazio():
    assert sicor.limpar(pd.DataFrame(), "2026-12").empty


def pam(valores, municipio="5107925"):
    return pd.DataFrame([{"V": v, "D1C": municipio, "D2C": c, "D3C": "2025", "D4C": "40124"}
                         for c, v in zip(config.VARIAVEIS_PAM, valores)])


def test_pam_interpreta_simbolos_do_ibge():
    df = ibge.limpar(pd.concat([pam(["100", "100", "...", "X", "50"]),
                                pam(["-"] * 5, "1100015")]), 2025)
    assert df.cod_ibge.tolist() == ["5107925"]  # quem não planta sai
    assert df.area_plantada_ha.tolist() == [100] and df.producao_t.isna().all()


def test_pam_recusa_ano_trocado():
    with pytest.raises(DadoInvalido):
        ibge.limpar(pam(["1"] * 5), 2024)


def test_dags_carregam_sem_erro():
    from airflow.models import DagBag
    bag = DagBag("/opt/airflow/dags", include_examples=False)
    assert not bag.import_errors
    assert set(bag.dags) == {"credito_rural_historico", "credito_rural_semanal"}
