"""Toda segunda: atualiza a safra atual e a anterior e procura retificações do IBGE.

Se o IBGE alterar um ano antigo, só a safra afetada é refeita.
"""
import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param

import comum


@dag(
    dag_id="credito_rural_semanal",
    description="Safra atual, safra anterior e retificações do IBGE",
    doc_md=__doc__,
    schedule="0 6 * * 1",
    start_date=pendulum.datetime(2026, 1, 1, tz=comum.FUSO),
    catchup=False,
    max_active_runs=1,
    default_args=comum.PADRAO,
    params={"simular_falha": Param(False, type="boolean",
                                   description="Falha a 1ª tentativa de um download, para demonstrar o retry")},
    tags=["credito-rural"],
)
def semanal():
    @task
    def safras_em_aberto() -> list[int]:
        from credito import safra
        atual = safra.da_data(comum.hoje())
        return [atual - 1, atual]

    @task
    def listar_anos(safras: list[int]) -> list[int]:
        """Todos os anos já em uso, para perceber retificações."""
        from credito import ibge
        from credito.db import transacao
        ultimo = ibge.ultimo_ano()
        with transacao() as cur:
            cur.execute("SELECT ano FROM ops.pam_versoes")
            conhecidos = {l[0] for l in cur.fetchall()}
        return sorted(conhecidos | {ultimo - n for n in range(4)})

    @task
    def safras_a_montar(safras: list[int]) -> list[int]:
        from credito import gold
        afetadas = gold.desatualizadas()
        print(f"Safras com PAM alterada: {afetadas or 'nenhuma'}")
        return sorted(set(safras) | set(afetadas))

    inicio = comum.preparar()
    safras = safras_em_aberto()
    inicio >> safras
    credito = comum.credito.expand(mes=comum.listar_meses(safras))
    producao = comum.producao.expand(ano=listar_anos(safras))
    a_montar = safras_a_montar(safras)
    [credito, producao] >> a_montar
    comum.gold_safra.expand(safra=a_montar)


semanal()
