"""Cada execução é uma safra encerrada (julho a junho).

O `catchup` carrega sozinho todas as safras desde 2023/2024. Para reprocessar só uma,
basta limpar (*Clear*) a execução dela.
"""
import pendulum
from airflow.decorators import dag, task

import comum


@dag(
    dag_id="credito_rural_historico",
    description="Uma execução por safra encerrada",
    doc_md=__doc__,
    schedule="0 0 1 7 *",
    start_date=pendulum.datetime(2023, 7, 1, tz=comum.FUSO),
    catchup=True,
    max_active_runs=2,
    default_args=comum.PADRAO,
    tags=["credito-rural"],
)
def historico():
    @task
    def identificar_safra(data_interval_start=None) -> list[int]:
        from credito import safra
        s = safra.da_data(data_interval_start.in_timezone(comum.FUSO).date())
        print(f"Safra {safra.nome(s)}")
        return [s]

    @task
    def listar_anos(safras: list[int]) -> list[int]:
        from credito import ibge, safra
        ultimo = ibge.ultimo_ano()
        # Anos anteriores entram como base de comparação da produtividade.
        return sorted({safra.ano_pam(s, ultimo) - n for s in safras for n in range(4)})

    inicio = comum.preparar()
    safras = identificar_safra()
    inicio >> safras
    credito = comum.credito.expand(mes=comum.listar_meses(safras))
    producao = comum.producao.expand(ano=listar_anos(safras))
    [credito, producao] >> comum.gold_safra.expand(safra=safras)


historico()
