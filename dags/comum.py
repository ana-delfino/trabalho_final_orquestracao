"""Configuração e tarefas compartilhadas pelas DAGs."""
from datetime import timedelta
from functools import wraps

import pendulum
from airflow.decorators import task, task_group
from airflow.exceptions import AirflowException, AirflowFailException

from credito import alertas

FUSO = "America/Sao_Paulo"

PADRAO = {
    "owner": "ana.delfino",
    "retries": 4,
    "retry_delay": timedelta(seconds=20),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(seconds=60),
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": alertas.ao_falhar,
    "on_retry_callback": alertas.ao_repetir,
}


def hoje():
    return pendulum.now(FUSO).date()


def sem_retry_se_invalido(funcao):
    """Dado ruim não melhora com nova tentativa: falha na hora."""
    @wraps(funcao)
    def envolvida(*args, **kwargs):
        from credito.db import DadoInvalido
        try:
            return funcao(*args, **kwargs)
        except DadoInvalido as erro:
            raise AirflowFailException(str(erro)) from erro
    return envolvida


@task
@sem_retry_se_invalido
def preparar():
    from credito import db, ibge
    db.criar_schema()
    ibge.carregar_municipios()


@task
def listar_meses(safras: list[int]) -> list[str]:
    from credito import safra
    return [m for s in safras for m in safra.meses(s, hoje())]


# O pool limita as consultas somando todas as DAGs: com muitas ao mesmo tempo, a API do
# Banco Central devolve erro 500.
@task(pool="api_banco_central", retries=6, map_index_template="{{ rotulo }}")
@sem_retry_se_invalido
def bronze_sicor(mes: str, params=None, ti=None) -> str:
    from airflow.operators.python import get_current_context
    from credito import sicor
    get_current_context()["rotulo"] = mes
    if params.get("simular_falha") and ti.map_index == 0 and ti.try_number == 1:
        raise AirflowException("Falha simulada: o Banco Central não respondeu")
    sicor.extrair(mes, hoje())
    return mes


@task(map_index_template="{{ rotulo }}")
@sem_retry_se_invalido
def silver_sicor(mes: str, run_id=None):
    from airflow.operators.python import get_current_context
    from credito import db, sicor
    get_current_context()["rotulo"] = mes
    db.registrar_carga(run_id, "silver_sicor", mes, sicor.carregar(mes))


@task(max_active_tis_per_dag=2, map_index_template="{{ rotulo }}")
def bronze_pam(ano: int) -> int:
    from airflow.operators.python import get_current_context
    from credito import ibge
    get_current_context()["rotulo"] = str(ano)
    ibge.extrair(ano)
    return ano


@task(map_index_template="{{ rotulo }}")
@sem_retry_se_invalido
def silver_pam(ano: int, run_id=None):
    from airflow.operators.python import get_current_context
    from credito import db, ibge
    get_current_context()["rotulo"] = str(ano)
    db.registrar_carga(run_id, "silver_pam", ano, ibge.carregar(ano))


@task_group
def credito(mes):
    silver_sicor(bronze_sicor(mes))


@task_group
def producao(ano):
    silver_pam(bronze_pam(ano))


@task(map_index_template="{{ rotulo }}")
@sem_retry_se_invalido
def gold_safra(safra: int, run_id=None):
    from airflow.operators.python import get_current_context
    from credito import db, gold, safra as calendario
    get_current_context()["rotulo"] = calendario.nome(safra)
    db.registrar_carga(run_id, "gold", safra, gold.montar(safra))
