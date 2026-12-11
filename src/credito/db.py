"""Acesso ao PostgreSQL."""
import json
from contextlib import contextmanager
from pathlib import Path

from psycopg2.extras import execute_values


class DadoInvalido(Exception):
    """O dado veio errado: tentar de novo não resolve."""


@contextmanager
def transacao(trava: str | None = None):
    """Confirma no fim ou desfaz tudo se houver erro.

    `trava` impede que duas execuções mexam na mesma partição ao mesmo tempo.
    """
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    conexao = PostgresHook(postgres_conn_id="agro").get_conn()
    try:
        with conexao, conexao.cursor() as cur:
            if trava:
                cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (trava,))
            yield cur
    finally:
        conexao.close()


def criar_schema() -> None:
    with transacao("schema") as cur:
        cur.execute((Path(__file__).parent / "schema.sql").read_text(encoding="utf-8"))


def sincronizar(cur, tabela: str, colunas: list[str], chave: list[str], linhas: list[tuple],
                particao: tuple[str, object]) -> dict:
    """Deixa a partição da tabela igual a `linhas`, mexendo só no que mudou."""
    valores = [c for c in colunas if c not in chave]
    iguais = " AND ".join(f"t.{c} = n.{c}" for c in chave)
    cur.execute(f"CREATE TEMP TABLE novos (LIKE {tabela} INCLUDING DEFAULTS) ON COMMIT DROP")
    cur.execute(f"CREATE UNIQUE INDEX ON novos ({', '.join(chave)})")
    execute_values(cur, f"INSERT INTO novos ({', '.join(colunas)}) VALUES %s", linhas, page_size=2000)
    cur.execute("ANALYZE novos")

    col, valor = particao
    cur.execute(f"SELECT count(*) FROM {tabela} WHERE {col} = %s", (valor,))
    antes = cur.fetchone()[0]
    cur.execute(f"DELETE FROM {tabela} t WHERE t.{col} = %s "
                f"AND NOT EXISTS (SELECT 1 FROM novos n WHERE {iguais})", (valor,))
    removidos = cur.rowcount
    cur.execute(f"UPDATE {tabela} t SET {', '.join(f'{c} = n.{c}' for c in valores)}, atualizado_em = now() "
                f"FROM novos n WHERE {iguais} AND ({', '.join('t.' + c for c in valores)}) "
                f"IS DISTINCT FROM ({', '.join('n.' + c for c in valores)})")
    alterados = cur.rowcount
    cur.execute(f"INSERT INTO {tabela} ({', '.join(colunas)}) SELECT {', '.join(colunas)} FROM novos "
                "ON CONFLICT DO NOTHING")
    return {"antes": antes, "novos": cur.rowcount, "alterados": alterados, "removidos": removidos}


def registrar_carga(run_id: str, etapa: str, particao, metricas: dict) -> None:
    with transacao() as cur:
        cur.execute("INSERT INTO ops.cargas (run_id, etapa, particao, metricas) VALUES (%s, %s, %s, %s) "
                    "ON CONFLICT (run_id, etapa, particao) "
                    "DO UPDATE SET metricas = EXCLUDED.metricas, registrado_em = now()",
                    (run_id, etapa, str(particao), json.dumps(metricas, default=str)))


def registrar_alerta(chave: str, tipo: str, mensagem: str) -> None:
    with transacao() as cur:
        cur.execute("INSERT INTO ops.alertas (chave, tipo, mensagem) VALUES (%s, %s, %s) "
                    "ON CONFLICT (chave) DO UPDATE SET mensagem = EXCLUDED.mensagem, criado_em = now()",
                    (chave, tipo, mensagem))
