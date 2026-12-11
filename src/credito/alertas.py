"""Callbacks de ciclo de vida das tarefas."""
import logging

from credito import db

log = logging.getLogger(__name__)


def _gravar(contexto, tipo: str) -> None:
    ti = contexto["task_instance"]
    nome = f"{ti.dag_id}.{ti.task_id}" + (f"[{ti.map_index}]" if ti.map_index >= 0 else "")
    mensagem = f"{nome} (tentativa {ti.try_number}): {contexto.get('exception')}"
    log.warning("%s: %s", tipo, mensagem)
    try:
        db.registrar_alerta(f"{tipo}/{nome}/{ti.run_id}", tipo, mensagem[:1000])
    except Exception:  # um alerta que falha não pode derrubar o pipeline
        log.exception("Não foi possível gravar o alerta")


def ao_falhar(contexto) -> None:
    _gravar(contexto, "falha")


def ao_repetir(contexto) -> None:
    _gravar(contexto, "nova_tentativa")
