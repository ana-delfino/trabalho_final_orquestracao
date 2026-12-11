"""Calendário agrícola. A safra é identificada pelo ano em que começa: 2024 = safra 2024/2025."""
from datetime import date


def da_data(d: date) -> int:
    """A safra vai de julho a junho."""
    return d.year if d.month >= 7 else d.year - 1


def nome(safra: int) -> str:
    return f"{safra}/{safra + 1}"


def meses(safra: int, hoje: date) -> list[str]:
    """Meses (AAAA-MM) da safra que já começaram."""
    todos = [(safra, m) for m in range(7, 13)] + [(safra + 1, m) for m in range(1, 7)]
    return [f"{a}-{m:02d}" for a, m in todos if (a, m) <= (hoje.year, hoje.month)]


def ano_pam(safra: int, ultimo_publicado: int) -> int:
    """A safra 2024/2025 é colhida em 2025. Se esse ano ainda não saiu, usa o último publicado."""
    return min(safra + 1, ultimo_publicado)


def mes_recente(mes: str, hoje: date) -> bool:
    """Mês atual ou anterior: o Banco Central pode ainda não ter publicado."""
    ano, m = map(int, mes.split("-"))
    return (hoje.year * 12 + hoje.month) - (ano * 12 + m) <= 1
