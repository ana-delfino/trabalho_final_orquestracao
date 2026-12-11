"""Grava o dado bruto em Parquet, particionado por pasta."""
import uuid
from pathlib import Path

import pandas as pd

from credito import config


def caminho(fonte: str, **particoes) -> Path:
    pasta = config.DIR_BRONZE / fonte
    for nome, valor in particoes.items():
        pasta /= f"{nome}={valor}"
    return pasta / "dados.parquet"


def gravar(df: pd.DataFrame, destino: Path) -> None:
    """Escreve em um temporário e troca no fim: nunca fica arquivo pela metade."""
    destino.parent.mkdir(parents=True, exist_ok=True)
    temporario = destino.with_name(f".{uuid.uuid4().hex}.parcial")
    df.to_parquet(temporario, index=False)
    temporario.replace(destino)
