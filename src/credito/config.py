"""Parâmetros do projeto em um só lugar."""
import os
from pathlib import Path

SICOR_URL = "https://olinda.bcb.gov.br/olinda/servico/SICOR/versao/v2/odata"
SIDRA_URL = "https://apisidra.ibge.gov.br/values"
IBGE_URL = "https://servicodados.ibge.gov.br/api"

DIR_BRONZE = Path(os.getenv("DIR_BRONZE", "/opt/airflow/bronze"))
FUSO = "America/Sao_Paulo"

# Cultura -> (nome no SICOR, categoria na PAM/IBGE)
CULTURAS = {
    "soja": ("SOJA", "40124"),
    "milho": ("MILHO", "40122"),
    "café": ("CAFÉ", "40139"),
    "algodão": ("ALGODÃO", "40099"),
    "arroz": ("ARROZ", "40102"),
    "trigo": ("TRIGO", "40127"),
}

# Colunas da tabela 5457 do SIDRA
VARIAVEIS_PAM = {"8331": "area_plantada_ha", "216": "area_colhida_ha", "214": "producao_t",
                 "112": "produtividade_kg_ha", "215": "valor_producao_mil"}

# Limites das validações
TOLERANCIA_REMOCAO = 0.20   # parte dos registros de um mês que uma nova carga pode apagar
COBERTURA_MINIMA = 0.90     # parte do crédito que precisa casar com área plantada no IBGE
