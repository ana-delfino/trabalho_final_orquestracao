"""Cruza crédito e produção agrícola, uma safra por vez."""
from credito import config, safra as calendario
from credito.db import DadoInvalido, transacao


def desatualizadas() -> list[int]:
    """Safras cuja PAM mudou (ou foi publicada) depois que a gold foi montada."""
    with transacao() as cur:
        cur.execute("""
            SELECT g.safra FROM ops.gold_versoes g
            JOIN ops.pam_versoes p
              ON p.ano = least(g.safra + 1, (SELECT max(ano) FROM ops.pam_versoes))
            WHERE p.ano <> g.ano_pam OR p.versao <> g.versao_pam ORDER BY 1""")
        return [l[0] for l in cur.fetchall()]


def montar(safra: int) -> dict:
    """Refaz a safra inteira em uma transação: ou troca tudo, ou nada."""
    with transacao(f"gold/{safra}") as cur:
        cur.execute("SELECT max(ano) FROM ops.pam_versoes")
        ultimo = cur.fetchone()[0]
        if ultimo is None:
            raise DadoInvalido("A PAM ainda não foi carregada")
        ano = calendario.ano_pam(safra, ultimo)
        cur.execute("SELECT versao FROM ops.pam_versoes WHERE ano = %s", (ano,))
        achado = cur.fetchone()
        if achado is None:
            raise DadoInvalido(f"A PAM {ano} ainda não foi carregada")

        cur.execute("DELETE FROM gold.credito_producao WHERE safra = %s", (safra,))
        cur.execute("""
            INSERT INTO gold.credito_producao
            WITH credito AS (
                SELECT cod_ibge, cultura, sum(valor) AS valor, sum(area_ha) AS area
                FROM silver.custeio WHERE safra = %(safra)s GROUP BY 1, 2
            ), producao AS (
                SELECT * FROM silver.pam WHERE ano = %(ano)s
            )
            SELECT %(safra)s, cod_ibge, cultura, %(ano)s, %(provisorio)s,
                   coalesce(c.valor, 0), coalesce(c.area, 0), p.area_plantada_ha, p.producao_t,
                   p.produtividade_kg_ha, p.valor_producao_mil * 1000
            FROM credito c FULL JOIN producao p USING (cod_ibge, cultura)""",
                    {"safra": safra, "ano": ano, "provisorio": ano < safra + 1})
        linhas = cur.rowcount

        # Validações: se uma falhar, a exceção desfaz tudo e a gold anterior permanece.
        cur.execute("SELECT coalesce(sum(valor), 0) FROM silver.custeio WHERE safra = %s", (safra,))
        total_silver = cur.fetchone()[0]
        cur.execute("SELECT coalesce(sum(valor_financiado), 0), "
                    "coalesce(sum(valor_financiado) FILTER (WHERE area_plantada_ha > 0), 0) "
                    "FROM gold.credito_producao WHERE safra = %s", (safra,))
        total_gold, casado = cur.fetchone()
        if total_gold != total_silver:
            raise DadoInvalido(f"Safra {safra}: silver soma {total_silver} e gold soma {total_gold}")
        if total_silver == 0:
            raise DadoInvalido(f"Safra {safra}: nenhum crédito carregado")
        cobertura = float(casado / total_gold)
        if cobertura < config.COBERTURA_MINIMA:
            raise DadoInvalido(f"Safra {safra}: só {cobertura:.1%} do crédito casou com a PAM")

        cur.execute("INSERT INTO ops.gold_versoes (safra, ano_pam, versao_pam) VALUES (%s, %s, %s) "
                    "ON CONFLICT (safra) DO UPDATE SET ano_pam = EXCLUDED.ano_pam, "
                    "versao_pam = EXCLUDED.versao_pam, construido_em = now()", (safra, ano, achado[0]))
    return {"linhas": linhas, "ano_pam": ano, "credito_total": float(total_gold),
            "credito_casado_pct": round(cobertura * 100, 2)}
