"""
Regras de qualidade de dados em PySpark.

Cada regra devolve uma CONDIÇÃO DE FALHA (uma coluna booleana do Spark):
verdadeiro = a linha viola a regra. Assim a mesma condição serve para contar
falhas (passo 4a) e para separar linhas em quarentena (passo 4b).
"""
from pyspark.sql import functions as F


# ---------------------------------------------------------------------------
# Regras linha a linha
# ---------------------------------------------------------------------------
def falha_nulo(coluna):
    """Falha quando o valor está em falta."""
    return F.col(coluna).isNull()


def falha_fora_intervalo(coluna, minimo, maximo):
    """Falha quando o valor existe mas está fora de [minimo, maximo]. Nulos não contam aqui."""
    c = F.col(coluna)
    return c.isNotNull() & ((c < minimo) | (c > maximo))


def falha_chave_orfa(coluna, chaves_validas):
    """Falha quando a chave existe mas não está na lista de chaves válidas (integridade referencial)."""
    c = F.col(coluna)
    return c.isNotNull() & ~c.isin(chaves_validas)


def falha_data_anterior(coluna_data, coluna_referencia):
    """Falha quando coluna_data é anterior a coluna_referencia (ex.: entrega antes da encomenda)."""
    a, b = F.col(coluna_data), F.col(coluna_referencia)
    return a.isNotNull() & b.isNotNull() & (a < b)


# ---------------------------------------------------------------------------
# Contagens
# ---------------------------------------------------------------------------
def contar_falhas(df, condicao):
    """Número de linhas que violam a regra."""
    return df.filter(condicao).count()


def contar_repetidos(df, coluna):
    """Número de linhas a mais por causa de chaves repetidas (0 = chave única)."""
    return df.count() - df.dropDuplicates([coluna]).count()
