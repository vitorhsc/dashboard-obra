from datetime import date

from qualidade import (
    contar_falhas,
    contar_repetidos,
    falha_chave_orfa,
    falha_data_anterior,
    falha_fora_intervalo,
    falha_nulo,
)


def test_falha_nulo_conta_so_os_valores_em_falta(spark):
    df = spark.createDataFrame([(1.0,), (None,), (3.0,)], "valor double")
    assert contar_falhas(df, falha_nulo("valor")) == 1


def test_falha_fora_intervalo_apanha_valores_fora_dos_limites(spark):
    df = spark.createDataFrame([(-1.0,), (50.0,), (101.0,)], "valor double")
    assert contar_falhas(df, falha_fora_intervalo("valor", 0, 100)) == 2


def test_falha_fora_intervalo_aceita_os_limites(spark):
    df = spark.createDataFrame([(0.0,), (100.0,)], "valor double")
    assert contar_falhas(df, falha_fora_intervalo("valor", 0, 100)) == 0


def test_falha_fora_intervalo_ignora_nulos(spark):
    df = spark.createDataFrame([(None,), (50.0,)], "valor double")
    assert contar_falhas(df, falha_fora_intervalo("valor", 0, 100)) == 0


def test_falha_chave_orfa_apanha_chaves_que_nao_existem(spark):
    df = spark.createDataFrame([("A",), ("B",), ("X",)], "obra_id string")
    assert contar_falhas(df, falha_chave_orfa("obra_id", ["A", "B"])) == 1


def test_falha_chave_orfa_ignora_nulos(spark):
    df = spark.createDataFrame([("A",), (None,)], "obra_id string")
    assert contar_falhas(df, falha_chave_orfa("obra_id", ["A"])) == 0


def test_falha_data_anterior_apanha_entrega_antes_da_encomenda(spark):
    df = spark.createDataFrame(
        [
            (date(2026, 7, 10), date(2026, 7, 8)),   # entrega antes da encomenda
            (date(2026, 7, 10), date(2026, 7, 12)),  # normal
            (date(2026, 7, 10), None),               # pendente
        ],
        "data_encomenda date, data_entrega_real date",
    )
    assert contar_falhas(df, falha_data_anterior("data_entrega_real", "data_encomenda")) == 1


def test_contar_repetidos_conta_as_linhas_a_mais(spark):
    df = spark.createDataFrame([(1,), (1,), (2,), (3,), (3,), (3,)], "id int")
    assert contar_repetidos(df, "id") == 3


def test_contar_repetidos_devolve_zero_quando_a_chave_e_unica(spark):
    df = spark.createDataFrame([(1,), (2,), (3,)], "id int")
    assert contar_repetidos(df, "id") == 0