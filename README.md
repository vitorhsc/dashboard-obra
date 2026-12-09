# Dashboard de Obra

![CI](https://github.com/vitorhsc/dashboard-obra/actions/workflows/ci.yml/badge.svg)

Pipeline de dados na arquitetura medalhão (bronze, silver e gold) com **Databricks, PySpark e Delta Lake**, que alimenta um dashboard único de acompanhamento de obras de construção.

> **Aviso:** todos os dados deste projeto são **fictícios**. Foram gerados por um script e não correspondem a nenhuma obra, fornecedor ou empresa real. Os efeitos que o dashboard revela (por exemplo, o fornecedor com mais atrasos ou o impacto da chuva) foram plantados pelo gerador, para haver algo a descobrir.

> **Nota sobre o uso de IA:** este projeto foi desenvolvido com o apoio do Claude (IA da Anthropic), que ajudou no planeamento, na escrita do código e na documentação. O autor executou e validou cada passo no Databricks e no GitHub.

## Objetivo

Demonstrar, de ponta a ponta, um pipeline de engenharia de dados com um caso realista: ingestão, transformação em camadas, qualidade de dados, modelação dimensional, testes automáticos e consumo num dashboard.

O painel responde, num só sítio, a perguntas de gestão como:

- As obras estão dentro do **prazo**? E do **orçamento**?
- Que **fornecedores** atrasam as entregas?
- A **chuva** está a afetar o ritmo de trabalho?
- Posso **confiar** nos dados que estou a ver?

## Arquitetura

```mermaid
flowchart LR
    A[CSV fictícios<br/>5 ficheiros] --> B[Bronze<br/>cópia fiel, tudo texto]
    B --> C[Silver<br/>tipos certos, sem duplicados]
    C --> Q{Qualidade<br/>regras e quarentena}
    Q -->|linhas válidas| D[Gold<br/>modelo em estrela]
    Q -->|linhas inválidas| X[(Quarentena<br/>com motivos)]
    C --> F[Frescura e alerta]
    D --> E[Dashboard<br/>Databricks]
    F --> E
```

| Camada | O que contém | O que se faz |
|---|---|---|
| **Bronze** | Cópia fiel dos dados tal como chegaram, com colunas de auditoria | Nada: só se guarda, com rastreabilidade |
| **Silver** | Dados com os tipos certos e sem duplicados | Tipagem segura (`try_cast`), deduplicação |
| **Qualidade** | Tabelas de resultados, quarentena, frescura e alerta | Regras de nulos, intervalos, integridade referencial, datas e unicidade |
| **Gold** | Modelo em estrela | 2 factos e 4 dimensões, só com linhas válidas |

Todas as tabelas são **Delta** (Parquet com registo de transações: ACID, esquema e histórico).

### Modelo em estrela (gold)

![Modelo em estrela](docs/modelo_estrela.png)

- **Factos:** `fact_registo_obra` (uma linha por obra e dia) e `fact_entrega_material` (uma linha por encomenda).
- **Dimensões:** `dim_obra`, `dim_data`, `dim_fornecedor` e `dim_material`.
- `dim_data` é usada três vezes por `fact_entrega_material` (encomenda, entrega prevista e entrega real): é uma dimensão com vários papéis.
- Indicadores pré-calculados no gold: **desvio de prazo** (dias desde que o plano previa o avanço atual) e **desvio de custo** (custo acumulado − valor realizado, em que valor realizado = orçamento × avanço real).

## Qualidade de dados

O gerador injeta erros de propósito, documentados em `data/problemas_injetados.json`, para validar que as regras apanham o que devem.

| Tipo de regra | Exemplos |
|---|---|
| Não nulo | `avanco_real_pct`, `custo_acumulado`, `quantidade` |
| Intervalo | avanço 0–100, horas 0–1500, chuva 0–300 mm |
| Integridade referencial | `obra_id`, `fornecedor_id`, `material_id` existem nas dimensões |
| Coerência de datas | a entrega não pode ser anterior à encomenda |
| Unicidade | `registo_id`, `encomenda_id` (antes e depois da deduplicação) |
| Frescura | dias desde o último registo de cada obra (limite: 3 dias) |

As linhas que falham qualquer regra vão para uma tabela de **quarentena** com a lista de motivos, e o gold só lê as linhas válidas. Um resumo com limiares (5 % de quarentena, 3 dias de atraso) e uma *flag* de alerta alimentam o dashboard.

## Dashboard

Filtro por obra, quatro indicadores (desvio de prazo, avanço real, avanço planeado e desvio de custo), avanço real vs planeado, custo vs orçamento, entregas atrasadas por fornecedor, ritmo de avanço com e sem chuva, frescura dos dados e estado da qualidade.

![Dashboard (1/2)](docs/dashboard_obra_1.png)

![Dashboard (2/2)](docs/dashboard_obra_2.png)

### O que os dados mostram (dados fictícios)

- **Prazo:** as três obras estão atrasadas face ao plano; a Escola Porto é a mais crítica (24 dias).
- **Custo:** a Escola Porto gasta cerca de 9,6 % acima do valor realizado; o Pavilhão de Guimarães está cerca de 2,4 % abaixo.
- **Fornecedores:** um único fornecedor concentra 60 % das encomendas atrasadas.
- **Chuva:** nos dias de chuva, as obras avançam a menos de metade do ritmo previsto.
- **Qualidade:** a monitorização assinala quarentena acima do limite e uma obra sem registos há 7 dias.

## Estrutura do repositório

```
dashboard-obra/
├── .github/workflows/ci.yml   # integração contínua (GitHub Actions)
├── data/                      # dados gerados (data/raw) e erros injetados
├── docs/                      # imagens usadas neste README
├── notebooks/                 # notebooks Databricks (01_bronze … 04_gold)
├── scripts/gerar_dados.py     # gerador de dados fictícios (semente fixa)
├── src/qualidade.py           # funções das regras de qualidade
├── tests/                     # testes pytest
├── pytest.ini
└── requirements.txt
```

## Como executar

**1. Gerar os dados (local)**

```bash
git clone https://github.com/vitorhsc/dashboard-obra.git
cd dashboard-obra
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python scripts/gerar_dados.py
```

**2. Pipeline no Databricks (Free Edition)**

1. Criar conta em [Databricks Free Edition](https://login.databricks.com/) e importar os notebooks de `notebooks/`.
2. Executar `01_bronze` (cria os schemas `bronze`, `silver` e `gold` e o volume `bronze.raw`), carregar os 5 CSV de `data/raw/` para o volume `/Volumes/workspace/bronze/raw` e correr o resto do notebook.
3. Executar, por ordem, `02_silver`, `03_qualidade` e `04_gold`.
4. Criar o dashboard sobre as tabelas do gold e de qualidade (conjuntos de dados em SQL e filtro global por obra).

**3. Testes (local)**

```bash
pytest -v
```

Requer Java (`brew install openjdk@17` no macOS). O resultado esperado é `9 passed`. Os mesmos testes correm no GitHub Actions a cada *push*.

## Testes e CI

Os testes unitários (`tests/`) validam as funções de qualidade com pequenos DataFrames de resultado conhecido, incluindo casos-limite e valores nulos. O *workflow* `ci.yml` instala Java, Python e as dependências e corre o `pytest` em cada *push* e *pull request*.

## Limitações

- Os dados são fictícios e os efeitos do dashboard foram plantados pelo gerador.
- A frescura é medida face ao dia mais recente dos dados, e não à data atual.
- A quarentena não tem fluxo de correção: corrige-se na origem e reexecuta-se o pipeline.
- Chaves naturais em vez de chaves substitutas, e sem restrições de chave estrangeira impostas pelo motor (a integridade é garantida por *joins* e testes).
- Limiares e intervalos de plausibilidade são decisões de protótipo.
- `dq_resultados` é sobrescrita a cada execução (sem histórico).
- As funções de qualidade estão duplicadas: `src/qualidade.py` (testadas) e o notebook `03_qualidade`.
- Os testes cobrem as funções das regras, não o pipeline completo.
- Databricks Free Edition: apenas computação *serverless* e acesso limitado à internet.

## Próximos passos

- Ingestão por **API ou CDC** a partir de sistemas reais (ERP, BIM), em vez de CSV.
- Migração para **Microsoft Fabric / Azure**.
- Chaves substitutas e restrições informativas de chave estrangeira.
- Frescura baseada em `current_date` e histórico dos resultados de qualidade.
- Fluxo de correção da quarentena e alertas automáticos.
- Orquestração (Jobs/Workflows) e importação direta de `src/` nos notebooks (Git folders).
- Testes de integração ao pipeline.

## Tecnologias

Python · PySpark · Delta Lake · SQL · Databricks · Git/GitHub · pytest · GitHub Actions
