# Apache Airflow - Pools

[← Voltar à Trilha de Airflow](https://github.com/joycequoos/Apache_Airflow./blob/main/README.md)

Este exemplo demonstra o uso de **Pools** no Apache Airflow, um recurso para **limitar a concorrencia** de execucao de tasks que competem por um mesmo recurso limitado (ex: conexoes de banco, slots de API, capacidade de uma maquina externa).

## Sobre a DAG

- Nome: `pool`
- Agendamento: `schedule_interval=None` (execucao manual)
- Data de inicio: `2023-03-05`
- Catchup: `False`

## Como funciona

A DAG possui quatro tasks (`tsk1` a `tsk4`), todas do tipo `BashOperator`, executando o mesmo comando (`sleep 5`). O foco do exemplo nao esta no que as tasks fazem, e sim em como elas sao **limitadas e priorizadas** ao compartilhar o mesmo Pool.

1. `pool="meupool"`

   Todas as quatro tasks sao associadas ao mesmo pool, chamado `meupool`. Um Pool no Airflow define um numero maximo de **slots** disponiveis (configurado previamente na interface web, em Admin > Pools). Se o pool tiver, por exemplo, 2 slots, apenas 2 dessas 4 tasks poderao rodar simultaneamente, mesmo que o Airflow tenha capacidade (workers livres) para rodar mais.

2. `priority_weight`

   - `tsk1`: sem peso definido (peso padrao = 1)
   - `tsk2`: `priority_weight=5`
   - `tsk3`: sem peso definido (peso padrao = 1)
   - `tsk4`: `priority_weight=10`

   Quando ha mais tasks prontas para rodar do que slots disponiveis no pool, o Airflow usa o `priority_weight` para decidir a ordem de execucao: quanto maior o peso, maior a prioridade. Neste exemplo, `tsk4` tem prioridade sobre `tsk2`, que por sua vez tem prioridade sobre `tsk1` e `tsk3`.

## Fluxo da DAG

```mermaid
flowchart TD
    P["Pool meupool (N slots)"] --> A["tsk1 (peso 1)"]
    P --> B["tsk2 (peso 5)"]
    P --> C["tsk3 (peso 1)"]
    P --> D["tsk4 (peso 10)"]
    D --> E["Executa primeiro - maior prioridade"]
    B --> F["Executa em seguida"]
    A --> G["Aguarda slot livre"]
    C --> G
```

## Componentes utilizados

| Componente | Funcao |
|---|---|
| `BashOperator` | Executa um comando shell (`sleep 5`) em cada task |
| `pool` | Associa a task a um pool de slots limitados, controlando quantas tasks rodam ao mesmo tempo |
| `priority_weight` | Define a prioridade de execucao entre tasks que disputam o mesmo pool |

## Conceitos importantes

- Controle de concorrencia por recurso: Pools nao limitam a concorrencia da DAG inteira, e sim de qualquer task (de qualquer DAG) que esteja associada aquele pool - util quando varias DAGs acessam o mesmo recurso externo limitado.
- Slots do pool: o numero de slots e configurado fora do codigo, na interface do Airflow (Admin > Pools). O codigo apenas referencia o nome do pool.
- Prioridade nao garante ordem exata: `priority_weight` influencia a fila de escalonamento quando ha disputa por slots, mas nao garante execucao sequencial estrita - depende tambem de outros fatores como o estado das dependencias e o scheduler.
- Pool padrao: se nenhum pool for especificado, o Airflow usa o pool `default_pool`, tambem configuravel.

## Codigo completo

```python
from airflow import DAG
from airflow.operators.bash_operator import BashOperator
from datetime import datetime

dag = DAG('pool', description="vapoolriaveis",
        schedule_interval=None, start_date=datetime(2023,3,5),
        catchup=False)

task1 = BashOperator(task_id="tsk1", bash_command="sleep 5", dag=dag, pool="meupool")
task2 = BashOperator(task_id="tsk2", bash_command="sleep 5", dag=dag, pool="meupool", priority_weight=5)
task3 = BashOperator(task_id="tsk3", bash_command="sleep 5", dag=dag, pool="meupool")
task4 = BashOperator(task_id="tsk4", bash_command="sleep 5", dag=dag, pool="meupool", priority_weight=10)
```
