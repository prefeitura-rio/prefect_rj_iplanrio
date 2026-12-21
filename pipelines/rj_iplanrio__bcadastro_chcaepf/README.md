# rj_iplanrio__bcadastro_chcaepf

Copia a base `chcaepf_bcadastros` do CouchDB do bcadastro (atividades econômicas da pessoa física, CAEPF) para a tabela `brutos_bcadastro_staging.chcaepf_bcadastros` do BigQuery, em uma tabela Delta no bucket.

- O flow é o `dump_database` de `utils.flows`. Todo o desenho está no `prefect.yaml`.
- As colunas são as da forma `utils.couchdb:BCADASTRO`: `id`, `doc`, `key`, `seq`, `value` e `last_seq`, mais `_prefect_extracted_at` (o horário da carga) e `batch`. O BigQuery lê `doc` e `value` como texto JSON: `JSON_VALUE(doc, '$.campo')` funciona.
- A carga diária lê o `_changes` desde a sequência que a tabela guarda (`read.since: table`) e acrescenta as mudanças no chunk do dia (`batch` é a data). Nada é apagado: cada linha de um mesmo `id` é uma versão do documento, e uma exclusão chega como uma linha com `_deleted: true` no `doc`.
- A ordem das versões de um documento é a do campo `~version` do `doc`, que o Hyperledger Fabric grava: ele codifica o bloco e a transação do ledger. O `seq` é a sequência da réplica do CouchDB e muda quando ela é reconstruída, e o `_prefect_extracted_at` é só o horário da carga: nenhum dos dois ordena as versões.
- O `id` do CAEPF tem 14 dígitos: o CPF e mais 3 dígitos. Os documentos `CAEPF-<data>` são os relatórios diários da carga do SERPRO (`tipo: report`). Cada chunk cobre 1 trilhão de ids e tem até 265 mil documentos.
- O CouchDB fica na rede interna (`10.2.231.241:6984`), então só o worker `onprem-pool` o alcança.
- O usuário e a senha vêm de `DB_USERNAME` e `DB_PASSWORD`, na pasta `/rj_iplanrio__bcadastro_chcaepf` do projeto `pipelines` do Infisical.
- A tabela é a fonte dos modelos do dbt do bcadastro no `queries-rj-iplanrio`.

## Carga completa

Não há carga completa agendada, porque ela apaga as versões que as cargas diárias acumularam. Ela só é necessária na primeira carga da tabela ou quando a réplica do CouchDB é reconstruída e a sequência da tabela deixa de valer. Antes de rodá-la, copie a pasta da tabela no bucket se as versões acumuladas precisarem ser guardadas.

Rode o deployment `rj-iplanrio--bcadastro-chcaepf--prod` no Prefect com estes parâmetros. A base tem 4,3 milhões de documentos.

```yaml
database:
  type: couchdb
  host: 10.2.231.241
  port: 6984
  database: chcaepf_bcadastros
  options:
    shape: utils.couchdb:BCADASTRO
table:
  dataset_id: brutos_bcadastro
  table_id: chcaepf_bcadastros
dump_mode: overwrite
read:
  table: chcaepf_bcadastros
options:
  chunks:
    column: id
    width: 1000000000000
    begin: 0
    end: 99999999999999
  columns:
    add_timestamp: true
  concurrency: 4
  shards: 4
```
