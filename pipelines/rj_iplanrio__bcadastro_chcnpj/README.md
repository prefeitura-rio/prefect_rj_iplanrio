# rj_iplanrio__bcadastro_chcnpj

Copia a base `chcnpj_bcadastros` do CouchDB do bcadastro (empresas (CNPJ)) para a tabela `brutos_bcadastro_staging.chcnpj_bcadastros` do BigQuery, em uma tabela Delta no bucket.

- O flow é o `dump_database` de `utils.flows`. Todo o desenho está no `prefect.yaml`.
- As colunas são as da forma `utils.couchdb:BCADASTRO`: `id`, `doc`, `key`, `seq`, `value` e `last_seq`, mais `_prefect_extracted_at` (o horário da carga) e `batch`. O BigQuery lê `doc` e `value` como texto JSON: `JSON_VALUE(doc, '$.campo')` funciona.
- A carga diária lê o `_changes` desde a sequência que a tabela guarda (`read.since: table`) e acrescenta as mudanças no chunk do dia (`batch` é a data). Nada é apagado: cada linha de um mesmo `id` é uma versão do documento, e uma exclusão chega como uma linha com `_deleted: true` no `doc`.
- A ordem das versões de um documento é a do campo `~version` do `doc`, que o Hyperledger Fabric grava: ele codifica o bloco e a transação do ledger. O `seq` é a sequência da réplica do CouchDB e muda quando ela é reconstruída, e o `_prefect_extracted_at` é só o horário da carga: nenhum dos dois ordena as versões.
- O `id` tem 8 dígitos para a empresa e 14 para o estabelecimento, e já há CNPJs alfanuméricos. Os documentos `<cnpj>-SUCESSAO` guardam a sucessão de um estabelecimento, e os `CNPJ-<data>` e `SUCESSAO-<data>` são os relatórios diários da carga do SERPRO (`tipo: report`). `key_width: 8` corta os chunks pelos 8 primeiros dígitos.
- O CouchDB fica na rede interna (`10.2.231.241:6984`), então só o worker `onprem-pool` o alcança.
- O usuário e a senha vêm de `DB_USERNAME` e `DB_PASSWORD`, na pasta `/rj_iplanrio__bcadastro_chcnpj` do projeto `pipelines` do Infisical.
- A tabela é a fonte dos modelos do dbt do bcadastro no `queries-rj-iplanrio`.

## Carga completa

Não há carga completa agendada, porque ela apaga as versões que as cargas diárias acumularam. Ela só é necessária na primeira carga da tabela ou quando a réplica do CouchDB é reconstruída e a sequência da tabela deixa de valer. Antes de rodá-la, copie a pasta da tabela no bucket se as versões acumuladas precisarem ser guardadas.

Rode o deployment `rj-iplanrio--bcadastro-chcnpj--prod` no Prefect com estes parâmetros. A base tem 147 milhões de documentos, e a leitura inteira leva horas.

```yaml
database:
  type: couchdb
  host: 10.2.231.241
  port: 6984
  database: chcnpj_bcadastros
  options:
    shape: utils.couchdb:BCADASTRO
    key_width: 8
table:
  dataset_id: brutos_bcadastro
  table_id: chcnpj_bcadastros
dump_mode: overwrite
read:
  table: chcnpj_bcadastros
options:
  chunks:
    column: id
    width: 100000
    begin: 0
    end: 99999999
  columns:
    add_timestamp: true
  concurrency: 4
  shards: 10
```
