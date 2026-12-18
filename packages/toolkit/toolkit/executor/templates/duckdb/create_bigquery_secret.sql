{#
{
  "kind": "template",
  "description": "Create the secret that lets the bigquery extension read a BigQuery project with an access token of chosen scopes. The access token is bound as the only parameter.",
  "inputs": {
    "secret": "Secret identifier.",
    "scope": "Scope string literal, such as 'bq://my-project'."
  }
}
#}
-- noqa: disable=PRS
CREATE OR REPLACE SECRET {{ secret }} (TYPE bigquery, SCOPE {{ scope }}, ACCESS_TOKEN ?)
