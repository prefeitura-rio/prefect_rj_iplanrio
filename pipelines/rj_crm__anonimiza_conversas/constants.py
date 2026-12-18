"""Constantes compartilhadas pelos módulos da pipeline de anonimização das conversas."""

# Modelo de NER em português (licença MIT), fixado numa revisão para não mudar sozinho.
# Rótulos: NOME, CPF, TELEFONE, EMAIL, CHAVE. Escolhido em 18/12/2026 contra GLiNER, Privacy
# Filter e anonimizador da Anatel (dashboard-whatsapp/docs/dados-pessoais.md).
MODELO = "linc42/pii-ner-pt-br-bertimbau"
REVISAO_MODELO = "cbf3c1253f4a3be29cba400c61609cf059d5585e"

# Gravada junto de cada texto anonimizado. Subir sempre que o modelo ou uma regra de
# anonimizador.py mudar: a extração pega de novo, dentro da janela, o que está noutra versão.
VERSAO_ANONIMIZADOR = "1"

PROJETO = "rj-crm-registry"
# Uma linha por mensagem, todas as integrações; é de onde saem as marts do painel.
ORIGEM = "rj-crm-registry.rmi_conversas.chatbot"
# Mesmo dataset dos disparos efetuados (rj_crm__disparo_template). A tabela e a tmp são
# criadas pela própria pipeline (queries/cria_tabelas.sql).
DESTINO = "rj-crm-registry.brutos_crm_whatsapp.mensagem_anonimizada"
DESTINO_TMP = "rj-crm-registry.brutos_crm_whatsapp.mensagem_anonimizada_tmp"

# Janela de busca na origem, em horas de mensagem_datahora (horário de São Paulo), como o
# LOOKBACK_DAYS do rj_crm__agentforce_classificacao_llm: janela fixa, sem marca d'água; o
# anti-join contra o destino garante que nada é anonimizado duas vezes. A partição é por
# dia, então 48 h lê 2 ou 3 partições. 48 h porque a mensagem pode chegar à chatbot mais
# de 24 h depois de enviada (93 de 806 mil entre set e dez/2026, pela
# primeira_carga_datahora), e também cobre o flow fora do ar por até um dia.
HORAS = 48
# Máximo de mensagens por lote (~55 ms cada em CPU): ~8 min, dentro dos 15 min do
# agendamento. O que passar disso fica para a execução seguinte, mais recentes primeiro.
LIMITE = 8000
