# Conecta Celulares — pipeline de dados no Databricks
 
Trabalho final da disciplina **Big Data e Engenharia de Dados**.
 
- **Aluno:** Adriano Batista de Carvalho
- **Matrícula:** 20252TIA0005
- **Empresa:** nº 17 — Conecta Celulares
- **Onde roda:** Databricks (Free Edition), catálogo `workspace`, schema `empresa17`, volume `arquivos`
 
## Sobre o projeto
 
A Conecta Celulares vende acessórios e serviços para celular na loja física e pelo app de delivery. Os dados chegam em arquivos CSV de vendas (um formato para a loja e outro para o app), em três lotes, mais três cadastros: produtos, clientes da loja e clientes do app.
 
O pipeline segue a arquitetura medalhão: lê os arquivos com Auto Loader, guarda tudo cru na bronze, padroniza e valida na silver (mandando o que está errado para uma tabela de quarentena) e entrega duas tabelas gold para o negócio. Um job do Databricks roda as etapas em ordem.
 
```
arquivos no volume → bronze → silver (+ quarentena) → gold
                         └────── job: 01 → 02 → 03 → 04 ──────┘
```
 
## Notebooks
 
| Notebook | O que faz |
| --- | --- |
| `00_config.py` | Configuração comum (catálogo, schema, caminhos do volume). Roda no início dos outros com `%run`. |
| `00_setup.py` | Roda uma vez: cria o schema, o volume e as pastas `cadastros`, `lotes`, `entrada` e `controle`. |
| `00_copiar_lote.py` | Copia um lote (`lote1`, `lote2` ou `lote3`) para a pasta monitorada `entrada`. |
| `01_bronze.py` | Auto Loader das vendas (loja e app) e leitura em lote dos três cadastros. |
| `02_silver.py` | Padroniza, separa os defeitos na quarentena e grava sem duplicar (`MERGE` por `item_id`). |
| `03_qualidade.py` | Testes sobre a silver: completude, validade, unicidade e consistência bloqueiam o job; pontualidade só alerta. |
| `04_gold.py` | Cria as duas tabelas gold e mostra os números conferidos. |
| `05_governanca.py` | Roda uma vez: descrição e tags no catálogo, máscara de CPF e teste da CHECK. Não entra no job. |
| `99_limpar.py` | Apaga as tabelas e esvazia `entrada` e `controle`, para recomeçar do zero. |
 
O arquivo `job_trabalho_final.json` tem a definição do job.
 
## Tabelas
 
| Camada | Tabela | Uma linha por |
| --- | --- | --- |
| bronze | `vendas_loja_bronze`, `vendas_app_bronze` | linha dos arquivos de venda |
| bronze | `clientes_loja_bronze`, `clientes_app_bronze`, `produtos_bronze` | linha dos cadastros |
| silver | `vendas_silver` | item vendido (`item_id`) |
| silver | `vendas_quarentena` | item rejeitado, com o motivo |
| silver | `clientes_silver` | pessoa (CPF) |
| gold | `gold_faturamento_dia` | dia e canal |
| gold | `gold_gasto_cliente` | cliente (`cliente_sk`) |
 
## Defeitos tratados
 
| Defeito | Tratamento |
| --- | --- |
| Linha repetida no mesmo arquivo e arquivo reenviado | `MERGE` por `item_id`: o item entra uma vez só |
| Linha truncada (faltam campos) | quarentena: campos obrigatórios ausentes |
| Quantidade zero | quarentena: `quantidade <= 0` |
| Preço negativo | quarentena: `preço <= 0` |
| Produto fora do cadastro | quarentena: produto fora do cadastro |
| Coluna nova (`cupom`) no lote 3 | Auto Loader em `addNewColumns`: a 1ª tentativa falha e o retry do job carrega a coluna |
| CPF com pontos e traço no app | só dígitos |
| Mesma pessoa nos dois cadastros | agrupa por CPF: nome mais completo e nível mais alto |
 
## Como executar
 
1. Importe os notebooks para uma pasta do seu workspace (por exemplo `trabalho_final`).
2. Em `00_config.py`, ajuste `CAT` e `BASE` se usar outro catálogo, schema ou volume.
3. Rode o `00_setup`. Ele cria o schema, o volume e as pastas.
4. Suba os arquivos pelo Catalog: os cadastros em `cadastros/` e cada lote em `lotes/lote1`, `lotes/lote2` e `lotes/lote3`.
5. Crie o job com as tarefas `01_bronze → 02_silver → 03_qualidade → 04_gold` (veja o JSON). Retries: 2 no `01_bronze`, 1 no `02_silver` e no `04_gold`, nenhum no `03_qualidade`.
6. Execução 1: em `00_copiar_lote`, deixe `lote = "lote1"`, rode e depois rode o job. Repita com `lote2` e `lote3`. A 4ª execução é sem lote novo e não muda nada.
7. Rode o `05_governanca` uma vez, depois da primeira execução do job.
 
Antes de cada execução do job, copie o lote com o `00_copiar_lote`. Sem arquivo na pasta `entrada`, o Auto Loader não consegue descobrir as colunas e o `01_bronze` falha.
 
## Resultados conferidos
 
| Medida | Valor |
| --- | --- |
| Linhas na bronze de vendas | 132 |
| Itens distintos | 122 |
| Linhas na silver de vendas | 118 |
| Quarentena | 4 (1 por motivo) |
| Faturamento da loja | R$ 15.002,80 |
| Faturamento do app | R$ 12.028,60 |
| Faturamento total | R$ 27.031,40 |
| Clientes na bronze → silver | 12 → 10 |
| Maior gasto | R$ 4.542,70 |
 
Evolução por execução (linhas na bronze, na silver e na quarentena): 36/36/0, 94/80/4, 132/118/4 e 132/118/4.
 
## Governança
 
- **Catálogo:** tabelas com descrição e tags (`dono`, `camada`, `atualizacao`) e colunas pessoais marcadas com `sensivel = pessoal`.
- **Qualidade:** a silver tem `NOT NULL` e CHECK constraints (`qtd_positiva`, `preco_positivo` e `canal_valido`).
- **Segurança:** o CPF em `clientes_silver` tem máscara (`***.***.XXX-XX`), exceto para o grupo `gerencia_comercial`. A gold não tem CPF nem nome, só o `cliente_sk`, um hash do CPF com sal.
- **Papéis:** dono, steward e custodiano de cada tabela estão descritos no relatório.
 
## Observações
 
- Os dados são fictícios.
- A conta usada é a Free Edition, que não tem os grupos de acesso (`gerencia_comercial` e outros). O desenho de permissões está no relatório, mas os `GRANT` não foram aplicados.
- O `SAL` do hash do `cliente_sk` está no `00_config.py` só para o trabalho. Em produção ele ficaria em um secret.
 
