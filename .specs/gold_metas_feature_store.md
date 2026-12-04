# Spec: metas anuais e Feature Store sem vazamento

**Status:** implementação e documentação concluídas; integração de eventos validada; validações locais executadas com falhas fora do escopo registradas abaixo
**Escopo:** corrigir os comparativos da Gold e separar dados de entrada dos resultados analíticos, preservando os arquivos Gold para uso futuro.
**Limite de escopo:** esta spec não prepara um dataset de modelagem nem define transformações de features para a Fase 3.

## Contexto e entendimento dos pontos da banca

1. **Comparação com metas anuais:** a taxa de cada ano precisa ser comparada com a meta pactuada para aquele mesmo ano e nível geográfico. Comparar todos os anos com 80%, que é a meta de 2030, distorce o gap e o status dos anos anteriores. As tabelas Silver de metas devem ser fonte efetiva do comparativo, não apenas entradas processadas.
2. **Ausência de resultado ou de meta:** uma taxa nula não significa que a meta não foi atingida. O resultado deve distinguir desempenho insuficiente de ausência de dado e de ausência de meta.
3. **Vazamento na Feature Store:** taxa observada, meta, gap e rótulo descrevem o resultado que se pretende explicar ou prever. Disponibilizá-los junto às variáveis explicativas permite que um modelo os use como entrada e produza métricas de avaliação inválidas.

## Diagnóstico do estado anterior à implementação

- `src/common/gold_aggregation.py::compare_to_official_target` já tenta selecionar a coluna `meta_alfabetizacao_YYYY` e já contém estados para taxa nula e meta nula. Porém, `coalesce` substitui metas ausentes por valores fixos (incluindo 80%); sem uma tabela de metas, o fallback também é 80%. Isso mascara a ausência da meta e ainda permite comparações que não vieram de uma meta pactuada.
- `src/scripts/aggregate_gold_layer.py` lê as três tabelas de metas e as fornece à comparação municipal, estadual e nacional. É necessário garantir que o join use a granularidade e a origem corretas, que não multiplique linhas e que a ausência de correspondência não seja convertida em meta artificial.
- `FEATURE_COLUMNS` e `build_feature_store` incluem taxa recalculada, meta, gap e status (renomeado para `rotulo_alvo`). Portanto, a tabela publicada como Feature Store mistura preditores e resultado.
- `tests/test_gold_aggregation.py` ainda valida uma comparação sem metas contra 80% e espera esse valor na Feature Store. A documentação em `docs/aggregate_gold_layer.md` descreve metas dinâmicas e três estados como se já fossem garantidos; `notebooks/notebooks_README.md` também menciona a meta fixa de 80% e a separação de rótulo apenas durante o treinamento.

### Evidências da execução batch de 2026-12-03

- A Silver municipal contém 5.352 linhas por ano para 2023 e 2024, com `rede = "Municipal"` e `_source = "basededados_bigquery"`. As metas estão em colunas wide de 2024 a 2030; não há uma coluna de meta para 2023.
- As comparações municipais publicadas contêm 10.272 linhas (4.822 em 2023 e 5.450 em 2024). Nas saídas municipais, UF e Brasil, todas as colunas `meta_alfabetizacao_YYYY` ficaram nulas; apesar disso, `meta_ano_vigente` foi preenchida com 80,0 em 2023 e 67,0 em 2024. Esses valores coincidem com os fallbacks do código, não demonstram que houve associação com as tabelas Silver.
- O código da Gold compara a rede municipal `"3"` e inclui `rede` na chave do join; o valor observado na tabela Silver municipal é `"Municipal"`. Essa divergência de representação é uma causa concreta e provável do desencontro municipal. A comparação UF/Brasil também não encontrou metas; é necessário validar a equivalência entre a rede pública da tabela de metas e a rede `"5"` calculada pela Gold, sem assumir que códigos de rede diferentes sejam intercambiáveis.
- As três Feature Stores incluem taxa recalculada, `meta_ano_vigente`, `meta_pactuada_2030`, gap e rótulo. Os arquivos analisados têm resultados para 2023 e 2024 e nenhum caso de taxa nula; os estados de ausência continuam precisando de cobertura de teste específica.
- O dicionário oficial fornecido define `municipio/uf.rede = 3` como `"Municipal"` e `municipio/uf.rede = 5` como `"Pública (Estadual e Municipal)"`; o código `6` representa a inclusão adicional da rede Federal. Isso confirma que a rede pública agregada pela Gold (`"5"`) é a correspondência semântica correta para a meta pública estadual/municipal. O mapeamento atual de `"Pública"` para `"7"` em `quality_silver_layer.py` não é sustentado pelas entradas do dicionário compartilhadas.
- As consultas posteriores confirmaram que `silver_metas_uf` (81 linhas, 2023–2025) e `silver_metas_brasil` (3 linhas, 2023–2025) usam exclusivamente `rede = "Pública"` e `_source = "basededados_bigquery"`. Nesse contexto, `"Pública"` é o rótulo abreviado da categoria do dicionário `"Pública (Estadual e Municipal)"`, código `"5"`; não há necessidade de buscar outro dado para decidir essa correspondência.
- Regra confirmada pelo usuário: as metas são compartilhadas entre séries. As tabelas Silver de metas não têm a coluna `serie`; portanto, `serie` permanece na granularidade do indicador, mas não será adicionada à chave do join de metas. Para o mesmo ano, rede e geografia, cada série mantém sua própria taxa recalculada e é comparada separadamente com a mesma meta; taxa, gap e status não são agregados nem compartilhados entre séries.
- Regra prospectiva discutida para o modelo futuro: usar apenas dados disponíveis antes do resultado e, havendo histórico, considerar dados defasados como `t-1`. Essa decisão permanece para a Fase 3; a Fase 2 apenas preserva os registros Gold anuais, sem aplicar o deslocamento.

## Refinamento técnico proposto

### Metas e comparativo Gold

- Usar a meta da coluna correspondente ao ano do indicador (`meta_alfabetizacao_2024` a `meta_alfabetizacao_2030`) para a mesma geografia e rede.
- Considerar 2024–2030 o intervalo com metas documentadas. Não extrapolar uma meta de outro ano nem usar taxa observada ou uma constante como fallback. Para anos fora do intervalo, a meta fica ausente até existir uma regra de negócio aprovada.
- Fazer o join na chave de negócio da tabela de metas: ano, rede e identificador geográfico pertinente (município, UF ou Brasil), sem `_source`. Os upserts da Silver definem a linha ativa por chave de negócio; proveniência não deve bloquear uma meta atualizada de se associar ao indicador da mesma chave. Normalizar rótulos/códigos de `rede` para uma representação canônica antes do join, usando o dicionário oficial: `"Municipal"` corresponde a `"3"`; `"Pública (Estadual e Municipal)"` e o rótulo abreviado `"Pública"` nas tabelas de metas UF/Brasil correspondem a `"5"`. O código `"6"` inclui Federal e não deve ser confundido com a rede `"5"` da Gold.
- Como foi confirmado que as metas são compartilhadas entre séries e as tabelas de metas não têm `serie`, manter `serie` na saída dos indicadores/comparativos, mas não na chave do join de metas. A mesma meta por ano, rede e geografia será aplicada a cada série correspondente, com taxa, gap e status calculados independentemente para cada uma.
- Assegurar uma linha de meta por chave antes do join. Duplicidade de metas deve ser detectada e tratada explicitamente, sem aumentar o número de linhas do comparativo.
- Confirmar, separadamente para município, UF e Brasil, que a respectiva tabela de metas foi carregada e participou do join. Registrar contagens de linhas de entrada, correspondências e linhas sem correspondência para que uma leitura bem-sucedida, mas sem matches, não passe despercebida.
- Validar que as chaves de rede de Silver e Gold usam a mesma representação semântica. Testar `"Municipal" -> "3"` e `"Pública" -> "5"` para as metas UF/Brasil; não usar `"7"` sem uma entrada correspondente no dicionário oficial. Não tratar a ausência de match como sucesso apenas porque o fallback preencheu `meta_ano_vigente`.
- Diferenciar erro operacional de ausência de meta: falha ao ler uma tabela necessária deve interromper o job com erro explícito; `Sem Meta Cadastrada` aplica-se a uma linha sem correspondência válida após uma leitura bem-sucedida, não à indisponibilidade da tabela inteira.
- Preservar tabelas `gold_desempenho_vs_metas*` como saídas analíticas com taxa, meta, gap e status. Essas tabelas documentam a comparação; não são a tabela separada de features Gold.
- Calcular `gap_para_meta` somente quando taxa e meta existirem: `taxa_alfabetizacao_recalculada - meta_ano_vigente`.
- Definir o status, com precedência explícita:
  - `Sem Resultado Calculado`: taxa recalculada ausente;
  - `Sem Meta Cadastrada`: taxa presente e meta do ano ausente;
  - `Atingiu a Meta`: taxa maior ou igual à meta;
  - `Não Atingiu a Meta`: taxa menor que a meta.

### Distinção dos alvos: Gold e Fase 3

- `status_meta` é o resultado analítico agregado da comparação Gold, não o alvo individual descrito no documento da Fase 3.
- A Fase 3 usará os dados Gold como insumo futuro e definirá seu próprio dataset, alvo, seleção/defasagem de features e validação.
- Nesta etapa, armazenar os dados Gold e separar resultados analíticos dos demais dados; não criar exemplos de treino nem impor uma estratégia de previsão.

### Contrato da Feature Store

- Publicar as variáveis explicativas (`gold_features_*`) separadas das saídas de resultado/comparação (`gold_desempenho_vs_metas*`). A tabela de features não deve conter taxa do período-alvo, meta, gap, `status_meta` nem `rotulo_alvo`.
- Manter as chaves de alinhamento necessárias para associação com o resultado: geografia, ano, rede e série. A proveniência `_source` permanece na Silver, não é uma chave de agrupamento/associação nem uma coluna da Gold.
- Preservar os registros anuais disponíveis nos arquivos Gold. Não deslocar dados para `t-1`, descartar anos por falta de histórico nem construir uma base de treino nesta etapa; a Fase 3 decidirá como transformar os dados armazenados.
- Manter `status_meta`, taxa, meta e gap nas saídas analíticas correspondentes, sem misturá-los à tabela publicada como Feature Store. A spec não define se esses campos serão úteis ou elegíveis como features em um modelo futuro; essa decisão pertence à Fase 3.
- Atualizar a versão da transformação Gold para forçar a reconstrução dos datasets existentes e evitar que o mecanismo de short-circuit mantenha Parquets com o contrato antigo.

## Plano de implementação

### Etapa 1 — alteração de código

1. Ajustar `compare_to_official_target` para resolver a meta por ano e geografia, remover fallbacks que inventem meta, validar as chaves/grão da tabela e preservar corretamente linhas sem meta. Canonicalizar e validar `rede` com o dicionário — `"Municipal"` para `"3"` e `"Pública"` para `"5"` nas metas UF/Brasil — antes dos joins. Remover ou corrigir o mapeamento `"Pública" -> "7"` que não consta no dicionário fornecido. No carregamento em `aggregate_gold_layer.py`, distinguir falha de leitura de uma tabela de metas de uma tabela lida sem correspondências; não converter falha de leitura em `None` seguido de comparativo com meta fixa.
2. Garantir as quatro condições do status e que o gap seja nulo quando taxa ou meta estiver ausente. As três comparações (município, UF e Brasil) devem aplicar o mesmo contrato, respeitando rede e granularidade, e mantendo a regra confirmada de meta compartilhada entre séries.
3. Refatorar a publicação Gold para agregar fontes pela chave analítica de negócio, sem `_source` no agrupamento ou no join de metas; remover `_source` das saídas Gold e separar os resultados analíticos da tabela de features, preservando os registros anuais existentes sem deslocamento temporal ou filtragem voltada a treino. Validar também a unicidade da chave de upsert de alunos (`id_aluno`, `ano`): o `MERGE` batch/eventos usa essa chave, enquanto o diagnóstico batch atual verifica uma chave mais ampla. Não construir nesta etapa dataset, alvo ou transformação de features para a Fase 3.
4. Registrar no manifesto ou nos logs métricas de carregamento e associação das metas por nível (linhas lidas, correspondidas e sem correspondência), tornando verificável o uso das três tabelas.
5. Atualizar a versão da transformação Gold e os pontos de consumo/publicação dependentes do contrato, incluindo registro no catálogo, manifesto, sincronização local em `src/pipeline_batch.py` e consumidores analíticos/notebooks, se houver mudança de schema ou de nomes.

### Etapa 2 — atualização da cobertura de testes automatizados

Atualizar `tests/test_gold_aggregation.py` com casos focados que verifiquem:

- taxa comparada com metas distintas em anos diferentes, e com a coluna do ano correto;
- cada tabela de metas carregada e associada ao comparativo do nível correspondente, com as métricas de associação disponíveis; erro de leitura não tratado como ausência de metas;
- ausência de meta e ano fora do intervalo sem fallback artificial, incluindo gap nulo e status `Sem Meta Cadastrada`;
- taxa nula com status `Sem Resultado Calculado`, independentemente de haver meta;
- comparação correta nas granularidades municipal, UF e Brasil, sem multiplicação de linhas por chaves duplicadas;
- registros de diferentes `_source` agregados na mesma chave analítica Gold; a proveniência não aparece como coluna Gold nem participa do join de metas;
- aplicação da mesma meta por ano, rede e geografia a mais de uma série, sem incluir `serie` na chave de metas, mantendo linhas e resultados separados por série;
- duas séries da mesma geografia/ano/rede com taxas diferentes mantêm gaps e status próprios mesmo quando comparadas com a mesma meta;
- Feature Store sem taxa-alvo, meta, gap, status ou rótulo, mantendo as chaves necessárias; os resultados permanecem nas saídas de comparação;
- preservação dos registros anuais Gold, sem deslocamento para `t-1` nem exclusão por ausência de histórico;
- necessidade de reconstrução Gold após a mudança de versão.

Remover ou substituir as expectativas atuais que tratam 80% como meta universal ou exigem meta/rótulo dentro da Feature Store.

### Etapa 3 — atualização da documentação do projeto

1. Corrigir `docs/aggregate_gold_layer.md` para documentar a origem e seleção das metas anuais, as regras de join, os três estados de ausência/desempenho, o significado do gap e a separação entre comparação/rótulo e preditores.
2. Atualizar `notebooks/notebooks_README.md` e as instruções/visualizações de `notebooks/eda_analytics.ipynb` que assumam meta fixa ou leiam campos removidos da Feature Store.
3. Documentar o schema e as chaves das saídas Gold, deixando claro que os arquivos são armazenados para uso futuro e que a preparação do dataset/modelo da Fase 3 não faz parte deste escopo.

## Critérios de aceite

- As três tabelas de metas são carregadas e associadas aos comparativos municipal, UF e Brasil, respectivamente; o manifesto ou logs apresentam contagens de lidas, correspondidas e sem correspondência por nível.
- Falha de leitura de uma tabela necessária interrompe a execução com erro explícito, enquanto uma tabela lida sem correspondência válida é representada como ausência de meta, sem fallback fixo.
- Os valores de `rede` são alinhados semanticamente entre as metas Silver e os indicadores Gold antes do join; os testes cobrem `"Municipal" -> "3"`, `"Pública" -> "5"` nas metas UF/Brasil e garantem que a rede `"6"` não seja confundida com `"5"`.
- Metas sem granularidade de série são aplicadas às séries dos indicadores conforme a regra confirmada; a chave de join não inventa uma coluna `serie` para as tabelas Silver de metas.
- Para cada linha comparável entre 2024 e 2030, a meta usada corresponde ao ano e à geografia/rede da linha, e provém da tabela de metas.
- Nenhuma ausência de meta é transformada em 80%, em outra meta anual, ou em taxa observada.
- Taxa ausente, meta ausente, atingimento e não atingimento produzem estados distintos e coerentes; o gap é ausente quando não puder ser calculado.
- A Feature Store não oferece campos do resultado-alvo como variáveis explicativas; os resultados continuam disponíveis em saídas analíticas separadas para consulta e uso futuro.
- Os arquivos Gold preservam os registros anuais disponíveis e não são convertidos em exemplos de treino nem em features defasadas nesta etapa.
- `status_meta` permanece identificado como resultado geográfico agregado, distinto do alvo individual da Fase 3.
- Os testes automatizados cobrem esses contratos, e documentação, catálogo, manifesto e consumidores refletem o schema publicado.

## Premissas confirmadas

- Anos sem meta pactuada (fora de 2024–2030) permanecem sem meta, salvo nova regra oficial.
- Não usar `_source` no agrupamento Gold ou no join de metas: os upserts da Silver definem o registro ativo por chave de negócio; `_source` fica como proveniência na Silver.
- Não há consumidores externos identificados. Manter nomes e caminhos das tabelas Gold, atualizar os consumidores deste repositório e publicar o schema de features sem colunas de resultado.
- O modelo principal da Fase 3 é individual, com `alfabetizado` como alvo; a comparação agregada de metas é um resultado analítico distinto.
- A Gold da Fase 2 deve armazenar arquivos para uso futuro; a seleção de features, defasagens e a montagem do dataset de treino ficam para a Fase 3.

## Fora de escopo

Esta spec cobre os pontos sobre metas, estados de resultado e separação da Feature Store geográfica levantados na avaliação da Fase 2. Não inclui engenharia de features para previsão, defasagens temporais, dataset/modelo individual da Fase 3 nem mudanças nos demais feedbacks da banca (eventos sintéticos, quarentena, regras de qualidade, notificações, FinOps ou duração do vídeo).

## Validação pós-implementação

Na execução AWS de 2026-12-04, o processador terminou `SUCCEEDED`, aplicou
71 eventos de alunos e 11 eventos de metas sem registros em quarentena. A Gold
releu 3.868.069 linhas Silver e terminou `SUCCEEDED`, com divergência média de
0,042% na validação cruzada, abaixo do limite de 2%.

Os três comparativos carregaram as metas Silver e registraram correspondências
e ausências por nível. A conferência dos eventos de meta contra os Parquets
confirmou que os alvos de 2024 foram aplicados às linhas existentes: cinco
chaves municipais com indicador, uma linha de UF e uma nacional. Um evento
municipal não tinha linha de indicador correspondente em 2024. Os valores de
meta escolhidos corresponderam aos eventos selecionados após deduplicação.

Foi confirmada a regra de chave anual: `ano` faz parte da chave de negócio do
evento e do join Gold. Portanto, um evento com `ano=2024` não fornece uma
correspondência para indicadores de 2025 ou 2026, ainda que contenha colunas
com metas desses anos; para esses comparativos é necessário um registro Silver
com o respectivo `ano`.

A inspeção dos nove Parquets confirmou que `_source` não é publicado na Gold e
que `gold_features_*` não contém taxa, meta, gap, status ou rótulo. Em todas as
linhas dos comparativos, `meta_ano_vigente` coincidiu com a coluna anual
correspondente, e os gaps e status estavam coerentes. O snapshot não continha
taxas recalculadas nulas; assim, o estado `Sem Resultado Calculado` foi coberto
pelos testes automatizados, mas não apareceu nos dados desta execução.

Após os eventos, uma consulta agregada no Glue Data Catalog retornou zero
grupos duplicados, zero linhas excedentes e zero chaves nulas na Silver para
`id_aluno + ano`. Isso valida a unicidade do snapshot consultado; não substitui
uma verificação contínua em execuções futuras.

### Testes e hooks locais

- `tests/test_gold_aggregation.py` e os testes relevantes de
  `tests/test_report_generator.py`: 24 passaram; um teste Bronze antigo foi
  excluído da execução focada.
- Suíte completa: 58 passaram e 2 falharam em verificações fora do escopo desta
  mudança: `test_check_null_threshold_exceeded_raises_exception` espera um texto
  de erro diferente do emitido pela função atual; `test_bronze_summary_does_not_report_metadata_as_s3_row_count`
  espera o formato antigo da tabela Bronze.
- Hooks de whitespace, fim de arquivo, Flake8 e Black passaram nos arquivos
  selecionados. O Black não foi aplicado ao arquivo inteiro
  `src/monitor/report_generator.py`, pois `black --check` indicou formatação
  preexistente fora da alteração relacionada a esta spec.
- `git diff --check` passou.
