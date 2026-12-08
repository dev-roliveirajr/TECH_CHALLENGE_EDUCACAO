# Notebooks de inspeção e análise exploratória

Os notebooks incluem a inspeção dos schemas Parquet da camada Bronze e a
análise exploratória dos datasets Gold sincronizados para `data/features/`.

## Inspeção dos schemas Bronze

O notebook `inspect_bronze_schemas.ipynb` imprime o schema das oito entidades
Bronze diretamente dos prefixos S3 e inclui uma célula opcional para medir a
correspondência e as chaves duplicadas dos três joins atuais da Silver. Ele usa
as credenciais AWS e o bucket definidos no `.env`.

Abra `notebooks/inspect_bronze_schemas.ipynb` no VS Code ou Jupyter e execute
as células na ordem. O kernel deve usar o ambiente `.venv` do projeto.

## Como executar

1. Execute a pipeline batch para gerar e sincronizar os datasets:

   ```bash
   python src/pipeline_batch.py
   ```

2. Abra o notebook:

   ```bash
   jupyter notebook notebooks/eda_analytics.ipynb
   ```

## Conteúdo de `eda_analytics.ipynb`

1. Carregamento separado das tabelas Gold de features, indicadores e
   comparativos.
2. Status municipal em relação à meta pactuada do próprio ano.
3. Ranking de UFs com taxas e metas anuais por UF.
4. Evolução nacional das taxas e metas disponíveis.
5. Distribuição municipal do gap para a meta anual.
6. Correlação entre variáveis descritivas, sem incluir taxa/meta/gap/status como
   features.

As tabelas `gold_features_*` não incluem os resultados da comparação. As
tabelas `gold_desempenho_vs_metas*` contêm taxa, meta, gap e status para
visualização e análise. O notebook valida essa separação e usa cada conjunto
para o propósito apropriado.

## Regras e limitações

- A taxa de alfabetização é calculada como média ponderada por `peso_aluno`.
- As metas variam por ano e geografia; não se deve tratar 80% como meta de todos
  os anos. 80% é a meta pactuada de 2030.
- A meta pública de UF/Brasil compara com a taxa agregada das redes Estadual
  (`"2"`) e Municipal (`"3"`), identificada como rede `"5"`.
- Metas são compartilhadas entre séries, mas taxa, gap e status permanecem
  separados por série.
- `_source` é mantido na Silver para rastreabilidade. A Gold agrega os registros
  ativos por chave analítica, sem separar taxas ou comparativos por proveniência;
  após um upsert, eventos válidos participam dos mesmos agregados.
- A Gold da Fase 2 armazena os dados para reutilização futura. O notebook não
  constrói o dataset de treino nem define as features do modelo da Fase 3.
