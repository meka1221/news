MIND — структура данных (краткое описание)

Файлы в папке `MIND/MINDlarge_{train,dev,test}`

- `news.tsv` — информация о статьях. Каждая строка (TSV) содержит как минимум следующие поля (табуляция-разделитель):

  1. `news_id` (пример: `N88753`)
  2. `category` (пример: `lifestyle`)
  3. `subcategory` (пример: `newsscienceandtechnology`)
  4. `title` (строковый заголовок)
  5. `abstract` (короткое описание / lead)
  6. `url` (ссылка на источник)
  7. `title_entities_json` (JSON-массив сущностей, найденных в заголовке)
  8. `abstract_entities_json` (JSON-массив сущностей, найденных в анонсе)

  Пример (усечённо):
  N88753<TAB>lifestyle<TAB>lifestyleroyals<TAB>The Brands Queen Elizabeth...<TAB>Shop the notebooks...<TAB>https://...<TAB>[{"Label": "Prince Philip"...}]<TAB>[]

- `behaviors.tsv` — взаимодействия пользователей. Формат типичен для MIND:

  1. `impression_id` (или порядковый номер)
  2. `user_id` (пример: `U87243`)
  3. `timestamp` (пример: `11/10/2019 11:30:54 AM`)
  4. `history` — пробел-разделённый список ID статей, которые пользователь видел ранее (может быть пустым)
  5. `impressions` — пробел-разделённый список пар `newsID-click` (например `N94157-1` где `1` = клик)

  Пример (усечённо):
  1<TAB>U87243<TAB>11/10/2019 11:30:54 AM<TAB>N8668 N39081 ...<TAB>N97778-0 N32954-0 N94157-1 ...

- Эмбеддинги:
  - `entity_embedding.vec` — строки: `WikidataId<TAB>val1<TAB>val2...` (в нашем примере первая колонка — идентификатор типа `Q34433`).
  - `relation_embedding.vec` — строки: `RelationId<TAB>val1<TAB>val2...` (идентификатор типа `P31`).
  - На экспериментальных данных размерность эмбеддингов: 101 (проверено по первой строке: 1 ID + 101 чисел).

Замечания и особенности

- `news.tsv` и `behaviors.tsv` большие (>50MB) — поэтому для выборки я читал первые строки через терминал.
- `title` и `abstract` могут содержать табуляции/переводы строки — при парсинге лучше использовать строгий TSV-парсер (pandas.read_csv(sep='\t', engine='python') или csv.reader с учётом кавычек) и проверять количество полей.

Рекомендации для конвертации

- При конвертации в единый CSV/таблицу рекомендую извлечь из `news.tsv`: `news_id, category, subcategory, title, abstract, url` и сохранить `title_entities_json`/`abstract_entities_json` как JSON-строки или развернуть в отдельную таблицу.
- Для `behaviors.tsv` — распарсить `history` в отдельную колонку (список) и `impressions` — в пары `{news_id, clicked}`; итоговый unified CSV: `user_id,item_id,clicked,timestamp,impression_id,history_len,...`.
