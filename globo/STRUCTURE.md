Globo — структура данных (краткое описание)

Найденные файлы/папки:

- `globo/articles/articles_wobody_wourl.parquet` — Parquet-файл со статьями. По названию похоже, что из текста удалено тело/URL (wobody, wourl).
- `globo/behaviors/behaviors_00.parquet`, `behaviors_01.parquet`, ... — пачка Parquet-файлов с поведениями/взаимодействиями (разбиты на части).
- `globo/recommendations/` — пустая папка (в текущей версии репозитория нет файлов).

Замечания

- Данные в формате Parquet — это колонночный формат, удобный для хранения таблиц больших размеров. Для просмотра/анализа использовать `pandas.read_parquet(...)` или `pyarrow.parquet`.
- Я не смог напрямую просмотреть содержимое Parquet (парсинг Parquet удобнее в Python). На следующем шаге можно запустить скрипт на Python, который выведет схемы колонок (dtypes) и первые строки (например, pandas.read_parquet(..., columns=[...]).

Вероятная схема (ориентировочно)

- articles: `article_id`, `title`, `category`, `published_time`, — тело/URL, возможно, удалены (по названию файла).
- behaviors: `user_id`, `timestamp`, `history` (список), `impressions` (пары article_id/click)

Рекомендации

- Для приведения Globo к единому виду (как MIND) — читать Parquet батчами, нормализовать колонки и экспортировать в CSV/Parquet с согласованной схемой `user_id,item_id,clicked,timestamp,context...`.
