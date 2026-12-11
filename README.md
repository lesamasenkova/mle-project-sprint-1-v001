# Проект 1 спринта

Добро пожаловать в репозиторий-шаблон Практикума для проекта 1 спринта. Цель проекта — создать базовое решение для предсказания стоимости квартир Яндекс Недвижимости.

Полное описание проекта хранится в уроке «Проект. Разработка пайплайнов подготовки данных и обучения модели» на учебной платформе.

Здесь укажите имя вашего бакета:
`mle-20261129-e4ba6337e7b8`

Обученная модель: `s3://mle-20261129-e4ba6337e7b8/housing-baseline/baseline.joblib`

## Запуск на учебной ВМ

Команды ниже выполняются из корня клонированного репозитория, в который распакован архив. Используйте Python 3.10 или 3.11. Корневой requirements.txt — исходный список версий курса, включая Airflow 2.7.3. Для обучения выделен отдельный набор из этого списка.

1. Подготовьте окружение модели и ядро ноутбука:

```bash
python3 -m venv .venv-housing
source .venv-housing/bin/activate
python -m pip install -r part2_dvc/requirements.txt
python -m ipykernel install --user --name housing-baseline --display-name "Python (housing-baseline)"
```

2. В корне создайте локальный файл .env с параметрами персональной БД из кабинета. Он нужен ноутбуку и скрипту выгрузки:

```dotenv
DB_DESTINATION_HOST='ваш хост'
DB_DESTINATION_PORT='ваш порт'
DB_DESTINATION_NAME='имя базы'
DB_DESTINATION_USER='пользователь'
DB_DESTINATION_PASSWORD='пароль'
```

3. В учебном Airflow откройте Admin → Connections и создайте подключение типа Postgres с ID `housing_project_db` к той же персональной БД. Перенесите оба файла из `part1_airflow/dags/` в каталог DAG этой установки. В среде Airflow должны быть pandas и postgres provider из списка курса. В соединении должны быть видны flats и buildings, а целевая схема должна разрешать запись. При необходимости укажите TLS-параметры из кабинета для обоих клиентов. Имена hp_raw и hp_clean предназначены для выходных таблиц проекта: повторный запуск заменяет их содержимое.

4. Откройте DAGs → housing_collect → Trigger DAG. Дождитесь success. Функция collect_dag в housing_project.py объединяет flats.building_id с buildings.id, проверяет число строк и сохраняет результат в hp_raw. Откройте part1_airflow/notebooks/cleaning.ipynb с ядром Python (housing-baseline), выполните Run All, заполните вывод по полученным числам и сохраните. Функция clean из housing_rules.py используется в ноутбуке и в DAG. Запустите housing_clean (функция cleaning_dag), дождитесь success и сверьте число строк в логе с ноутбуком.

5. В активированном окружении модели выполните:

```bash
cd part2_dvc
python scripts/export.py
if ! dvc root >/dev/null 2>&1; then dvc init --subdir; fi
dvc repro
dvc metrics show
ls -lh dvc.lock metrics.json models/baseline.joblib
```

Скрипты split.py, train.py и evaluate.py лежат в part2_dvc/scripts. Зависимости стадий заданы в part2_dvc/dvc.yaml, параметры в part2_dvc/params.yaml. Разбиение по домам предотвращает попадание квартир одного дома в обе выборки. Для строк без building_id используется отдельная группа по квартире. Лес предсказывает цену, медианная импутация обучается на train. MAE показывает среднюю ошибку в единицах цены, RMSE сильнее реагирует на крупные ошибки. Медианный прогноз использует только цены train.

6. В S3-клиенте курса откройте свой бакет и загрузите файл part2_dvc/models/baseline.joblib как housing-baseline/baseline.joblib. Проверьте размер объекта. Впишите название бакета в начало README и заполните результаты ниже.

| Результат | Значение после запуска |
|---|---|
| Строк до / после очистки | 141362 / 141362 |
| Размер train / test | 112765 / 28597 |
| MAE / RMSE модели | 5353928.35 / 66699881.42 ₽ |
| MAE прогноза медианой | 10785146.44 ₽ |
| Ключ объекта S3 | housing-baseline/baseline.joblib |

7. Перед сдачей проверьте выполненный ноутбук, логи двух DAG, наличие таблиц, модели в S3, part2_dvc/dvc.lock и metrics.json. В GitHub отправляют код и результаты без .env, данных и ключей доступа. В Практикуме сдача запускается отдельно из урока проекта.
