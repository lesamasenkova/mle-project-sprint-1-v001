# Базовая модель оценки стоимости квартир

Проект первого спринта курса ML-инженерии. Модель прогнозирует цену квартиры в рублях по характеристикам квартиры и дома. Airflow собирает и очищает данные в PostgreSQL. DVC воспроизводит разбиение выборки, обучение и оценку модели.

На тестовой выборке средняя абсолютная ошибка случайного леса составила **5,35 млн ₽**. Для сравнения, прогноз медианной ценой обучающей выборки даёт ошибку **10,79 млн ₽**. Случайный лес уменьшил MAE на **50,4%**.

## Данные и подготовка

Исходные таблицы — `public.flats` (141 362 квартиры) и `public.buildings` (24 620 домов). Данные из архива курса загружены в персональную PostgreSQL. Целевая переменная — `price`.

| DAG Airflow | Что выполняет | Результат |
|---|---|---|
| `housing_collect` | Присоединяет характеристики дома по `flats.building_id = buildings.id` и проверяет число строк | `hp_raw` |
| `housing_clean` | Удаляет полные дубликаты, проверяет идентификаторы, цену и площадь, заменяет некорректные значения отдельных признаков пропусками | `hp_clean` |

После объединения все идентификаторы квартир уникальны. У двух квартир площадь кухни вышла за допустимые границы. Эти значения заменены пропусками. После очистки сохранились все 141 362 строки. Правила реализованы в [housing_rules.py](part1_airflow/dags/housing_rules.py), результаты проверки и графики — в [ноутбуке очистки](part1_airflow/notebooks/cleaning.ipynb).

## Обучение и результаты

Данные разделены по домам с помощью `GroupShuffleSplit` (`random_state=42`): квартиры одного дома попадают только в одну выборку. В обучающей выборке 112 765 квартир, в тестовой — 28 597. Числовые пропуски заполняются медианами обучающей выборки, категориальные признаки кодируются методом one-hot. Преобразования и случайный лес из 80 деревьев сохранены в одном sklearn-пайплайне.

| Метрика на тестовой выборке | Значение |
|---|---:|
| MAE случайного леса | 5 353 928,35 ₽ |
| RMSE случайного леса | 66 699 881,42 ₽ |
| MAE медианного прогноза | 10 785 146,44 ₽ |

[Метрики запуска](part2_dvc/metrics.json) · [Параметры модели и разбиения](part2_dvc/params.yaml) · [Стадии DVC](part2_dvc/dvc.yaml)

**S3-бакет:** `mle-20261129-e4ba6337e7b8`  
**Обученная модель:** `s3://mle-20261129-e4ba6337e7b8/housing-baseline/baseline.joblib`

## Как воспроизвести на учебной ВМ

Команды рассчитаны на Bash и Python 3.10. Для запуска нужны доступ к PostgreSQL с исходными таблицами и право записи в рабочую схему. Оба DAG при повторном запуске обновляют содержимое своих выходных таблиц.

### 1. Установить зависимости

```bash
git clone https://github.com/lesamasenkova/mle-project-sprint-1-v001.git
cd mle-project-sprint-1-v001

python3 -m venv .venv-airflow
.venv-airflow/bin/python -m pip install "apache-airflow[postgres]==2.7.3" pandas \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.7.3/constraints-3.10.txt

python3 -m venv .venv-housing
source .venv-housing/bin/activate
python -m pip install -r part2_dvc/requirements.txt
python -m ipykernel install --user --name housing-baseline --display-name "Python (housing-baseline)"
```

### 2. Настроить PostgreSQL

Ноутбук и скрипт выгрузки читают файл `.env` из корня репозитория. Поля заполняются значениями персональной БД из учебного кабинета:

```dotenv
DB_DESTINATION_HOST='<хост>'
DB_DESTINATION_PORT='<порт>'
DB_DESTINATION_NAME='<имя базы>'
DB_DESTINATION_USER='<пользователь>'
DB_DESTINATION_PASSWORD='<пароль>'
```

Для Airflow используется подключение `housing_project_db` к той же базе. Следующие команды формируют его в текущем терминале из локального `.env` и инициализируют служебную базу Airflow. Настройка SSL соответствует использованному в проекте подключению к персональной БД.

```bash
export PGSSLMODE=require
export AIRFLOW_HOME="$HOME/airflow-housing"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/part1_airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
AIRFLOW_CONN_HOUSING_PROJECT_DB=$(python - <<'PY'
import json
from dotenv import dotenv_values

db = dotenv_values(".env", interpolate=False)
print(json.dumps({
    "conn_type": "postgres",
    "host": db["DB_DESTINATION_HOST"],
    "port": int(db["DB_DESTINATION_PORT"]),
    "schema": db["DB_DESTINATION_NAME"],
    "login": db["DB_DESTINATION_USER"],
    "password": db["DB_DESTINATION_PASSWORD"],
    "extra": {"sslmode": "require"},
}))
PY
)
export AIRFLOW_CONN_HOUSING_PROJECT_DB
.venv-airflow/bin/airflow db migrate
```

### 3. Собрать и очистить данные

Из корня репозитория в том же терминале:

```bash
.venv-airflow/bin/airflow dags test housing_collect 2026-12-11
.venv-airflow/bin/airflow dags test housing_clean 2026-12-11
```

Ожидаемый результат на исходных данных курса — по 141 362 строки в `hp_raw` и `hp_clean`. Для повторного анализа открыть [cleaning.ipynb](part1_airflow/notebooks/cleaning.ipynb) в VS Code, выбрать ядро **Python (housing-baseline)** и выполнить все ячейки. Ноутбук читает `hp_raw`.

### 4. Обучить и оценить модель

В активированном окружении `.venv-housing`:

```bash
cd part2_dvc
python scripts/export.py
dvc repro
dvc metrics show
```

Скрипт выгружает `hp_clean` в `data/clean.csv`. DVC выполняет стадии `split`, `train` и `evaluate`. После запуска обученная модель находится в `part2_dvc/models/baseline.joblib`, метрики — в `part2_dvc/metrics.json`.
