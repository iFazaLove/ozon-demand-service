# Ozon Demand Service

## TODO

- Запросить апи ключ с уровнем доступа как минимум до роли "Description Category". Сейчас, например, метод v1/description-category/attribute не работает! Список не работающим методов из-за роли:
    - /v4/posting/fbs/list
    - v1/description-category/attribute
    - /v1/returns/list
- Сделать модель данных: справочник товаров, терреторий, цены, промо акции комиссии, остатки, возвраты покупателей, история продаж
- Разобраться с выгрузкой остатков от Глеба
- Продолжить исследовать методы апи

## Структура репозитория


| Путь                                                         | Что здесь хранится                                                                                                                          |
| ------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`pyproject.toml`](pyproject.toml), `uv.lock`, `.python-version` | Общие зависимости и инструменты Python. Версия для разработки — 3.12.                                       |
| [`src/ozon_demand_service/`](src/ozon_demand_service/)           | Python-код приложения. Здесь будут FastAPI, загрузка данных, прогнозирование и оптимизация. |
| [`config/`](config/)                                             | Настройки запуска приложения и шаблон переменных окружения.                                             |
| [`frontend/`](frontend/)                                         | Веб-кабинет и конфигурация клиента.                                                                                           |
| [`data/`](data/)                                                 | Описание форматов и синтетические входные данные.                                                                |
| [`experiments/`](experiments/)                                   | Ноутбуки Jupyter для исследований и сравнения моделей.                                                              |
| [`infra/`](infra/)                                               | Конфигурация Airflow, MLflow и S3-совместимого хранилища.                                                                 |

Целевые модули и форматы обмена описаны в [документе по архитектуре](docs/architecture.md). Этапы, критерии готовности и ближайшие задачи записаны в [ROADMAP.md](ROADMAP.md).

## Запуск в контейнерах

Из корня репозитория с Docker и Docker Compose. Команды используют [`compose.yaml`](compose.yaml).

```bash
# Собрать образ приложения и проверить импорт установленного пакета.
docker compose run --build --rm python

# Собрать образ с зависимостями разработки и запустить Ruff.
docker compose run --build --rm checks
```

## Локальная настройка pre-commit

Установите [uv](https://docs.astral.sh/uv/getting-started/installation/) на рабочей машине и выполните из корня репозитория:

```bash
uv --version
uv sync --locked
uv run --locked pre-commit install
uv run --locked pre-commit run --all-files
```

При коммите запускаются проверки из [`.pre-commit-config.yaml`](.pre-commit-config.yaml).
