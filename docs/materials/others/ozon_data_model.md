# Модель исходных данных Ozon Demand Service

## Назначение

Модель определяет состав исходных данных, необходимых для последующего прогнозирования спроса и планирования запасов FBO. Данные группируются по предметным областям и сохраняются в гранулярности, предусмотренной методами Ozon Seller API. Каждый набор содержит служебные поля `seller_id` и `observed_at`, идентифицирующие кабинет продавца и момент получения данных. Вложенные структуры API обозначены через точку, массивы — через `[]`. Для файловых отчётов сохранены исходные названия столбцов. Перечень фиксирует содержательные поля, которые выявили в ходе исследования API.

## 1. Каталог товаров

Каталог описывает ассортимент продавца, идентификаторы карточек и SKU, состояние товаров, их физические и категорийные характеристики. Метод `/v3/product/list` используется для перечисления идентификаторов; запросы с `visibility=ALL` и `visibility=ARCHIVED` позволяют охватить неархивный и архивный ассортимент. Информация о карточках и характеристики загружаются независимо.

| Набор данных | Метод API | Гранулярность |
|---|---|---|
| `product_catalog` | `/v3/product/info/list` | Карточка товара (`id` соответствует `product_id`) |
| `product_attributes` | `/v4/product/info/attributes` | Карточка товара (`id`) |

| Набор данных | Группа | Поля |
|---|---|---|
| `product_catalog` | Идентификация | `id`, `sku`, `offer_id`, `name`, `barcodes` |
| | Классификация | `description_category_id`, `type_id`, `model_info` |
| | Состояние | `is_archived`, `is_autoarchived`, `is_discounted`, `statuses`, `availabilities`, `created_at`, `updated_at` |
| | Соответствие SKU | `sources[]` (`sku`, `source`, `created_at`, `shipment_type`, `quant_code`) |
| `product_attributes` | Идентификация | `id`, `sku`, `offer_id`, `type_id` |
| | Физические характеристики | `height`, `depth`, `width`, `dimension_unit`, `weight`, `weight_unit` |
| | Категорийные характеристики | `attributes[]` (`id`, `complex_id`, `values[]`) |

Соответствие `product_id` и SKU не всегда взаимно однозначно, поэтому необходимо сохранять массив `sources[]`.

## 2. Продажи и отправления

Детализированные отправления FBO (Fulfillment by Operator) и файловый отчёт об отправлениях образуют два самостоятельных исходных набора. Первый содержит структуру заказа, причины отмен, цены и применённые акции; второй дополняет её фактическими логистическими датами и региональными сведениями.

| Набор данных | Метод API | Гранулярность |
|---|---|---|
| `fbo_postings` | `/v3/posting/fbo/list` | Отправление (`posting_number`) с вложенными товарными позициями |
| `postings_report` | `/v1/report/postings/create` | Товарная позиция отправления (`Номер отправления`, `SKU`) |

| Набор данных | Группа | Поля |
|---|---|---|
| `fbo_postings` | Идентификация | `posting_number`, `order_id`, `order_number` |
| | Время и статус | `created_at`, `in_process_at`, `status`, `substatus`, `cancel_reason_id`, `cancellation` |
| | Товарные позиции | `products[]` (`sku`, `offer_id`, `name`, `quantity`, `price.amount`, `price.currency`, `is_marketplace_buyout`) |
| | География и доставка | `analytics_data` (`warehouse_id`, `warehouse_name`, `city`, `delivery_type`, `is_premium`, `is_legal`, `payment_type_group_name`); `financial_data` (`cluster_from`, `cluster_to`) |
| | Ценовые условия | `financial_data.products[]` (`product_id`, `price`, `old_price`, `total_discount_value`, `total_discount_percent`, `actions`, `payout`, `commission`) |
| `postings_report` | Идентификация и количество | `Номер заказа`, `Номер отправления`, `Откуда заказ`, `SKU`, `Артикул`, `Название товара`, `Количество`, `Статус` |
| | Логистические даты | `Принят в обработку`, `Дата отгрузки`, `Фактическая дата передачи в доставку`, `Дата доставки` |
| | Ценовые условия | `Сумма для расчета тарифа`, `Оплачено покупателем`, `Код валюты покупателя`, `Стоимость доставки` |
| | География | `Кластер отгрузки`, `Кластер доставки`, `Склад отгрузки`, `Регион доставки`, `Город доставки`, `Способ доставки` |
| | Дополнительные сведения | `Объект размещения`, `Связанные отправления`, `Выкуп товара`, `Объемный вес товаров, кг`, `Сегмент клиента`, `Юридическое лицо`, `Способ оплаты` |

Статусы могут изменяться после создания отправления. Сведения обоих источников сохраняются раздельно, поскольку они описывают одни и те же хозяйственные события и частично дублируют друг друга.

## 3. Аналитика спроса

Набор `analytics_daily` формируется методом `/v1/analytics/data` с измерениями `sku` и `day`. Одна запись соответствует одному SKU за календарный день. Метрики покупательской активности доступны без детализации по складам и кластерам.

| Группа | Поля |
|---|---|
| Измерения | `sku`, `date` (из `dimensions`) |
| Заказы | `ordered_units`, `revenue` |
| Покупательская активность | `hits_view`, `hits_tocart`, `session_view` |
| Исполнение заказов | `delivered_units`, `cancellations`, `returns` |


## 4. Складские остатки

Набор `stock_snapshot` формируется методом `/v1/analytics/stocks`. Его гранулярность определяется сочетанием момента наблюдения, `sku` и `warehouse_id`. Метод описывает текущее состояние товаров в складской сети и не предусматривает запрос на историческую дату.

| Группа | Поля |
|---|---|
| Идентификация и география | `sku`, `offer_id`, `name`, `warehouse_id`, `warehouse_name`, `cluster_id`, `cluster_name`, `macrolocal_cluster_id` |
| Состояние запасов | `available_stock_count`, `valid_stock_count`, `waiting_docs_stock_count`, `expiring_stock_count`, `transit_defect_stock_count`, `stock_defect_stock_count`, `excess_stock_count`, `other_stock_count`, `stock_not_being_sold` |
| Пополнение | `requested_stock_count`, `transit_stock_count`, `inbound_replenishment` |
| Движение и возвраты | `return_from_customer_stock_count`, `return_to_seller_stock_count`, `waiting_docs_to_export_stock_count`, `outbound_pending_delivery`, `outbound_returns_picking`, `outbound_returns_ready_to_ship`, `outbound_returns_return_to_seller` |
| Оборачиваемость товара | `ads`, `idc`, `turnover_grade`, `days_without_sales` |
| Оборачиваемость в кластере | `ads_cluster`, `idc_cluster`, `turnover_grade_cluster`, `days_without_sales_cluster` |
| Характеристики размещения | `item_tags`, `placement_zone` |

Показатели оборачиваемости товара и кластера повторяются в складских строках. На этапе загрузки сохраняется исходная детализация без расчёта агрегатов.

## 5. Историческое размещение

Набор `placement_daily` формируется методом `/v1/report/placement/by-products/create`. Одна запись соответствует SKU на конкретном складе за календарный день. Метод предоставляет историю размещения, включая количество товаров на складе, объём и стоимость хранения.

| Группа | Поля |
|---|---|
| Идентификация | `Дата`, `SKU`, `Артикул`, `Склад` |
| Характеристики | `Категория товара`, `Описательный тип`, `Признак товара` |
| Размещённый товар | `Кол-во экземпляров`, `Суммарный объем в миллилитрах` |
| Платное размещение | `Кол-во платных экземпляров`, `Платный объем в миллилитрах`, `Начисленная стоимость размещения` |


## 6. Цены

Набор `price_snapshot` формируется методом `/v5/product/info/prices`. Его гранулярность соответствует моменту наблюдения, `product_id` и стране ценового индекса `price_index_country`, которая сохраняется из запроса. Метод предоставляет текущие условия ценообразования, показатели сопоставления цен и сведения о маркетинговых механиках.

| Группа | Поля |
|---|---|
| Идентификация | `product_id`, `offer_id`, `price_index_country` |
| Ценовые условия | `price.price`, `price.old_price`, `price.marketing_seller_price`, `price.min_price`, `price.net_price`, `price.currency_code`, `price.vat` |
| Ценовые индексы | `price_indexes` (включая доступные индексы Ozon, внешних площадок и конкурентов) |
| Маркетинговые условия | `marketing_actions` (`actions[]` с полями `title`, `value`, `date_from`, `date_to`; `current_period_from`, `current_period_to`, `ozon_actions_exist`) |

Исторические цены на витрине недоступны посредством этого метода. Состояние цены и ценовых индексов сохраняется на момент наблюдения.

## 7. Промоакции

Сведения об акциях Ozon и составе участвующих товаров загружаются двумя методами. Первый описывает условия доступных продавцу акций и сроки их действия. Второй содержит индивидуальные условия участия товаров, включая акционные цены, бустинг и цены на витрине.

| Набор данных | Метод API | Гранулярность |
|---|---|---|
| `actions_snapshot` | `/v1/actions` | Момент наблюдения × акция (`id`) |
| `action_products_snapshot` | `/v2/actions/products` | Момент наблюдения × `action_id` × товар (`id` соответствует `product_id`) |

| Набор данных | Группа | Поля |
|---|---|---|
| `actions_snapshot` | Идентификация и период | `id`, `title`, `date_start`, `date_end`, `auto_add_dates` |
| | Условия и участие | `action_type`, `discount_type`, `discount_value`, `is_participating`, `potential_products_count`, `participating_products_count`, `is_voucher_action` |
| `action_products_snapshot` | Идентификация | `action_id` (из запроса), `id`, `add_mode`, `is_quarantined` |
| | Ценовые условия | `price`, `action_price`, `max_action_price`, `min_seller_price`, `website_prices`, `alert_max_action_price_failed` |
| | Бустинг | `current_boost`, `min_boost`, `max_boost`, `price_min_elastic`, `price_max_elastic` |
| | Товарные условия | `stock`, `min_stock`, `recommended_stock` |

Методы возвращают наблюдаемое состояние доступных акций и участия товаров, а не исторический архив участия. Период действия акции не определяет автоматически период участия каждого товара.

## 8. Поставки

Метод `/v3/supply-order/list` предоставляет идентификаторы заявок на поставку. По ним методом `/v3/supply-order/get` получаются сведения о заявках и вложенных поставках. Метод `/v1/supply-order/bundle` возвращает товарный состав отдельной поставки по её `bundle_id`. Подтверждена доступность исторических заявок и их состава за 2024 год.

| Набор данных | Метод API | Гранулярность |
|---|---|---|
| `supply_orders` | `/v3/supply-order/get` | Заявка (`order_id`) с вложенными поставками |
| `supply_items` | `/v1/supply-order/bundle` | Товарная позиция (`bundle_id`, `sku`) |

| Набор данных | Группа | Поля |
|---|---|---|
| `supply_orders` | Заявка и статус | `order_id`, `order_number`, `created_date`, `state`, `state_updated_date`, `order_tags` |
| | Пункт отгрузки и таймслот | `dropoff_warehouse`, `timeslot.timeslot.from`, `timeslot.timeslot.to`, `timeslot.timezone_info` |
| | Вложенные поставки | `supplies[]` (`supply_id`, `bundle_id`, `state`, `is_crossdock`, `macrolocal_cluster_id`, `storage_warehouse.warehouse_id`, `storage_warehouse.name`) |
| `supply_items` | Идентификация | `bundle_id` (из запроса), `sku`, `product_id`, `offer_id`, `name`, `barcode` |
| | Состав | `quantity`, `quant`, `volume_in_litres`, `total_volume_in_litres` |

Состав поставки не является подтверждением фактически принятого количества по каждому SKU. Дата изменения статуса заявки не гарантирует дату поступления товара в доступные остатки.

## 9. Склады и кластеры

Набор `cluster_directory` формируется методом `/v1/cluster/list` с охватом России и СНГ. Ответ содержит кластер и вложенные сведения о его складах; соответствия сохраняются на момент наблюдения.

| Группа | Поля |
|---|---|
| Кластер | `id`, `name`, `type` (исходные идентификатор, название и тип кластера) |
| Склады | `logistic_clusters[].warehouses[]` (`warehouse_id`, `name`, `type`) |

Актуальный справочник не гарантирует идентификации всех складов, присутствовавших в исторических отчётах. Исходные названия складов сохраняются в соответствующих наборах данных независимо от наличия в справочнике.

---

Вспомогательные методы `/v3/product/list`, `/v3/supply-order/list` и `/v1/report/info` обеспечивают получение идентификаторов и файлов; самостоятельные предметные наборы для них не вводятся. Модель не включает производные витрины, вручную реконструированную историю и источники beta.

[Документация Ozon Seller API](https://docs.ozon.ru/api/seller/)
