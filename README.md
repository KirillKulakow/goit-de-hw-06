# goit-de-hw-06 — Spark Streaming: алерти з даних сенсорів

Програма читає потік даних сенсорів (температура, вологість) з Kafka, рахує середні значення
у ковзному вікні, порівнює їх з правилами з `alerts_conditions.csv` і записує алерти
у вихідний Kafka-топік.

```
[сенсор 1] ─┐
[сенсор 2] ─┼─► Kafka: building_sensors ─► Spark Structured Streaming ─► Kafka: alerts
[сенсор N] ─┘                                      │
                                       alerts_conditions.csv
```

## Структура проєкту

| Файл | Призначення |
|---|---|
| `docker-compose.yml` | Локальна Kafka (KRaft) + Kafka UI на http://localhost:8080 |
| `configs.py` | Адреса Kafka та назви топіків |
| `1_create_topics.py` | Створює топіки `kirill_kulakov_building_sensors` та `kirill_kulakov_alerts` |
| `2_sensor_producer.py` | Імітує один сенсор: кожні 2 с надсилає `sensor_id`, `timestamp`, `temperature`, `humidity` |
| `3_spark_alerts.py` | Spark Streaming: агрегація, визначення алертів, запис у Kafka |
| `alerts_conditions.csv` | Критерії алертів |

## Як запустити

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d
python 1_create_topics.py
python 2_sensor_producer.py wet  # у двох або більше терміналах
python 3_spark_alerts.py
```

Перед повторним запуском зі зміненою логікою запиту видаліть checkpoint: `rm -rf /tmp/hw6`.

Потрібна Java 17/21 для Spark. Kafka-конектор (`spark-sql-kafka-0-10_2.13:4.3.0`) завантажується автоматично.

## Крок 1. Генерація даних сенсорів

Кожен запуск `2_sensor_producer.py` — це окремий сенсор з випадковим ID. Повідомлення в
топіку `building_sensors` має вигляд:

```json
{"sensor_id": 6151, "timestamp": "2026-11-29T10:12:14+00:00", "temperature": 44.7, "humidity": 77.5}
```

Ключ повідомлення — `sensor_id`, тому всі дані одного сенсора потрапляють в одну партицію і їхній порядок зберігається.

**Профілі сенсора.** Необов'язковий аргумент задає типові умови в приміщенні: `normal`, `hot`, `cold`,
`wet` або `dry`. Кожне вимірювання — це базовий рівень профілю ± шум (±3 °C, ±5 %). Профілі потрібні тому, що
Spark працює із середнім за хвилину. Повністю випадкові значення з широкого діапазону усереднюються до його
середини (~35 °C, ~50 %), а це нормальна зона, тож алерти майже ніколи не спрацьовували б. Реальний датчик
теж не стрибає хаотично, а коливається навколо фактичного рівня.

Spark рахує середнє **по всіх сенсорах разом**, тому сенсори з протилежними профілями (`hot` + `cold`)
«компенсують» один одного. Щоб отримати алерт, запускайте сенсори з однаковим профілем.

Два сенсори працюють одночасно:

![Два продюсери](screenshots/01_sensor_producers.png)

## Крок 2. Агрегація даних

Spark читає топік через `readStream`, розбирає JSON за схемою і перетворює `timestamp` з рядка
на тип `timestamp`. Без цього не працюють `window()` і `withWatermark()`, бо рядок для Spark — лише текст.

```python
sensors_df.withWatermark("timestamp", "10 seconds")
          .groupBy(window("timestamp", "1 minute", "30 seconds"))
          .agg(avg("temperature").alias("t_avg"), avg("humidity").alias("h_avg"))
```

- **Sliding window: 1 хв, крок 30 с.** Вікна перекриваються (`12:00:00–12:01:00`, `12:00:30–12:01:30`, ...),
  тому кожне вимірювання входить у два вікна, а свіже середнє з'являється кожні 30 секунд.
- **Середнє значення** згладжує одиничні викиди. Одне значення 50° серед 25° не викличе тривогу,
  а стабільно висока температура — викличе.
- **Watermark: 10 с.** Spark чекає запізнілі дані не довше 10 секунд після кінця вікна, потім
  закриває вікно й видаляє його стан. Інакше стан зростав би нескінченно.

## Крок 3. Параметри алертів

```
id,humidity_min,humidity_max,temperature_min,temperature_max,code,message
1,0,40,-999,-999,101,"It's too dry"
2,60,100,-999,-999,102,"It's too wet"
3,-999,-999,-300,30,103,"It's too cold"
4,-999,-999,40,300,104,"It's too hot"
```

Діапазон `min..max` задає «погану» зону: якщо середнє в неї потрапляє, спрацьовує алерт.
`-999` означає, що правило цей показник не перевіряє. Файл читається звичайним (не стрімінговим)
`spark.read.csv(..., inferSchema=True)`. Без `inferSchema` колонки були б рядками, і порівняння
стало б текстовим (`"100" < "40"`).

Критерії можна змінювати у файлі без зміни коду.

## Крок 4. Визначення алертів (cross join + фільтр)

Кожне вікно з'єднується з кожним правилом (`crossJoin`), після чого залишаються пари, де
обидва показники відповідають правилу:

```python
temp_ok = ((col("temperature_min") == -999) & (col("temperature_max") == -999)) \
          | col("t_avg").between(col("temperature_min"), col("temperature_max"))
hum_ok  = ((col("humidity_min") == -999) & (col("humidity_max") == -999)) \
          | col("h_avg").between(col("humidity_min"), col("humidity_max"))

alerts_df = avg_df.crossJoin(conditions_df).filter(temp_ok & hum_ok)
```

Приклад: вікно з `t_avg = 29.0`, `h_avg = 72.5` дасть два алерти — 102 (too wet) і 103 (too cold).

Результат у консолі (для налагодження, режим `update`):

![Алерти в консолі Spark](screenshots/02_spark_console_alerts.png)

## Крок 5. Запис у Kafka

Алерти пакуються в `key` (код алерту) і `value` (JSON) та записуються в `kirill_kulakov_alerts`:

```json
{
  "window": {"start": "2026-11-29T12:30:00.000+02:00", "end": "2026-11-29T12:31:00.000+02:00"},
  "t_avg": 35.39,
  "h_avg": 70.03,
  "code": 102,
  "message": "It's too wet",
  "timestamp": "2026-11-29T12:31:45.875+02:00"
}
```

Повідомлення записане після кінця вікна (12:31:00) плюс watermark. Це видно з поля `timestamp`.

Запис у Kafka йде в режимі **`append`**: кожне вікно відправляється **один раз**, коли watermark
його закриває (затримка приблизно 1 хв 10 с). У режимі `update` те саме вікно відправлялося б після
кожного батчу, тобто з'являлися б дублікати. До того ж це були б хибні тривоги на основі неповного
вікна з 2–5 вимірюваннями. Консольний вивід лишається в `update`, щоб результат було видно одразу.

![Алерти в Kafka-топіку](screenshots/03_kafka_alerts_topic.png)
