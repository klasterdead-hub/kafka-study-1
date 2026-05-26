# kafka-study-1

Test jenkins2
[INFO]

Файлы:
* init_conf.py              -  настройки для запуска продюсера-генератора и двух консьюмиров
* producer_drivers.py       -  необходимые классы для запуска продюсера и отправки сообщений в брокер
* consumer_drivers.py       -  необходимые классы для запуска консьюмера и получения сообщений от брокер
* producer.py               -  запуск продюсера
* SingleMessageConsumer.py  -  запуск консьюмера с автокоммитом и считыванием сообщений по одному
* BatchMessageConsumer.py   -  запуск консьюмера с коммитом и считыванием пачек по 10 сообщений

init_conf.py
Основные настройки для запуска producer.py, SingleMessageConsumer.py, BatchMessageConsumer.py.
Для продюсера - секция Producer section
Для консьюмера - секция Consumer section

producer_drivers.py
class _Schema               -  инициализация схемы через Schema Registry сервис
class _Kafka_producer       -  инициализация/подключение к брокерам
class _Send_msg             -  проверка доставки, отправка и серилизация

consumer_drivers.py
class _Kafka_consumer         -  инициализация/подключение к брокерам
class _Schema                 -  инициализация схемы через Schema Registry сервис
class _Consumer_subscript     -  подписка
class _SingleMessageConsumer  -  запуска получения сообщений с автокоммитом и считыванием сообщений по одному
class _BatchMessageConsumer   -  запуска получения сообщений с коммитом и считыванием пачек по 10 сообщений

producer.py
Получает неоюходимые данные из init_conf.py и запускает генератор-продюсер для отправки сообщений в кафку, через producer_drivers.py

SingleMessageConsumer.py
Получает неоюходимые данные из init_conf.py и запускает консьюмера, который автокомитит сообщения по одному

BatchMessageConsumer.py
Получает неоюходимые данные из init_conf.py и запускает консьюмера, который коммитит сообщения пачками по 10



[HOW RUN]

1) Выполнить команды из how_build.txt
2) Поднимется 3 сервиса: продюсер и 2 консьюмера
3) Проверить можно через docker logs -f <producer-container/consumer-container>