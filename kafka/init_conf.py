################
#Producer section
################

#Имя топика для продюссера
producer_topic="kafka-topic"

#Подлкючение к брокеру
producer_config = {
    "bootstrap.servers": "192.168.0.122:9092",
    "acks": "all",          #At Least Once
    "retries": 3,           #кол-во попыток подключения
} 

#Подключение к schema registry
producer_schema_registry_config = {
   "url": "http://192.168.0.122:8086"
}

#"Шаблон" схемы
producer_json_schema_str="""
{
 "$schema": "http://json-schema.org/draft-07/schema#",
 "title": "Nodes",
 "type": "object",
 "properties": {
   "id_node": {
     "type": "integer"
   },
   "name_node": {
     "type": "string"
   }
 },
 "required": ["id_node", "name_node"]
}
"""

#Кол-во сгенерированных сообщений
producer_number_msg=20


################
#Consumer section
################

#Топик, откуда консьюмер будет считывать сообщения
consumer_topic="kafka-topic"


#Config with autocommit
#consumer_config = {
#    "bootstrap.servers": "192.168.0.122:9092",
#    "group.id": "my-group2",               # група консьюмера
#    "auto.offset.reset": "earliest",       # чтение с самого старого сообщения
#    "enable.auto.commit":True,             # автоматически сохранять офсет
#    "fetch.wait.max.ms":600,               # максимальное время ожидания для получения fetch.min.bytes
#    "fetch.min.bytes":10,                  # обьем данных перед отправкой
#}

#Config without autocommit
consumer_config = {
    "bootstrap.servers": "192.168.0.122:9092",
    "group.id": "my-group2",
    "auto.offset.reset": "earliest",
    "enable.auto.commit":False,
    "fetch.wait.max.ms":600,
    "fetch.min.bytes":10,
}

#Подключение к schema registry
consumer_schema_registry_config = {
   "url": "http://192.168.0.122:8086"
}

#"Шаблон" схемы
consumer_json_schema_str="""
{
 "$schema": "http://json-schema.org/draft-07/schema#",
 "title": "Nodes",
 "type": "object",
 "properties": {
   "id_node": {
     "type": "integer"
   },
   "name_node": {
     "type": "string"
   }
 }
}
"""