from confluent_kafka import Producer
from confluent_kafka.schema_registry.json_schema import JSONSerializer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.serialization import StringSerializer, SerializationContext, MessageField



class _Schema:
    def __init__(self,schema_config:dict,json_schema_str:str):
        self.schema_config=schema_config
        self.json_schema_str=json_schema_str
        self.schema_registry_client = SchemaRegistryClient(self.schema_config)
        self.json_serializer = JSONSerializer(self.json_schema_str, self.schema_registry_client)
       

class _Kafka_producer:
    def __init__(self,config:dict):
        self.config=config
        self.producer = Producer(self.config) 


class _Send_msg:
    def __init__(self, schema, kafka):
        self.schema=schema
        self.kafka=kafka

    def checker_delivery(self,err,msg):
        #Проверка доставки сообщения
        if err is not None:
            print(f"Message delivery failed: {err}")
        else:
            print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

    def key_serilizer(self,key_get:str,topic_get:str):
        #Серилизация ключа
        key_s=StringSerializer('utf-8')
        key_s1=key_s(key_get, SerializationContext(topic_get, MessageField.VALUE))
        return key_s1
    
    def value_serilizer(self,value_get:dict,topic_get:str):
        #Серилизация значений
        value_s=self.schema.json_serializer
        value_s1=value_s(value_get, SerializationContext(topic_get, MessageField.VALUE))
        return value_s1
    
    def do_it(self,topic_get:str,key_get:str,value_get:dict):
        # Отправка сообщения
        self.kafka.producer.produce(
        topic=topic_get,
        key=self.key_serilizer(key_get,topic_get),
        value=self.value_serilizer(value_get,topic_get),
        callback=self.checker_delivery
        )

        # Очистка очереди сообщений
        self.kafka.producer.flush()




