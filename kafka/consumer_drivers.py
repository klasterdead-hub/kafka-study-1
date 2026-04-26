from confluent_kafka import Consumer
from confluent_kafka.schema_registry.json_schema import JSONDeserializer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.serialization import StringDeserializer, SerializationContext, MessageField

class _Kafka_consumer:
    def __init__(self,config:dict):
        self.config=config
        self.consumer = Consumer(self.config)

class _Schema:
    def __init__(self,schema_config:dict,json_schema_str:str):
        self.schema_config=schema_config
        self.json_schema_str=json_schema_str
        self.schema_registry_client = SchemaRegistryClient(self.schema_config)
        self.json_deserializer = JSONDeserializer(self.json_schema_str)

class _Consumer_subscript:
    def __init__(self,consumer,topic:str):
        self.consumer=consumer
        self.topic=topic
        self.consumer.consumer.subscribe([self.topic])

class _SingleMessageConsumer:
    def __init__(self,consumer,schema):
        self.consumer=consumer
        self.schema=schema

    def key_deserilizer(self,key_get:str,topic_get:str):
        #Десерилизация ключа
        key_s=StringDeserializer('utf-8')
        key_s1=key_s(key_get, SerializationContext(topic_get, MessageField.VALUE))
        return key_s1
    
    def value_deserilizer(self,value_get:dict,topic_get:str):
        #Десерилизация значений
        value_s=self.schema.json_deserializer
        value_s1=value_s(value_get, SerializationContext(topic_get, MessageField.VALUE))
        return value_s1
    
    def do_it(self,topic_get:str):

        try:
            while True:
                msg = self.consumer.consumer.poll(1)
                if msg is None:
                    print("Сообщений нет")
                    continue
                if msg.error():
                    print(f"Ошибка: {msg.error()}")
                    continue
                else:
                    key = self.key_deserilizer(msg.key(),topic_get)
                    value = self.value_deserilizer(msg.value(),topic_get)
                    print(f"Получено сообщение: {key=}, {value=}, offset={msg.offset()}")

        finally:
            self.consumer.consumer.close()


class _BatchMessageConsumer:
    def __init__(self,consumer,schema):
        self.consumer=consumer
        self.schema=schema

    def key_deserilizer(self,key_get:str,topic_get:str):
        #Десерилизация ключа
        key_s=StringDeserializer('utf-8')
        key_s1=key_s(key_get, SerializationContext(topic_get, MessageField.VALUE))
        return key_s1
    
    def value_deserilizer(self,value_get:dict,topic_get:str):
        #Десерилизация значений
        value_s=self.schema.json_deserializer
        value_s1=value_s(value_get, SerializationContext(topic_get, MessageField.VALUE))
        return value_s1
    
    def do_it(self,topic_get:str):

        try:
            bn=0
            while True:
                bn+=1
                print(f"[Loop {str(bn)}]")
                msgs = self.consumer.consumer.consume(num_messages=10,timeout=1.0)
                if msgs is []:
                    print("Сообщений нет")
                    continue
                for msg in msgs:
                    if msg.error():
                        print(f"Ошибка: {msg.error()}")
                        continue

                    else:
                        key = self.key_deserilizer(msg.key(),topic_get)
                        value = self.value_deserilizer(msg.value(),topic_get)
                        print(f"\tПолучено сообщение: {key=}, {value=}, offset={msg.offset()}")
                if msgs != []:
                    self.consumer.consumer.commit(asynchronous=False)
        finally:
            self.consumer.consumer.close()


