
from producer_drivers import (_Schema,
                     _Kafka_producer,
                     _Send_msg)
import init_conf as init_conf





#1) Init schema

init_schema=_Schema(schema_config=init_conf.producer_schema_registry_config,
                    json_schema_str=init_conf.producer_json_schema_str)

#2) Init kafka-prod

init_kafka_prod=_Kafka_producer(config=init_conf.producer_config)

#3) Отправка заданного кол-ва сообщений из init_conf.
# Нечетным - устанавливается ключ "SideA", а четным - "SideB" 

for i in range(0,init_conf.producer_number_msg):
    key_set="SideA"
    if i%2==0:
        key_set="SideB"
    message_value = {"id_node": i, "name_node": f"cisco-{str(i)}"}
    send=_Send_msg(init_schema,init_kafka_prod).do_it(topic_get=init_conf.producer_topic,
                        key_get=key_set,
                        value_get=message_value)
    
