from consumer_drivers import (_Kafka_consumer,
                              _Schema,
                              _Consumer_subscript,
                              _SingleMessageConsumer)
import init_conf as init_conf

my_topic="kafka-topic"

init_consumer=_Kafka_consumer(config=init_conf.consumer_config)
consumer_sub=_Consumer_subscript(init_consumer,init_conf.consumer_topic)
init_schema=_Schema(schema_config=init_conf.consumer_schema_registry_config,
                    json_schema_str=init_conf.consumer_json_schema_str)

_SingleMessageConsumer(init_consumer,init_schema).do_it(init_conf.consumer_topic)