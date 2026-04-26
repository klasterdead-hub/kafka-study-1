################
#Producer section
################

producer_topic="kafka-topic"


producer_config = {
    "bootstrap.servers": "192.168.0.122:9092",
    "acks": "all",
    "retries": 3,
} 


producer_schema_registry_config = {
   "url": "http://192.168.0.122:8086"
}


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
producer_number_msg=20


################
#Consumer section
################

consumer_topic="kafka-topic"


#Config with autocommit
#consumer_config = {
#    "bootstrap.servers": "192.168.0.122:9092",
#    "group.id": "my-group2",
#    "auto.offset.reset": "earliest",
#    "enable.auto.commit":True,
#    "fetch.wait.max.ms":600,
#    "fetch.min.bytes":10,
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


consumer_schema_registry_config = {
   "url": "http://192.168.0.122:8086"
}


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