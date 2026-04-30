import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    'ubicaciones',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

for mensaje in consumer:
    data = mensaje.value

    print(f"""
   Vehículo: {data['vehiculo']}
   Lat: {data['lat']:.5f}
   Lon: {data['lon']:.5f}
-----------------------------
""")