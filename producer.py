import json, time, random
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

vehiculos = ['carro-1', 'carro-2', 'carro-3']

posiciones = {
    v: [4.65 + random.random()/100, -74.1 + random.random()/100]
    for v in vehiculos
}

while True:
    for v in vehiculos:
        posiciones[v][0] += random.uniform(-0.001, 0.001)
        posiciones[v][1] += random.uniform(-0.001, 0.001)

        evento = {
            "vehiculo": v,
            "lat": posiciones[v][0],
            "lon": posiciones[v][1],
            "timestamp": time.time()
        }

        producer.send("ubicaciones", evento)

        print(f"Enviado: {evento}")

    time.sleep(1)