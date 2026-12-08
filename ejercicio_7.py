# ==============================================================================
# EJERCICIO 7: PRODUCTOR DE LECTURAS DE SENSORES EN KAFKA (SCRIPT EXTERNO)
# ==============================================================================
# Archivo guardado en el servidor: ejercicio_7.py
# Ejecutado desde la terminal de JupyterLab con:
#   python3.8 ejercicio_7.py
# Salida obtenida en consola:
#   Se han enviado 250 lecturas al tema 'activity2dsolanol'.

from kafka import KafkaProducer
import json
import random

# ==============================================================================
# CONFIGURACIÓN DE CONEXIÓN Y TEMA DESTINO
# ==============================================================================
BOOTSTRAP_SERVER = "eimtcld3node1:9092"
topic = "activity2dsolanol"

# ==============================================================================
# INICIALIZACIÓN DEL PRODUCTOR CON SERIALIZADORES AUTOMÁTICOS
# ==============================================================================
# - key_serializer: convierte la clave del sensor (str) a bytes en UTF-8
# - value_serializer: serializa el diccionario a JSON y luego a bytes en UTF-8
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVER,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

# ==============================================================================
# GENERACIÓN Y ENVÍO DE LAS 250 LECTURAS (5 SENSORES)
# ==============================================================================
# Cada mensaje incluye:
# - clave (key): identificador del sensor ('sensor-0' a 'sensor-4')
# - valor (value): JSON con 'sensor', 'seq' (1..250) y 'temperature' (15..30)
for i in range(1, 251):
    sensor = "sensor-%d" % (i % 5)
    payload = {
        "sensor": sensor,
        "seq": i,
        "temperature": round(random.uniform(15, 30), 2),
    }
    producer.send(topic, key=sensor, value=payload)

# ==============================================================================
# VACIADO DEL BUFFER, CIERRE Y CONFIRMACIÓN DE ENTREGA
# ==============================================================================
producer.flush()
producer.close()
print(f"Se han enviado 250 lecturas al tema '{topic}'.")