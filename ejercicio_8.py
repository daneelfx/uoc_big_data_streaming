# ==============================================================================
# EJERCICIO 8: CONSUMIDOR DE LECTURAS DE SENSORES EN KAFKA (SCRIPT EXTERNO)
# ==============================================================================
# Archivo guardado en el servidor: ejercicio_8.py
# Ejecutado desde la terminal de JupyterLab con:
#   python3.8 ejercicio_8.py

from kafka import KafkaConsumer

# ==============================================================================
# CONFIGURACIÓN DE CONEXIÓN, TEMA Y GRUPO DE CONSUMIDORES
# ==============================================================================
BOOTSTRAP_SERVER = "eimtcld3node1:9092"
topic = "activity2dsolanol"
group_id = "grupo_dsolanol"

# ==============================================================================
# INICIALIZACIÓN DEL CONSUMIDOR
# ==============================================================================
# - group_id: registra el progreso (offsets) bajo 'grupo_dsolanol'
# - auto_offset_reset='earliest': lee desde el principio la primera vez
# - consumer_timeout_ms=10000: detiene el bucle tras 10 s sin mensajes nuevos
# - deserializers: decodifican bytes UTF-8 a texto legible
consumer = KafkaConsumer(
    topic,
    bootstrap_servers=BOOTSTRAP_SERVER,
    group_id=group_id,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    consumer_timeout_ms=10000,
    key_deserializer=lambda k: k.decode("utf-8") if k is not None else None,
    value_deserializer=lambda v: v.decode("utf-8") if v is not None else None,
)

# ==============================================================================
# LECTURA DE MENSAJES Y CIERRE DEL CONSUMIDOR
# ==============================================================================
total_leidos = 0
for message in consumer:
    print(
        f"Partición: {message.partition} | "
        f"Offset: {message.offset} | "
        f"Clave: {message.key} | "
        f"Valor: {message.value}"
    )
    total_leidos += 1

# Cierra el consumidor y confirma (commit) los últimos offsets leídos al grupo
consumer.close()
print(f"\nConsumo finalizado tras 10s sin mensajes. Total leídos: {total_leidos}.")