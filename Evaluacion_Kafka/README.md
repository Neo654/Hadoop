# Evaluacion Final - Kafka y Spark Structured Streaming

**Estudiante:** Agustin Urbina (GitHub: Neo654)
**Asignatura:** Big Data - INACAP

## Dashboard (Looker Studio)
https://datastudio.google.com/reporting/a16e5c0a-381d-4d34-ad33-d0f130f7b522

## Contenido
- `productor_citybikes.py`: consulta la API Citybikes (Bicing Barcelona) y publica cada estacion como JSON en Kafka (topico `citybikes_stations`, 3 particiones, clave `station_id`).
- `procesamiento_spark.py`: Spark Structured Streaming lee el topico, usa checkpoint propio y calcula los indicadores con la ultima observacion de cada estacion.
- `resultados/indicadores.json`: indicadores calculados por Spark.
- `evidencias/kafka.png` y `evidencias/spark.png`: capturas de Kafka y Spark.

## Como ejecutar
1. Levantar la infraestructura: `docker compose up -d`
2. Crear el topico:
   `docker exec kafka kafka-topics --create --topic citybikes_stations --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092`
3. Productor (con un entorno virtual con `kafka-python` y `requests`):
   `python3 Evaluacion_Kafka/productor_citybikes.py`
4. Spark:
   `docker cp Evaluacion_Kafka/procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py`
   `docker exec spark-master /spark/bin/spark-submit --master "local[*]" --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/procesamiento_spark.py`

## Resultados (corte 2026-12-01 19:03:26 UTC)
- Estaciones analizadas: 547
- Total de bicicletas disponibles: 4242
- Total de espacios libres: 9301
- Porcentaje de ocupacion: 31.32 %
