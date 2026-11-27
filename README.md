# PyStreamPulse: pipeline asíncrono de telemetría en Python

[![Python](https://img.shields.io/badge/Python-3.12%2B-blue.svg)](https://www.python.org/)
[![Concurrency](https://img.shields.io/badge/Concurrency-asyncio-darkgreen.svg)](https://docs.python.org/3/library/asyncio.html)
[![Validation](https://img.shields.io/badge/Data%20Validation-Pydantic%20v2-e92063.svg)](https://docs.pydantic.dev/)
[![Throughput](https://img.shields.io/badge/Throughput-6%2C200%2B%20events%2Fsec-orange.svg)](#benchmark-local)
[![Tests](https://img.shields.io/badge/Tests-8%2F8%20Passed-brightgreen.svg)](#pruebas-con-pytest)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

Pipeline en Python 3.12 (`asyncio` y Pydantic v2) para recibir flujos frecuentes de telemetría de drones (UAV) y sensores industriales, validar cada paquete, detectar anomalías en dos niveles y escribir en paralelo a memoria, JSON Lines y SQLite. Lo armé tomando como referencia el manejo de telemetría de vuelo que trabajamos en LabIAR (UNI).

## Qué resuelve el pipeline

* **Contrapresión con cola acotada:** `asyncio.Queue(maxsize=N)` limita la ingesta para no desbordar memoria cuando llegan ráfagas.
* **Validación de esquemas:** Los modelos en Pydantic v2 verifican tipos y rangos físicos de batería, actitud, altitud y temperatura.
* **Detección de anomalías en dos capas:** Evalúa límites fijos de seguridad (por ejemplo batería por debajo de 10.2 V o inclinación mayor a 45 grados) junto con una ventana deslizante $O(1)$ por Rolling Z-Score ($Z > 3.0$).
* **Dead-Letter Queue (DLQ):** Los mensajes corruptos o fuera de esquema se desvían a una cola separada para inspección posterior sin frenar a los workers.
* **Escritura por lotes en tres destinos:** `InMemorySink`, `JsonlBatchSink` (`.jsonl`) y `SqliteBatchSink` (`asyncio.to_thread`).

## Flujo de datos

```text
                       [ Sensores / Generador ]
                                   |
                                   v (submit_raw)
                   +-------------------------------+
                   | Cola acotada (asyncio.Queue)  |
                   +---------------+---------------+
                                   |
                 +-----------------+-----------------+
                 |                                   |
        [ Error de esquema ]                [ Paquete válido ]
                 |                                   |
                 v                                   v
      +---------------------+            +-----------------------+
      |  Dead-Letter Queue  |            |   4 Workers async     |
      +---------------------+            +-----------+-----------+
                                                     |
                                     +---------------+---------------+
                                     v                               v
                            [ Umbrales fijos ]             [ Rolling Z-Score ]
                                     |                               |
                                     +---------------+---------------+
                                                     v
                                           [ Batch Dispatcher ]
                                                     |
                         +---------------------------+---------------------------+
                         v                           v                           v
                 [ InMemorySink ]           [ JsonlBatchSink ]          [ SqliteBatchSink ]
```

## Benchmark local

Ejecutando 5,000 paquetes con 4 workers y los 3 sinks activos en `pystreampulse/benchmark.py`:

```text
======================================================================
PYSTREAMPULSE - BENCHMARK DE STREAMING ASINCRONO DE TELEMETRIA
======================================================================
Eventos totales a transmitir      : 5,000
Workers asincronos concurrentes   : 4
Directorio de persistencia        : output

[INGESTA] Ingestando y procesando paquetes en caliente...

======================================================================
RESULTADOS DE RENDIMIENTO Y CONCURRENCIA
======================================================================
Tiempo total de procesamiento    : 0.780 segundos
Throughput efectivo              : 6,293.4 eventos/segundo
Paquetes totales ingestados      : 5,000
Eventos procesados y persistidos : 4,910
Anomalias fisicas detectadas     : 287 (5.8%)
Desviados a Dead-Letter Queue    : 90 (1.8%)
Latencia media de pipeline       : 347.188 ms/evento
Registros en memoria / SQLite    : 4,910 filas
======================================================================
[OK] Benchmark completado con exito y cero perdida de datos no clasificados.
```

## Pruebas con Pytest

Las 8 pruebas en `tests/` (`test_models.py`, `test_pipeline.py` y `test_processor.py`) cubren validación Pydantic, cálculo incremental de media y desviación estándar, detección por umbrales y Z-Score, enrutamiento hacia la DLQ y cierre ordenado del pipeline.

```text
collected 8 items

tests\test_models.py ...                                                 [ 37%]
tests\test_pipeline.py ..                                                [ 62%]
tests\test_processor.py ...                                              [100%]

============================== 8 passed in 0.19s ==============================
```

## Cómo ejecutarlo

```bash
git clone https://github.com/Gus7Ghost/python-telemetry-streaming.git
cd python-telemetry-streaming
pip install -r requirements.txt
python -m pytest tests/
python pystreampulse/benchmark.py
```

El benchmark guarda los resultados en `output/benchmark_telemetry.jsonl` y `output/benchmark_telemetry.db`.

## Autor

Gustavo Bryan López Cosme - Ingeniería de Sistemas, 9.º ciclo (FIIS UNI, Lima). Integrante de LabIAR UNI.

* Correo: [glopezc@uni.pe](mailto:glopezc@uni.pe)
* GitHub: [@Gus7Ghost](https://github.com/Gus7Ghost)
