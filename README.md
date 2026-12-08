# Cloud Provider Analytics

## Proyecto integrador de Minería de Datos II (ISTEA, 2C 2026)

## Contexto
Los datos generados por los clientes del proveedor cloud (uso de servicios, facturación, tickets de soporte, entre otros) llegan en formatos que contienen errores, valores nulos e inconsistencias.
El objetivo del proyecto es construir un pipeline de datos que permita limpiar, validar, transformar y disponibilizar esta información de forma confiable para los distintos equipos de negocio.

## Objetivo
Automatizar el procesamiento de datos y la generación de información analítica para reducir tareas manuales, mejorar la calidad de los datos y ofrecer información actualizada tanto para análisis operativos como estratégicos.

Los objetivos específicos son:
- Reducir el tiempo de generación de reportes de horas a minutos.
- Reducir la tasa de registros inválidos por debajo del 5% del total procesado.
- Poner la información disponible en menos de 30 minutos desde que llegan los datos.
- Entregar métricas con una latencia máxima de 60 segundos desde la llegada del evento.

## Arquitectura
La solución implementa una Arquitectura Lambda que combina:
- Procesamiento Batch para información histórica.
- Procesamiento Streaming para eventos en tiempo real.
- Capa de consumo(Cassandra/AstraDB) para métricas y visualizaciones.

## Estructura del Repositorio

```
cloud-provider-analytics/
│
├── config/
│   └── pipeline.yml: rutas y parámetros del pipeline
│
├── data/  
│   ├── cloud_provider_challenge_dataset_v1.zip  
│   ├── extracted/datalake/landing/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── quarantine/
│
├── docs/
│   └── Documentación y diseño de la solución
│
├── notebooks/
│   └── Exploración de datos y pipeline de la etapa 2
│
├── src/
│   └── Cálculo de Gold (gold.py) y script CQL de la capa de Serving
│
├── tests/
│   └── Pruebas automáticas del pipeline (test_pipeline.py)
│
└── evidence/
    └── Evidencias, capturas y registro de decisiones
```

## Data Lake
- **Landing:** recepción inicial de datos.
- **Bronze:** datos tipificados, sin duplicados y con metadatos de ingesta como:ingest_ts y source_file.
- **Silver:** datos limpios y estandarizados.
- **Gold:** métricas y datasets de negocio.
- **Quarantine:** registros invalidos por problemas de calidad.

## Tecnologías
- Python
- PySpark
- Apache Spark
- Arquitectura Lambda
- Data Lake
- Cassandra/AstraDB, que es la capa de Serving

## Áreas Beneficiadas
- FinOps (Financial Operations): controla y optimiza los costos del uso de la nube.
- Soporte: gestiona los tickets de soporte de los clientes. 
- Producto: analiza cómo los clientes usan los servicios (qué recursos usan, cuánto, con qué frecuencia). También ve métricas de NPS (satisfacción del cliente).

## Documentación
La documentación detallada de diseño se encuentra en: docs/. Ademas el diccionario de datos, con las columnas de cada capa y de Cassandra, está en docs/diccionario_datos.md.
La presentación ejecutiva está en docs/Cloud_Provider_Analytics_presentacion.pdf.

## Video
El video con la explicación del proyecto y la ejecución del notebook está en: https://drive.google.com/file/d/1Q_wJo0tNQXykBXzGpZrEIUsiNpe4wO3e/view?usp=sharing
## Evidencias
Capturas de pantalla, validaciones y decisiones tomadas durante el desarrollo: `evidence/`

## Cómo ejecutar
Se necesita Python 3, una cuenta de Google para Colab y una cuenta de Astra DB.

1. Clonar el repositorio: https://github.com/maruwagner893-droid/cloud-provider-analytics. el dataset ya está en la carpeta data/.

### Etapa 1: exploración de datos
2. Dentro de la carpeta del repositorio, instalar las dependencias con: pip install -r requirements.txt
3. Abrir notebooks/Exploracion_Cloud_Provider_Analytics.ipynb con Jupyter (o con VS Code) y ejecutar todas las celdas. El notebook descomprime el dataset de data/ y no necesita Spark ni Astra.

### Etapa 2: pipeline
4. Abrir notebooks/02_pipeline_etapa2.ipynb en Google Colab,con este enlace: https://colab.research.google.com/github/maruwagner893-droid/cloud-provider-analytics/blob/main/notebooks/02_pipeline_etapa2.ipynb .Tener encuenta que en sus primeras celdas el notebook vuelve a clonar el repositorio dentro de Colab y descomprime el dataset, por lo cual que no hace falta subir nada a mano.
5. Para Cassandra, antes de ejecutar:
 - Crear una base de datos en Astra DB:astra.datastax.com y, desde el portal, agregar un keyspace con el nombre cloud_provider
- Generar un token con el rol Database Administrator y descargar el secure connect bundle de la base, sin cambiarle el nombre
- Subir el secure connect bundle a /content/ en Colab y guardar el token en los Secretos de Colab con el nombre ASTRA_TOKEN, activando el acceso del notebook
6. Desde el menú Entorno de ejecución, elegir Ejecutar todas. El notebook tarda varios minutos. La última celda corre las pruebas automáticas y tiene que terminar con: Todas las pruebas pasaron. Las rutas y los parámetros:watermark, archivos por micro-lote, regla de costo, factor IQR y keyspace, se leen de config/pipeline.yml.
7. Si Colab se reinicia, hay que volver a subir el bundle a /content/, porque esa carpeta se borra. Si en la celda de conexión a Cassandra aparece el error IndexError: list index out of range, es porque falta el bundle: hay que subirlo y ejecutar desde esa celda en adelante.
8. Para reiniciar el pipeline desde cero, la celda 4 del notebook borra todas las salidas que están en config/pipeline.yml: Bronze, Silver, Quarantine, Gold y los checkpoints. No toca Landing ni el dataset. Hay que tener en cuenta que esta celda se ejecuta con Ejecutar todas, por lo cual cada ejecución completa borra los datos que se generaron antes y los vuelve a crear.

## Solución de problemas y plan alternativo

- Falta el bundle: si en la celda de conexión a Cassandra aparece IndexError: list index out of range, hay que subir el secure-connect bundle a /content/ y ejecutar desde esa celda en adelante.
- Falta el token: si Colab muestra un error de que no encuentra el secreto ASTRA_TOKEN, hay que cargarlo en Secretos  con ese nombre exacto y darle acceso al notebook.
- Colab se desconecta en el medio: hay que volver a subir el bundle y elegir Ejecutar todas; la celda de limpieza borra lo que quedó a medias y el pipeline arranca de cero.
- Versiones: requirements.txt fija PySpark 4.0.5, que es la versión con la que se probó; el notebook instala PySpark sin fijar la versión, por lo cual Colab puede traer otra más nueva.
- Plan alternativo para la demo: si en la presentación falla AstraDB o la conexión, mostramos las salidas que quedaron guardadas en el notebook y las capturas de evidence/03_serving_cassandra/ y evidence/04_pipeline_spark/, que tienen los resultados de cada paso y de las cinco consultas.
  
## Pruebas
 Las pruebas automáticas están en tests/test_pipeline.py. Se corren después de ejecutar el notebook 02 y la última celda del notebook ya las ejecuta sola. Si se quiere correr desde otra computadora, hay que pararse en la carpeta del repositorio y ejecutar python tests/test_pipeline.py. Ademas las pruebas revisan los conteos de cada capa, las reglas de calidad, Silver de tickets, Gold, los marts de 14 días, revenue, GenAI y tickets, que Gold saque los eventos repetidos, el watermark sobre ingest_ts, la idempotencia y que la latencia sea menor a 60 segundos, y al final dicen si pasaron todas. El detalle se encuentra en docs/pruebas_y_reproducibilidad.md.
 
## Limitaciones
- El watermark de Bronze va sobre ingest_ts y no sobre timestamp, porque con los archivos como vienen el watermark sobre timestamp descarta el 98,3 % de los eventos. Por eso Bronze no descarta eventos por su fecha y los tardíos se corrigen cuando Gold se vuelve a calcular en batch.
- En la tabla de la consulta 2 el costo es parte de la clave, así que si se recalcula la misma ventana de 14 días con datos distintos hay que borrar antes esa partición en Cassandra; si no, quedan filas con el costo anterior.
- Las tablas resources, marketing_touches y nps_surveys no se procesan, porque ninguna de las cinco consultas ni de los marts las usa. Quedan en el backlog como deseable.
- El NPS fuera de rango (101) no tiene regla en Silver, ya que nps_score no llega a ningún mart ni a Cassandra.
- Colab borra el secure connect bundle cada vez que se reinicia, por lo cual hay que volver a subirlo.
- El código está en el notebook 02 y no en archivos .py, salvo calcular_gold que está en src/gold.py.
- El borrado de Quarantine a los 90 días es la política del gobierno, pero todavía no está implementado.
