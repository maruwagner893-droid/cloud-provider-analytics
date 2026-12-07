# Backlog final

En este backlog dejamos lo que nos falta para la entrega final del 09/12 donde lo separamos por  obligatorio,  deseable y lo que queda fuera de alcance para que sea mas entendible:

## Obligatorio

- Armar los marts de Gold que faltaban: revenue_by_org_month, tickets_by_org_date y genai_tokens_by_org_date.
- Pasar support_tickets a Bronze y a Silver, con su regla de Quarantine y el join con customers_orgs.
- Crear en Cassandra una tabla para cada una de las cinco consultas.
- Agregar el manejo de errores y una celda de limpieza para reiniciar el pipeline desde cero.
- Completar el gobierno con observabilidad y medir los objetivos de 60 segundos y 30 minutos.
- Armar el diccionario de datos.
- Probar el README desde cero con otra cuenta, para ver que cualquiera lo pueda ejecutar.
- Armar la presentación ejecutiva y subirla a docs/.
- Grabar el video y poner su link en el README.

## Hecho

- Armamos los marts de Gold que faltaban: revenue_by_org_month, tickets_by_org_date y genai_tokens_by_org_date.
- Pasamos support_tickets a Bronze y a Silver, con su regla de Quarantine y el join con customers_orgs.
- Creamos en Cassandra una tabla para cada una de las cinco consultas.
- Agregamos el manejo de errores con consulta.exception() y una celda de limpieza para reiniciar el pipeline desde cero.
- Completamos el gobierno con observabilidad y medimos los objetivos de 60 segundos y 30 minutos con dos pruebas.
- Armamos el diccionario de datos en docs/diccionario_datos.md, con todas las columnas de cada capa y de Cassandra.
- Probamos el README desde cero en Colab con otra cuenta de Google, usando la misma base de Astra, y pasaron todas las pruebas. La captura está en evidence/04_pipeline_spark/18_readme_entorno_limpio.png.
- Armamos la presentación ejecutiva.
- Grabamos el video con la explicación del proyecto y la ejecución del notebook, y pusimos su link en el README.
  
## Deseable

- Tenemos que pasar a Bronze y Silver las tablas que todavía no procesamos: resources, marketing_touches y nps_surveys.
- Aplicar en Silver la regla del NPS fuera de rango (encontramos un valor de 101).
- Evitar tener que volver a subir el archivo de Astra cada vez que Colab se reinicia.
- Borrar los registros de Quarantine después de 90 días, como dice el gobierno.
- Pasar el código de los notebooks a archivos .py en src/.
- Cargar cost_anomaly_mart en Cassandra, si FinOps necesita consultarlo desde ahí; hoy queda en Gold porque ninguna de las cinco consultas lo usa.

## Fuera de alcance

- Tenemos por un lado lo de leer los eventos desde Kafka, porque la fuente es una carpeta de archivos JSONL. Y por otro lado lo de usar Delta Lake.


