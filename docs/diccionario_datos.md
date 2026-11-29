# Diccionario de datos

En este documento se encuentran las columnas de cada tabla del pipeline, columna por columna, con el campo, el tipo de dato, la descripción con su unidad, de donde sale y si aporta al problema. Los tipos son los de Spark, que son los mismos que se ven con printSchema en el notebook 02, y para Cassandra usamos los del archivo src/serving_cassandra.cql. En la columna "Aporta" ponemos para que se usa ese campo en el pipeline: en que mart o en que consulta de Cassandra termina, o si solo queda guardado. Ademas cuando un valor raro es un error lo aclaramos, y cuando es raro pero válido también. Las reglas de calidad están en evidence/registro_calidad/registro_calidad.md y las decisiones que tomamos en evidence/02_decisiones/decisiones.md.

## Landing

Aca están los archivos originales del dataset sin modificar, en data/extracted/datalake/landing. El dataset es sintético y su README no nombra los sistemas de los que vendría cada archivo, por eso la columna "Sistema de origen probable" es una suposición nuestra según lo que tiene cada tabla:

| Archivo | Formato | Qué tiene | Sistema de origen probable | Se usa en el pipeline |
|---|---|---|---|---|
| customers_orgs.csv | CSV | Organizaciones clientes (80 filas) | CRM | Sí |
| users.csv | CSV | Usuarios de cada organización (800 filas) | Sistema de cuentas | Sí, solo hasta Bronze |
| billing_monthly.csv | CSV | Facturas mensuales de junio a agosto 2025 (240 filas) | Facturación | Sí |
| support_tickets.csv | CSV | Tickets de soporte (1000 filas) | Mesa de ayuda | Sí |
| resources.csv, marketing_touches.csv, nps_surveys.csv | CSV | Recursos, marketing y encuestas | Inventario, marketing y encuestas | No |
| usage_events_stream/events_part_*.jsonl | JSONL | Eventos de uso, 120 archivos y 43.200 eventos | Medición de uso de la plataforma | Sí |

## Columnas técnicas de Bronze

Ademas todas las tablas de Bronze tienen estas dos columnas:

| Campo | Tipo | Descripción | Origen | Aporta |
|---|---|---|---|---|
| ingest_ts | timestamp | Fecha y hora en que el registro entró a Bronze (UTC) | Se agrega en Bronze con current_timestamp | Sí: linaje, y en eventos el watermark |
| source_file | string | Nombre del archivo de Landing del que se leyó | Se agrega en Bronze con _metadata.file_name | Sí: linaje |

## Bronze

### customers_orgs (data/bronze/customers_orgs, particionada por plan_tier)

| Campo | Tipo | Descripción | Origen | Aporta |
|---|---|---|---|---|
| org_id | string | Identificador de la organización, clave de la tabla | customers_orgs.csv | Sí: join con eventos y tickets en Silver |
| org_name | string | Nombre de la organización | customers_orgs.csv | No, solo queda guardado |
| industry | string | Industria | customers_orgs.csv | Sí: pasa a Silver con el join |
| hq_region | string | Región de la casa central | customers_orgs.csv | Sí: pasa a Silver como org_hq_region |
| plan_tier | string | Plan contratado: free, standard, pro o enterprise | customers_orgs.csv | Sí: partición y pasa a Silver |
| is_enterprise | boolean | Si es un cliente enterprise | customers_orgs.csv | Sí: pasa a Silver |
| signup_date | date | Fecha de alta | customers_orgs.csv | No, solo queda guardado |
| sales_rep | string | Vendedor asignado | customers_orgs.csv | No, solo queda guardado |
| lifecycle_stage | string | Etapa del cliente | customers_orgs.csv | No, solo queda guardado |
| marketing_source | string | Canal por el que llegó | customers_orgs.csv | No, solo queda guardado |
| nps_score | double | NPS de la organización (puntos). Tomamos la escala estándar de -100 a 100, aunque el dataset no la confirma; los valores van de -38 a 101. Tiene 13,75 % de nulos y un valor 101, que tomamos como error porque está fuera de esa escala | customers_orgs.csv | No, solo queda guardado |

### users (data/bronze/users, particionada por role)

| Campo | Tipo | Descripción | Origen | Aporta |
|---|---|---|---|---|
| user_id | string | Identificador del usuario, clave de la tabla | users.csv | No, la tabla queda en Bronze |
| org_id | string | Organización a la que pertenece | users.csv | No |
| email | string | Correo del usuario | users.csv | No |
| role | string | Rol: admin, analyst, data_engineer, developer, devops o ml_engineer | users.csv | No, solo partición |
| active | boolean | Si el usuario está activo | users.csv | No |
| created_at | date | Fecha de alta | users.csv | No |
| last_login | date | Último ingreso; 17,38 % de nulos | users.csv | No |

### billing_monthly (data/bronze/billing_monthly, particionada por month)

| Campo | Tipo | Descripción | Origen | Aporta |
|---|---|---|---|---|
| invoice_id | string | Identificador de la factura, clave de la tabla | billing_monthly.csv | Sí: deduplicación |
| org_id | string | Organización facturada | billing_monthly.csv | Sí: consulta 4 |
| month | date | Mes facturado (primer día del mes) | billing_monthly.csv | Sí: consulta 4 |
| subtotal | double | Importe antes de créditos e impuestos, en la moneda de la factura. Hay 13 negativos, que probablemente son créditos del proveedor, por eso no van a Quarantine y se marcan con is_credit; igual no podemos asegurar que ninguno sea un error | billing_monthly.csv | Sí: revenue |
| credits | double | Créditos aplicados, en la moneda de la factura; 57,08 % de nulos | billing_monthly.csv | Sí: revenue |
| taxes | double | Impuestos, en la moneda de la factura (21 % del valor absoluto del subtotal; en las 13 facturas negativas también son positivos) | billing_monthly.csv | Sí: revenue |
| currency | string | Moneda: USD, ARS o EUR | billing_monthly.csv | Sí: revenue |
| exchange_rate_to_usd | double | Tipo de cambio para pasar a USD (USD por unidad de la moneda). Ademas en las 160 facturas en USD el tipo de cambio no es 1, sino que va de 0,85 a 1,12; es una rareza del dataset y el pipeline lo aplica igual, por eso en esas facturas el importe en USD cambia | billing_monthly.csv | Sí: normalización a USD |

### support_tickets (data/bronze/support_tickets, particionada por severity)

| Campo | Tipo | Descripción | Origen | Aporta |
|---|---|---|---|---|
| ticket_id | string | Identificador del ticket, clave de la tabla | support_tickets.csv | Sí: deduplicación y regla de Quarantine |
| org_id | string | Organización que abrió el ticket | support_tickets.csv | Sí: consulta 3 |
| category | string | Categoría: availability, billing, integration, performance, security o usability | support_tickets.csv | No, solo queda guardado |
| severity | string | Severidad: low, medium, high o critical | support_tickets.csv | Sí: consulta 3 |
| created_at | date | Fecha de creación | support_tickets.csv | Sí: regla de Quarantine y fecha del mart |
| resolved_at | date | Fecha de resolución; es nulo si el ticket sigue abierto (24 %), por lo cual el nulo no es un error | support_tickets.csv | Sí: is_open |
| csat | double | Satisfacción del cliente (puntos, de 0 a 7); 25,4 % de nulos. La escala 0 a 7 es poco habitual y no está confirmada, por eso no la tomamos como error | support_tickets.csv | Sí: csat_avg |
| sla_breached | boolean | Si se incumplió el SLA | support_tickets.csv | Sí: tasa de SLA breach |

### usage_events_stream (data/bronze/usage_events_stream, particionada por year y month)

| Campo | Tipo | Descripción | Origen | Aporta |
|---|---|---|---|---|
| event_id | string | Identificador del evento | JSONL de eventos | Sí: sacar repetidos y regla de Quarantine |
| timestamp | timestamp | Fecha y hora del evento (UTC) | JSONL de eventos | Sí: usage_date y partición |
| org_id | string | Organización que generó el evento | JSONL de eventos | Sí: todas las consultas de uso |
| resource_id | string | Recurso de nube | JSONL de eventos | No, solo queda guardado |
| service | string | Servicio: compute, storage, database, networking, analytics o genai | JSONL de eventos | Sí: consultas 1, 2 y 5 |
| region | string | Región del recurso (7 regiones) | JSONL de eventos | No, solo queda guardado |
| metric | string | Métrica medida: requests, cpu_hours o storage_gb_hours | JSONL de eventos | Sí: arma las features de Silver |
| value | double | Valor de la métrica, en la unidad de unit. Llega como número o como texto (1.309 eventos) y se convierte con cast("double") | JSONL de eventos | Sí: requests, cpu_hours y storage_gb_hours |
| unit | string | Unidad de la métrica (count, hours o gb_hours); 4,80 % de nulos | JSONL de eventos | Sí: se completa en Silver |
| cost_usd_increment | double | Costo del evento (USD). Los menores a -0,01 son un error, porque un recurso no genera costo negativo, y van a Quarantine | JSONL de eventos | Sí: costos de las consultas 1, 2 y 5 |
| schema_version | int | Versión del esquema: 1 o 2 | JSONL de eventos | Sí: explica los nulos de carbon_kg |
| carbon_kg | double | Huella de carbono (kg de CO2). Solo en la versión 2, por lo cual el nulo en la versión 1 no es un error | JSONL de eventos | Sí: Gold |
| genai_tokens | bigint | Tokens consumidos (cantidad). Solo en el servicio genai | JSONL de eventos | Sí: consulta 5 |
| year | int | Año del evento | Se calcula en Bronze desde timestamp | Sí: partición |
| month | int | Mes del evento | Se calcula en Bronze desde timestamp | Sí: partición |

## Silver

### usage_events (data/silver/usage_events, particionada por year y month)

Tiene las mismas columnas que Bronze de eventos y se le agregan estas:

| Campo | Tipo | Descripción | Origen | Aporta |
|---|---|---|---|---|
| usage_date | date | Día del evento | Se calcula desde timestamp | Sí: grano de Gold |
| unit_imputed | boolean | Si unit venía nula y se completó según la métrica | Marca de Silver | Sí: calidad |
| value_missing | boolean | Si el evento no trae value | Marca de Silver | Sí: calidad |
| requests | double | Cantidad de requests (count) | value cuando metric es requests | Sí: consulta 1 |
| cpu_hours | double | Horas de CPU (horas) | value cuando metric es cpu_hours | Sí: Gold |
| storage_gb_hours | double | Almacenamiento usado (GB por hora) | value cuando metric es storage_gb_hours | Sí: Gold |
| industry | string | Industria de la organización | Join con customers_orgs | No se usa en Gold, queda para análisis |
| org_hq_region | string | Región de la casa central de la organización | hq_region de customers_orgs | No se usa en Gold, queda para análisis |
| plan_tier | string | Plan de la organización | Join con customers_orgs | No se usa en Gold, queda para análisis |
| is_enterprise | boolean | Si la organización es enterprise | Join con customers_orgs | No se usa en Gold, queda para análisis |

### billing_monthly (data/silver/billing_monthly, particionada por month)

Tiene las mismas columnas que Bronze de billing y se le agregan estas:

| Campo | Tipo | Descripción | Origen | Aporta |
|---|---|---|---|---|
| credits | double | Los nulos se completan con 0 | coalesce sobre credits | Sí: revenue |
| credits_imputed | boolean | Si credits venía nulo y se completó con 0 | Marca de Silver | Sí: calidad |
| is_credit | boolean | Si la factura tiene subtotal negativo | Marca de Silver | Sí: calidad |
| net_usd | double | Importe sin impuestos (USD), redondeado a 2 decimales | (subtotal - credits) × exchange_rate_to_usd | Sí: ejemplo de MapReduce |

### support_tickets (data/silver/support_tickets, particionada por severity)

Tiene las mismas columnas que Bronze de tickets y se le agregan estas:

| Campo | Tipo | Descripción | Origen | Aporta |
|---|---|---|---|---|
| is_open | boolean | Si el ticket sigue abierto | resolved_at nulo | Sí: n_open |
| industry, org_hq_region, plan_tier, is_enterprise | string / boolean | Datos de la organización | Join con customers_orgs | No se usan en Gold, quedan para análisis |

## Quarantine

En Quarantine se guarda el registro rechazado con las columnas que tenía en ese momento, que son las de Bronze y en billing también las marcas que se agregan antes de la regla. Ademas se le agregan estas dos:

| Campo | Tipo | Descripción | Origen | Aporta |
|---|---|---|---|---|
| quarantine_reason | string | Motivo por el que se rechazó el registro | Regla de calidad de Silver | Sí: calidad |
| quarantine_ts | timestamp | Fecha y hora en que se envió a Quarantine (UTC) | current_timestamp | Sí: linaje |

| Tabla | Ruta | Motivos posibles |
|---|---|---|
| Eventos | data/quarantine/usage_events | event_id_nulo, cost_usd_increment_menor_a_-0.01 |
| Billing | data/quarantine/billing_monthly | exchange_rate_nula_o_no_positiva |
| Tickets | data/quarantine/support_tickets | ticket_id_nulo, created_at_nulo |

## Gold

### org_daily_usage_by_service (data/gold/org_daily_usage_by_service, particionada por year y month)

El grano es org_id, usage_date y service. Sale de Silver de eventos, sacando los repetidos por event_id. Aporta a la consulta 1 y es la base de los marts de anomalías, 14 días y GenAI.

| Campo | Tipo | Descripción | Origen |
|---|---|---|---|
| org_id | string | Organización | Silver |
| usage_date | date | Día | Silver |
| service | string | Servicio | Silver |
| daily_cost_usd | double | Costo del día (USD), redondeado a 4 decimales | Suma de cost_usd_increment |
| requests | double | Requests del día (count) | Suma de requests |
| cpu_hours | double | Horas de CPU del día (horas) | Suma de cpu_hours |
| storage_gb_hours | double | Almacenamiento del día (GB por hora) | Suma de storage_gb_hours |
| genai_tokens | bigint | Tokens del día (cantidad); nulo si el servicio no es genai | Suma de genai_tokens |
| carbon_kg | double | Huella de carbono del día (kg de CO2) | Suma de carbon_kg |
| n_events | bigint | Cantidad de eventos del día | count |
| year, month | int | Columnas de partición | Desde usage_date |

### cost_anomaly_mart (data/gold/cost_anomaly_mart, particionada por year y month)

El grano es org_id, usage_date y service. Sale de org_daily_usage_by_service y queda solo en Gold. Aporta a FinOps como componente analítico.

| Campo | Tipo | Descripción | Origen |
|---|---|---|---|
| org_id, usage_date, service | string / date / string | Grano del mart | org_daily_usage_by_service |
| daily_cost_usd | double | Costo del día (USD) | org_daily_usage_by_service |
| q1 | double | Percentil 25 del costo diario de esa organización y servicio (USD) | percentile 0,25 |
| q3 | double | Percentil 75 del costo diario de esa organización y servicio (USD) | percentile 0,75 |
| iqr | double | Rango intercuartílico (USD) | q3 - q1 |
| sup | double | Límite superior (USD) | q3 + factor_iqr × iqr, con factor_iqr = 1,5 en config/pipeline.yml |
| n_dias | bigint | Cantidad de días con datos de esa organización y servicio | count |
| is_anomaly | boolean | Si el costo del día supera el límite superior | daily_cost_usd > sup |
| year, month | int | Columnas de partición | org_daily_usage_by_service |

### org_service_cost_14d (data/gold/org_service_cost_14d)

El grano es org_id, service y window_end. Aporta a la consulta 2.

| Campo | Tipo | Descripción | Origen |
|---|---|---|---|
| org_id | string | Organización | org_daily_usage_by_service |
| service | string | Servicio | org_daily_usage_by_service |
| cost_usd_14d | double | Costo de los últimos 14 días hasta window_end (USD), redondeado a 4 decimales | Suma de daily_cost_usd |
| window_end | date | Último día de la ventana | Último día con datos (31/08/2025) |

### revenue_by_org_month (data/gold/revenue_by_org_month)

El grano es org_id y month, y sale de Silver de billing. En el código se agrupa por org_id, month y currency para no perder la moneda original, pero como cada organización tiene una sola factura por mes queda una fila por organización y mes. Aporta a la consulta 4.

| Campo | Tipo | Descripción | Origen |
|---|---|---|---|
| org_id | string | Organización | Silver de billing |
| month | date | Mes facturado | Silver de billing |
| currency | string | Moneda original de la factura | Silver de billing |
| subtotal_usd | double | Subtotal (USD) | subtotal × exchange_rate_to_usd |
| credits_usd | double | Créditos (USD) | credits × exchange_rate_to_usd |
| taxes_usd | double | Impuestos (USD) | taxes × exchange_rate_to_usd |
| revenue_usd | double | Revenue con créditos e impuestos (USD) | (subtotal - credits + taxes) × exchange_rate_to_usd |
| exchange_rate_to_usd | double | Tipo de cambio aplicado | Promedio de exchange_rate_to_usd |
| n_facturas | bigint | Cantidad de facturas del mes | count |

### genai_tokens_by_org_date (data/gold/genai_tokens_by_org_date)

El grano es org_id y usage_date. Sale de org_daily_usage_by_service, tomando el servicio genai en los días que tienen tokens. Aporta a la consulta 5.

| Campo | Tipo | Descripción | Origen |
|---|---|---|---|
| org_id | string | Organización | org_daily_usage_by_service |
| usage_date | date | Día | org_daily_usage_by_service |
| genai_tokens | bigint | Tokens consumidos en el día (cantidad) | org_daily_usage_by_service |
| cost_usd | double | Costo estimado del servicio genai en el día (USD) | daily_cost_usd |
| n_events | bigint | Cantidad de eventos | org_daily_usage_by_service |

### tickets_by_org_date (data/gold/tickets_by_org_date)

El grano es org_id, ticket_date y severity, y sale de Silver de tickets. Aporta a la consulta 3.

| Campo | Tipo | Descripción | Origen |
|---|---|---|---|
| org_id | string | Organización | Silver de tickets |
| ticket_date | date | Día de creación del ticket | created_at |
| severity | string | Severidad | Silver de tickets |
| n_tickets | bigint | Cantidad de tickets | count |
| n_sla_breached | bigint | Tickets que incumplieron el SLA | Suma de sla_breached |
| sla_breach_rate | double | Proporción de tickets con SLA incumplido (de 0 a 1), redondeada a 4 decimales | Promedio de sla_breached |
| csat_avg | double | CSAT promedio (puntos, de 0 a 7) sin contar los nulos, redondeado a 2 decimales | Promedio de csat |
| n_open | bigint | Tickets que siguen abiertos | Suma de is_open |

## Cassandra/AstraDB (keyspace cloud_provider)

Cada tabla responde una consulta. Las columnas son las mismas del mart de Gold del que salen, salvo year y month de org_daily_usage_by_service, que solo sirven para particionar en Parquet y no pasan a Cassandra. Por eso aca solo ponemos la clave y los tipos que cambian.

| Tabla | Consulta | Clave primaria | Orden | Sale de |
|---|---|---|---|---|
| org_daily_usage_by_service | 1. Costos y requests diarios | ((org_id), usage_date, service) | usage_date ASC, service ASC | org_daily_usage_by_service |
| org_top_services_14d | 2. Top servicios en 14 días | ((org_id, window_end), cost_usd_14d, service) | cost_usd_14d DESC | org_service_cost_14d |
| tickets_by_org_date | 3. Tickets críticos y SLA breach | ((org_id, severity), ticket_date) | ticket_date DESC | tickets_by_org_date |
| revenue_by_org_month | 4. Revenue mensual en USD | ((org_id), month) | month ASC | revenue_by_org_month |
| genai_tokens_by_org_date | 5. Tokens GenAI y costo por día | ((org_id), usage_date) | usage_date ASC | genai_tokens_by_org_date |

En cuanto a los tipos, string pasa a text, double queda double, date queda date y los conteos quedan bigint. En org_daily_usage_by_service requests se guarda como bigint, porque se pasa a entero al cargar, y en revenue_by_org_month n_facturas se guarda como int.
