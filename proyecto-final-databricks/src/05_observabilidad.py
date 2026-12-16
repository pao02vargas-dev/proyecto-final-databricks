# ============================================================================
# PROYECTO FINAL — INGENIERÍA DE DATOS EN DATABRICKS
# Archivo : src/05_observabilidad.py
# Capa    : OBSERVABILIDAD Y OPTIMIZACIÓN — Componente C5
# Dataset : "Simulated Retail Customer Data" (Databricks Marketplace, esquema v01)
#
# ¿QUÉ HACE ESTE ARCHIVO? (guion de la presentación)
#   PARTE A — OBSERVABILIDAD (system tables, el "black box de vuelo» del
#   workspace; se consultan con SQL como cualquier tabla):
#     A1. ¿QUIÉN hizo QUÉ?  -> system.access.audit: cada acción sobre el
#         catálogo retail_final (quién, cuándo, qué servicio, qué acción).
#     A2. ¿De DÓNDE vienen los datos? -> system.access.table_lineage: el
#         linaje bronze -> silver -> gold capturado automáticamente.
#     A3. ¿Cómo fueron las CORRIDAS? -> system.lakeflow.job_run_timeline:
#         estado y tiempos de las corridas del Lakeflow Job del proyecto.
#
#   PARTE B — OPTIMIZACIÓN (LIQUID CLUSTERING):
#     B1. ALTER TABLE ... CLUSTER BY sobre la tabla más grande del proyecto
#         (bronze.sales_orders) usando la clave de join más consultada.
#     B2. OPTIMIZE para reescribir los archivos ya clusterizados.
#     B3. DESCRIBE DETAIL y DESCRIBE HISTORY como EVIDENCIA de que la tabla
#         quedó clusterizada y del OPTIMIZE en su historial de versiones.
#
# ¿POR QUÉ LIQUID CLUSTERING Y NO PARTICIONAMIENTO?
#   Las particiones particionan carpeta por carpeta por un valor FIJO elegido
#   hoy; con datos pequeños generan demasiadas carpetas (small files problem)
#   y con datos grandes suelen desbalancearse. Liquid Clustering ordena los
#   datos DENTRO de los archivos por las columnas elegidas, se puede cambiar
#   la clave sin reescribir la tabla y siempre puede saltar archivos que no
#   necesita leer (data skipping). Es la recomendación actual de Databricks.
#
# ¿POR QUÉ sales_orders Y POR QUÉ customer_id?
#   * Es la tabla más grande del proyecto (la mayoría de las filas de ingesta).
#   * customer_id es la clave con la que silver la cruza contra clientes: si
#     los datos quedan ordenados por esa columna, el join y los filtros por
#     cliente leen muchos menos archivos que antes.
# ============================================================================

from pyspark.sql import SparkSession

try:
    spark  # noqa: F821  (la variable ya existe en el entorno de Databricks)
except NameError:
    spark = SparkSession.builder.getOrCreate()

# ----------------------------------------------------------------------------
# SECCIÓN 0 — CONFIGURACIÓN
# ----------------------------------------------------------------------------
CATALOGO = "retail_final"
BRONZE = f"{CATALOGO}.bronze"
TABLA_ORDENES = f"{BRONZE}.sales_orders"      # la tabla más grande del proyecto

# ============================================================================
# PARTE A — OBSERVABILIDAD CON SYSTEM TABLES
# ============================================================================
# Las system tables son tablas de catálogo "system» que Databricks llena solo.
# Se consultan con SQL normal: la observabilidad no necesita otra herramienta.

# ----------------------------------------------------------------------------
# A1 — AUDITORÍA: ¿quién hizo qué sobre el proyecto? (system.access.audit)
# ----------------------------------------------------------------------------
# Se filtra por 'retail_final' en los parámetros de la petición para ver solo
# los eventos del proyecto (creación de esquemas, consultas, permisos, etc.).
# NOTA: el log de auditoría tiene una latencia de minutos/horas: si la demo
# acaba de crear objetos, los eventos de los últimos minutos pueden tardar en
# aparecer. Para la presentación conviene haber corrido 01-04 antes.
print("=" * 78)
print("A1. Auditoría del proyecto (system.access.audit, últimos 7 días)")
print("=" * 78)
try:
    spark.sql(f"""
        SELECT event_time, user_identity.email, service_name, action_name
        FROM system.access.audit
        WHERE event_date >= current_date() - INTERVAL 7 DAY
          AND CAST(request_params AS STRING) LIKE '%{CATALOGO}%'
        ORDER BY event_time DESC
        LIMIT 15
    """).show(truncate=False)
except Exception as error:
    print("La tabla system.access.audit no está habilitada en este workspace:")
    print("  " + str(error).split(" at ")[0][:200])

# ----------------------------------------------------------------------------
# A2 — LINAJE: ¿de dónde vienen los datos de cada tabla? (table_lineage)
# ----------------------------------------------------------------------------
# El linaje lo captura Databricks AUTOMÁTATICAMENTE cada vez que una consulta
# crea una tabla a partir de otra (los CREATE OR REPLACE de 02 y 03): no hay
# que documentarlo a mano. Se filtra por las tablas del catálogo del proyecto.
print("\n" + "=" * 78)
print("A2. Linaje del proyecto (system.access.table_lineage)")
print("=" * 78)
try:
    spark.sql(f"""
        SELECT source_table_full_name  AS tabla_origen,
               target_table_full_name  AS tabla_destino,
               entity_type             AS tipo
        FROM system.access.table_lineage
        WHERE source_table_full_name LIKE '{CATALOGO}.%'
           OR target_table_full_name LIKE '{CATALOGO}.%'
        ORDER BY target_table_full_name
        LIMIT 15
    """).show(truncate=False)
except Exception as error:
    print("La tabla system.access.table_lineage no está habilitada en este workspace:")
    print("  " + str(error).split(" at ")[0][:200])

# ----------------------------------------------------------------------------
# A3 — CORRIDAS DEL JOB: ¿cómo fue cada ejecución? (job_run_timeline)
# ----------------------------------------------------------------------------
# Muestra el estado (result_state) y los tiempos de cada corrida del Lakeflow
# Job del proyecto (job_id 583546273937604, configurado en la UI como se
# documenta en el README). IMPORTANTE: en job_run_timeline las filas traen
# run_name = NULL (registra PERIODOS por job_id), así que el filtro correcto
# es por job_id, NO por nombre. Cada corrida puede aparecer en varios
# estados (la historia completa: p. ej. ERROR -> SUCCEEDED tras un repair).
# El filtro por result_state='FAILED' en la segunda consulta es la "salud" del
# pipeline: si aparece, algo hay que revisar.
print("\n" + "=" * 78)
print("A3. Corridas del Job del proyecto (system.lakeflow.job_run_timeline)")
print("=" * 78)
spark.sql("""
    SELECT run_id             AS corrida,
           result_state       AS estado_final,
           period_start_time  AS inicio,
           period_end_time    AS fin
    FROM system.lakeflow.job_run_timeline
    WHERE period_start_time >= current_date() - INTERVAL 30 DAY
      AND job_id = 583546273937604
    ORDER BY period_start_time DESC, result_state
    LIMIT 15
""").show(truncate=False)

print("--- ¿Hubo corridas fallidas del proyecto en los últimos 30 días? ---")
spark.sql("""
    SELECT run_id AS corrida, result_state AS estado_final,
           period_start_time AS inicio
    FROM system.lakeflow.job_run_timeline
    WHERE period_start_time >= current_date() - INTERVAL 30 DAY
      AND job_id = 583546273937604
      AND result_state = 'FAILED'
    ORDER BY period_start_time DESC
""").show(truncate=False)

# ============================================================================
# PARTE B — OPTIMIZACIÓN: LIQUID CLUSTERING EN LA TABLA MÁS GRANDE
# ============================================================================
print("\n" + "=" * 78)
print("B. Liquid Clustering en la tabla más grande: bronze.sales_orders")
print("=" * 78)

# B1 — Fotografía ANTES: cuántos archivos hay sin clusterizar y el historial
# actual de operaciones de la tabla (para el contraste del DESPUÉS).
print("--- ANTES: archivos de la tabla antes de clusterizar ---")
spark.sql(f"DESCRIBE DETAIL {TABLA_ORDENES}").select(
    "name", "numFiles", "sizeInBytes"
).show(truncate=False)

# B2 — CLUSTER BY: declara la clave de clustering de la tabla. Con Liquid
# Clustering esto NO re-particiona carpetas ni exige reescribir todo hoy:
# ordena los datos por customer_id dentro de los archivos (los existentes
# con el próximo OPTIMIZE, los nuevos desde que se escriban).
spark.sql(f"ALTER TABLE {TABLA_ORDENES} CLUSTER BY (customer_id)")
print("[OK] CLUSTER BY (customer_id) aplicado a la tabla.")

# B3 — OPTIMIZE: reescribe los archivos ya existentes aplicando el clustering
# (además compacta archivos pequeños: menos archivos que abrir en cada join).
spark.sql(f"OPTIMIZE {TABLA_ORDENES}")
print("[OK] OPTIMIZE ejecutado.")

# B4 — EVIDENCIA 1: DESCRIBE DETAIL. La columna clusteringColumns debe mostrar
# ["customer_id"]: la tabla quedó clusterizada por la clave de join principal.
# numFiles/sizeInBytes permiten explicar la compactación de archivos.
print("\n--- EVIDENCIA (DESCRIBE DETAIL): clusteringColumns = [customer_id] ---")
spark.sql(f"DESCRIBE DETAIL {TABLA_ORDENES}").select(
    "name", "clusteringColumns", "numFiles", "sizeInBytes"
).show(truncate=False)

# B5 — EVIDENCIA 2: DESCRIBE HISTORY. El historial de versiones de Delta
# registra cada operación con su versión: aquí deben verse las versiones de
# WRITE (ingesta de los lotes), CLUSTER BY y OPTIMIZE. Es el "piloto automático
# dejando huella»: nada de esto dependió de documentarlo a mano.
print("--- EVIDENCIA (DESCRIBE HISTORY): versiones de la tabla ---")
spark.sql(f"""
    DESCRIBE HISTORY {TABLA_ORDENES}
""").select("version", "operation", "timestamp").show(truncate=False)

# ----------------------------------------------------------------------------
# CIERRE — Síntesis para la presentación (2 frases para el jurado)
# ----------------------------------------------------------------------------
# 1) Observabilidad: el workspace se audita a sí mismo (audit/lineage/jobs)
#    y todo queda consultable con SQL, sin herramientas externas.
# 2) Optimización: la tabla grande quedó clusterizada por su clave de join,
#    con evidencia en DESCRIBE DETAIL e HISTORY (versiones CLUSTER BY/OPTIMIZE).
print("\n[FIN] Observabilidad y optimización verificadas con evidencia del motor.")
