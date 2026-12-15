# ============================================================================
# PROYECTO FINAL — INGENIERÍA DE DATOS EN DATABRICKS
# Archivo : src/06_consultas_defensa.py
# Propósito: GUION DE DEMOSTRACIÓN — consultas de evidencia para la defensa
# Dataset : "Simulated Retail Customer Data" (Databricks Marketplace, esquema v01)
#
# ¿QUÉ HACE ESTE ARCHIVO? (el orden sigue la rúbrica)
#   1. EL PROBLEMA Y LOS DATOS: la pregunta de negocio respondida con gold.
#   2. LA ARQUITECTURA: los objetos del catálogo (bronze/silver/gold/governance).
#   3. LA COLUMNA VERTEBRAL — INGESTA INCREMENTAL: bronze por lote, cada
#      archivo ingestado exactamente una vez (Auto Loader + checkpoint).
#   4. LA COLUMNA VERTEBRAL — SILVER: métricas ANTES vs DESPUÉS de la limpieza.
#   5. GOLD Y LA FILA RECHAZADA: constraints activos + el INSERT que Delta
#      rechaza (evidencia en vivo, la celda DEBE fallar y se captura).
#   6. EL JOB Y SU CORRIDA: system.lakeflow.job_run_timeline (últimos 30 días).
#   7. LA GOBERNANZA: grants, mapa de acceso, Row Filter, Column Mask y TAGS.
#   8. LAS TABLAS DEL SISTEMA: linaje (table_lineage) y auditoría (audit).
#   9. EL CLUSTERING: DESCRIBE DETAIL/HISTORY de bronze.sales_orders.
#
# NOTAS PARA LA DEMO:
#   * Cada consulta está envuelta en try/except: si una evidencia aún no está
#     aplicada (p. ej. el Row Filter después de un re-despliegue), la demo NO
#     se cae: imprime [PENDIENTE] con la instrucción de arreglo.
#   * Si los filtros/máscaras/clustering no aparecen, re-ejecutar 04 y la
#     parte de clustering de 05 (CREATE OR REPLACE los borra).
# ============================================================================

from pyspark.sql import SparkSession

try:
    spark  # noqa: F821
except NameError:
    spark = SparkSession.builder.getOrCreate()

GOLD = "retail_final.gold.ventas_por_estado_segmento"
CLIENTES = "retail_final.silver.clientes"


def seccion(titulo):
    print("\n" + "=" * 78)
    print(titulo)
    print("=" * 78)


def q(descripcion, sql, mostrar=True):
    """Ejecuta una consulta de evidencia sin romper la demo si algo falta."""
    print(f"\n--- {descripcion} ---")
    try:
        df = spark.sql(sql)
        if mostrar:
            df.show(truncate=False)
        return df
    except Exception as error:
        print("[PENDIENTE] " + str(error).split(" at ")[0][:220])
        print("   -> Si es gobernanza/clustering: re-ejecutar 04 o 05.")
        return None


# ----------------------------------------------------------------------------
# 1 — EL PROBLEMA Y LOS DATOS
# ----------------------------------------------------------------------------
# La pregunta: "¿total de ventas, número de ventas y ticket promedio por estado
# del cliente y nivel de lealtad?" Esta UNA tabla gold es la respuesta, lista
# para negocio. El origen: CSV del Marketplace (bronze), limpiados en silver.
seccion("1. EL PROBLEMA Y LOS DATOS — la respuesta en una tabla")
q("Respuesta al problema de negocio (gold, ordenada por total de ventas)", f"""
    SELECT estado, nivel_lealtad, total_ventas, num_ventas,
           ROUND(ticket_promedio, 2) AS ticket_promedio, clientes_unicos
    FROM {GOLD}
    ORDER BY total_ventas DESC
""")

# ----------------------------------------------------------------------------
# 2 — LA ARQUITECTURA (los objetos, vivos en el catálogo)
# ----------------------------------------------------------------------------
seccion("2. LA ARQUITECTURA — objetos del catálogo retail_final")
q("Bronze / silver / gold / governance (la estructura real del proyecto)", """
    SELECT table_schema, table_name, table_type
    FROM retail_final.information_schema.tables
    WHERE table_schema IN ('bronze', 'silver', 'gold', 'governance')
    ORDER BY table_schema, table_name
""")

# ----------------------------------------------------------------------------
# 3 — LA COLUMNA VERTEBRAL: INGESTA INCREMENTAL
# ----------------------------------------------------------------------------
# Auto Loader ingestó cada lote EXACTAMENTE una vez: _source_file lo prueba.
# 4,074 filas = 2,037 (lote_1) + 2,037 (lote_2). Si se re-copiara un CSV,
# aquí aparecería duplicado: no aparece (checkpoint de Auto Loader).
seccion("3. INGESTA INCREMENTAL — cada lote, exactamente una vez")
q("Filas de bronze.sales_orders por archivo de origen (_source_file)", """
    SELECT element_at(split(_source_file, '/'), -1) AS archivo,
           COUNT(*) AS filas
    FROM retail_final.bronze.sales_orders
    GROUP BY 1 ORDER BY 1
""")

# ----------------------------------------------------------------------------
# 4 — LA COLUMNA VERTEBRAL: SILVER CON SUS MÉTRICAS
# ----------------------------------------------------------------------------
# ANTES (bronze) vs DESPUÉS (silver): la limpieza elimina duplicados y filas
# sin fecha; los números esperados están en el README (Verificado contra el dato real).
seccion("4. SILVER — métricas ANTES vs DESPUÉS")
q("Conteos bronze vs silver (la limpieza a la vista)", """
    SELECT 'bronze.sales_orders (ANTES)' AS etapa, COUNT(*) AS filas
      FROM retail_final.bronze.sales_orders
    UNION ALL
    SELECT 'silver.ordenes_enriquecidas (DESPUES)', COUNT(*)
      FROM retail_final.silver.ordenes_enriquecidas
    UNION ALL
    SELECT 'bronze.customers (ANTES)', COUNT(*)
      FROM retail_final.bronze.customers
    UNION ALL
    SELECT 'silver.clientes (DESPUES)', COUNT(*)
      FROM retail_final.silver.clientes
    UNION ALL
    SELECT 'bronze.sales (ANTES)', COUNT(*)
      FROM retail_final.bronze.sales
    UNION ALL
    SELECT 'silver.ventas_enriquecidas (DESPUES)', COUNT(*)
      FROM retail_final.silver.ventas_enriquecidas
    ORDER BY 1
""")

# ----------------------------------------------------------------------------
# 5 — GOLD Y LA FILA RECHAZADA (constraints)
# ----------------------------------------------------------------------------
# La calidad no se promete: se IMPONE. Delta rechaza cualquier fila que viole
# las reglas: los CHECK de total_ventas y ticket_promedio, y los NOT NULL.
seccion("5. GOLD Y LA FILA RECHAZADA — las reglas se aplican solas")
q("Constraints activos en la tabla gold (SHOW TBLPROPERTIES)",
  f"SHOW TBLPROPERTIES {GOLD}")

print("\n--- EVIDENCIA: el INSERT de una fila con total negativo DEBE fallar ---")
constraints_activos = [r.key for r in spark.sql(f"SHOW TBLPROPERTIES {GOLD}").collect()
                       if r.key.startswith("delta.constraints")]
if constraints_activos:
    try:
        spark.sql(f"""
            INSERT INTO {GOLD}
            VALUES ('ZZ', 1, -5.00, 1, -5.00, 1)
        """)
        print("[ALERTA] El INSERT PASO con constraints activas: revisar.")
    except Exception as error:
        print("[OK] Delta RECHAZO la fila (esta es la evidencia esperada):")
        print("     " + str(error).split(" at ")[0][:300])
else:
    print("[INFO] Los CHECK no estan activos AHORA, y es una decision documentada:")
    print("       Delta NO permite CHECK constraints y Row Filter en la MISMA tabla")
    print("       (ROW_LEVEL_SECURITY_FEATURE_NOT_SUPPORTED). 04 retiro los CHECK al")
    print("       activar la seguridad de fila. La evidencia de la fila rechazada")
    print("       quedo capturada en 03_gold, cuando la tabla NACIO con sus reglas")
    print("       (error DELTA_VIOLATE_CONSTRAINT_WITH_VALUES). Tema de examen.")

q("Verificación: la fila rechazada NO entró a gold (siguen las mismas filas)",
  f"SELECT COUNT(*) AS filas_gold, ROUND(SUM(total_ventas), 2) AS total_ventas FROM {GOLD}")

# ----------------------------------------------------------------------------
# 6 — EL JOB Y SU CORRIDA (C2)
# ----------------------------------------------------------------------------
# El Job "Retail Final — Pipeline Medallion" (job_id 583546273937604) orquesta
# 01_bronze -> 02_silver -> 03_gold. IMPORTANTE: en job_run_timeline las filas
# traen run_name = NULL (el timeline registra PERIODOS por job_id), así que el
# filtro correcto es por job_id, NO por nombre. Cada corrida puede aparecer en
# varios estados: aquí se ve la historia real de la primera corrida — falló en
# 03_gold (2 intentos + reintento automático por el conflicto CHECK/Row Filter),
# fue REPARADA (repair-run) y terminó SUCCEEDED: gestión de errores viva.
seccion("6. EL JOB Y SU CORRIDA — system.lakeflow.job_run_timeline (30 días)")
q("Corridas del Job del proyecto (periodos por job_id: la historia completa)", """
    SELECT run_id, result_state,
           CAST(period_start_time AS string) AS inicio,
           CAST(period_end_time AS string) AS fin
    FROM system.lakeflow.job_run_timeline
    WHERE job_id = 583546273937604
      AND period_start_time >= now() - INTERVAL 30 DAYS
    ORDER BY period_start_time DESC, result_state
""")

# ----------------------------------------------------------------------------
# 7 — LA GOBERNANZA (C3)
# ----------------------------------------------------------------------------
# Mínimo privilegio (grants), mapa como dato, Row Filter (la tabla se defiende
# sola) y Column Mask (el PII se enmascara para quien no es admin).
seccion("7. LA GOBERNANZA — grants, Row Filter, Column Mask y TAGS")
q("SHOW GRANTS: mínimo privilegio sobre el esquema gold",
  "SHOW GRANTS ON SCHEMA retail_final.gold")
q("Mapa de acceso: la gobernanza es un DATO (insertar fila = cambiar regla)",
  "SELECT * FROM retail_final.governance.mapa_acceso_estado ORDER BY estado")
q("Row Filter en acción: SOLO los estados autorizados son visibles",
  f"SELECT DISTINCT estado FROM {GOLD} ORDER BY 1")
q("Column Mask en acción: PII leído como dueño, sin ser retail_admins", f"""
    SELECT customer_id, customer_name, postcode, ship_to_address
    FROM {CLIENTES} LIMIT 5
""")
q("TAGS de columnas sensibles (lo que ve el auditor en el catálogo)", """
    SELECT table_name, column_name, tag_name, tag_value
    FROM retail_final.information_schema.column_tags
    WHERE schema_name IN ('silver', 'gold')
    ORDER BY table_name, column_name, tag_name
""")

# ----------------------------------------------------------------------------
# 8 — LAS TABLAS DEL SISTEMA (C5): linaje y auditoría
# ----------------------------------------------------------------------------
seccion("8. LAS TABLAS DEL SISTEMA — linaje y auditoría")
q("Linaje: el recorrido completo bronze -> silver -> gold", """
    SELECT DISTINCT source_table_full_name AS origen,
           target_table_full_name AS destino
    FROM system.access.table_lineage
    WHERE target_table_full_name LIKE 'retail_final.%'
    ORDER BY origen
""")
q("Auditoría: quién tocó retail_final en los últimos 7 días", """
    SELECT CAST(event_time AS string) AS momento,
           service_name, action_name
    FROM system.access.audit
    WHERE event_time >= now() - INTERVAL 7 DAYS
      AND to_json(request_params) LIKE '%retail_final%'
    ORDER BY event_time DESC
    LIMIT 15
""")

# ----------------------------------------------------------------------------
# 9 — EL CLUSTERING (C5): Liquid Clustering sobre bronze.sales_orders
# ----------------------------------------------------------------------------
# Se eligió clustering (customer_id) en vez de particiones: el volumen es
# pequeño y el patrón de consulta filtra por cliente, no por fecha.
seccion("9. EL CLUSTERING — Liquid Clustering de bronze.sales_orders")
q("DESCRIBE DETAIL: la clave de clustering declarada",
  "DESCRIBE DETAIL retail_final.bronze.sales_orders")
q("DESCRIBE HISTORY: las últimas 5 operaciones sobre la tabla",
  "DESCRIBE HISTORY retail_final.bronze.sales_orders")

print("\n" + "=" * 78)
print("DEMOSTRACIÓN COMPLETA — cada sección corresponde a un punto de la rúbrica")
print("=" * 78)