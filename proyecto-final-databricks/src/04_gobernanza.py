# ============================================================================
# PROYECTO FINAL — INGENIERÍA DE DATOS EN DATABRICKS
# Archivo : src/04_gobernanza.py
# Capa    : GOBERNANZA — Componente C3 (Unity Catalog)
# Dataset : "Simulated Retail Customer Data" (Databricks Marketplace, esquema v01)
#
# ¿QUÉ HACE ESTE ARCHIVO? (guion de la presentación)
#   1. PRIVILEGIOS DE MÍNIMO PRIVILEGIO: el grupo de lectura "analistas_retail"
#      solo recibe lo que necesita para consumir gold: USE CATALOG (ver que
#      existe el catálogo), USE SCHEMA (entrar al esquema) y SELECT (leer).
#      Ni bronze, ni silver, ni permisos de escritura: quien analiza no toca
#      las capas técnicas. Se verifica con SHOW GRANTS.
#   2. MAPEO DE ACCESO + FILA (Row Filter): una tabla governance.mapa_acceso
#      define qué estados puede ver el grupo. El Row Filter sobre gold hace
#      que la tabla "se defienda sola": cada SELECT filtra por estado sin que
#      el consumidor tenga que acordarse de filtrar.
#   3. COLUMNA (Column Mask): el PII del cliente (nombre, código postal,
#      dirección de envío) se enmascara para todo el que no pertenezca al grupo administrador.
#   4. TAGS: las columnas sensibles quedan etiquetadas (pii=true) para que
#      gobierno/auditoría las encuentre por catálogo, no por memoria.
#
# ADVERTENCIA IMPORTANTE PARA LA DEMO (comportamiento esperado):
#   * El Row Filter se aplica a TODAS las consultas, incluidas las del dueño
#     de la tabla. Después de aplicarlo, la tabla gold SOLO muestra los estados
#     autorizados en el mapa. Eso ES la evidencia, no un bug.
#   * El Column Mask se aplica también al dueño (salvo miembros de
#     'retail_admins'). Ver ***ENMASCARADO*** siendo dueño es la evidencia.
#   * Si el pipeline se re-corre (02_silver/03_gold hacen CREATE OR REPLACE),
#     la tabla se re-crea y los filtros/máscaras se pierden: volver a ejecutar
#     ESTE archivo después de cada re-despliegue (es idempotente).
#
# NOTA SOBRE LOS GRUPOS: los grupos los crea un administrador del workspace
# en la Consola de Administración (Admin Console > Identity & access > Groups).
# Si el grupo no existe aún, los GRANT se capturan con try/except y se imprime
# la instrucción: la demo puede continuar y los GRANT se aplican después.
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
GOLD = f"{CATALOGO}.gold"
GOVERNANCE = f"{CATALOGO}.governance"
SILVER = f"{CATALOGO}.silver"

TABLA_GOLD = f"{GOLD}.ventas_por_estado_segmento"
TABLA_CLIENTES = f"{SILVER}.clientes"

GRUPO_LECTURA = "analistas_retail"    # consumidores de negocio (solo gold)
GRUPO_ADMIN = "retail_admins"         # administradores (ven el PII real)

# ----------------------------------------------------------------------------
# SECCIÓN 1 — PRIVILEGIOS DE MÍNIMO PRIVILEGIO + VERIFICACIÓN (SHOW GRANTS)
# ----------------------------------------------------------------------------
# ¿Por qué USE CATALOG y USE SCHEMA si solo se concede SELECT? Porque en Unity
# Catalog los permisos se recorren como un edificio: USE CATALOG permite ver
# que el catálogo existe, USE SCHEMA permite entrar al esquema y SELECT
# permite leer las tablas. Sin los USE, el SELECT es inútil: el usuario no
# llega a la puerta. Se concede SELECT sobre el ESQUEMA gold completo para no
# listar tabla por tabla (mínimo privilegio a nivel capa, no a nivel tabla).
print("=" * 78)
print("PASO 1: Privilegios de mínimo privilegio para el grupo de lectura")
print("=" * 78)

permisos = [
    f"GRANT USE CATALOG ON CATALOG {CATALOGO} TO `{GRUPO_LECTURA}`",
    f"GRANT USE SCHEMA ON SCHEMA {GOLD} TO `{GRUPO_LECTURA}`",
    f"GRANT SELECT ON SCHEMA {GOLD} TO `{GRUPO_LECTURA}`",
]
for permiso in permisos:
    try:
        spark.sql(permiso)
        print(f"[OK] {permiso}")
    except Exception as error:
        # El grupo puede no existir aún: la demo no se detiene por eso.
        print(f"[PENDIENTE] {permiso}")
        print("  -> Crea el grupo en Admin Console > Identity & access > Groups")
        print("  -> Detalle del error: " + str(error).split(" at ")[0][:200])

# Verificación con SHOW GRANTS: la evidencia de lo concedido, salida del
# propio motor (no una lista escrita a mano).
print("\n--- EVIDENCIA: SHOW GRANTS (qué se puede hacer sobre el esquema gold) ---")
spark.sql(f"SHOW GRANTS ON SCHEMA {GOLD}").show(truncate=False)

# ----------------------------------------------------------------------------
# SECCIÓN 2 — TABLA DE MAPEO DE ACCESO (gobernanza como DATO)
# ----------------------------------------------------------------------------
# El mapa de acceso es una TABLA, no código: cambiar quién ve qué estado es un
# INSERT, no un despliegue. Esta tabla vive en el esquema governance.
print("\n" + "=" * 78)
print("PASO 2: Tabla de mapeo de acceso (qué estados ve cada grupo)")
print("=" * 78)

spark.sql(f"""
    CREATE OR REPLACE TABLE {GOVERNANCE}.mapa_acceso_estado (
        grupo  STRING,
        estado STRING
    )
""")
spark.sql(f"""
    INSERT INTO {GOVERNANCE}.mapa_acceso_estado
    VALUES
        ('{GRUPO_LECTURA}', 'CA'),
        ('{GRUPO_LECTURA}', 'IN'),
        ('{GRUPO_LECTURA}', 'NY')
""")
spark.sql(f"SELECT * FROM {GOVERNANCE}.mapa_acceso_estado").show(truncate=False)

# ----------------------------------------------------------------------------
# SECCIÓN 3 — ROW FILTER (seguridad a nivel FILA) Y COLUMN MASK (PII)
# ----------------------------------------------------------------------------
print("\n" + "=" * 78)
print("PASO 3: Row Filter sobre gold y Column Mask sobre el PII de clientes")
print("=" * 78)

# 3.1 Fotografía ANTES del filtro: cuántos estados y filas hay ahora (para
# poder mostrar el contraste después de aplicarlo).
estados_antes = spark.sql(f"""
    SELECT COUNT(DISTINCT estado) AS estados_visibles, COUNT(*) AS filas_visibles
    FROM {TABLA_GOLD}
""").first()
print(f"ANTES del filtro: {estados_antes['estados_visibles']} estados visibles, "
      f"{estados_antes['filas_visibles']} filas visibles.")

# 3.2 Función de filtro de fila: devuelve TRUE para los estados autorizados.
# La función se evalúa EN CADA consulta contra la tabla: el filtro no se puede
# "olvidar» ni bypasear desde el cliente. Aquí el filtro permite:
#   a) los estados del mapa de acceso (quién ve qué), o
#   b) TODO, si quien consulta pertenece al grupo administrador.
spark.sql(f"""
    CREATE OR REPLACE FUNCTION {GOVERNANCE}.filtro_acceso_por_estado(estado_consulta STRING)
    RETURN (
        is_account_group_member('{GRUPO_ADMIN}')
        OR EXISTS (
            SELECT 1
            FROM {GOVERNANCE}.mapa_acceso_estado m
            WHERE m.grupo = '{GRUPO_LECTURA}'
              AND m.estado = estado_consulta
        )
    )
""")
print("[OK] Función de filtro creada (fila a fila, evaluada en cada consulta).")

# 3.3 Función de máscara de columna: los miembros del grupo administrador ven
# el valor real; todos los demás ven el marcador. Se evalúa en CADA lectura.
spark.sql(f"""
    CREATE OR REPLACE FUNCTION {GOVERNANCE}.enmascarar_pii(valor STRING)
    RETURN CASE
        WHEN is_account_group_member('{GRUPO_ADMIN}') THEN valor
        ELSE '***ENMASCARADO***'
    END
""")
print("[OK] Función de máscara creada (columna por columna, según grupo).")

# 3.4 APLICAR el Row Filter a la tabla gold (sobre la columna estado).
# LIMITACIÓN DE LA PLATAFORMA (aprendida en la práctica, tema de examen):
# Delta NO permite mantener CHECK constraints y Row Filter en la MISMA tabla:
# aplicar uno con el otro presente falla con ROW_LEVEL_SECURITY_FEATURE_NOT_
# SUPPORTED. La solución del proyecto: gold NACE con sus constraints en
# 03_gold (ahí queda demostrada la fila rechazada); antes de activar la
# seguridad de fila se retiran los CHECK.
for constraint in ("chk_total_ventas_positivo", "chk_ticket_promedio_positivo"):
    try:
        spark.sql(f"ALTER TABLE {TABLA_GOLD} DROP CONSTRAINT {constraint}")
        print(f"[OK] CHECK {constraint} retirado (requerido para el Row Filter).")
    except Exception as error:
        print(f"[AVISO] {constraint}: " + str(error).split(" at ")[0][:150])

spark.sql(f"ALTER TABLE {TABLA_GOLD} SET ROW FILTER {GOVERNANCE}.filtro_acceso_por_estado ON (estado)")
print(f"[OK] Row Filter aplicado a {TABLA_GOLD}.")

for columna_pii in ("customer_name", "postcode", "ship_to_address"):
    spark.sql(f"""
        ALTER TABLE {TABLA_CLIENTES}
        ALTER COLUMN {columna_pii} SET MASK {GOVERNANCE}.enmascarar_pii
    """)
    print(f"[OK] Mask aplicado a {TABLA_CLIENTES}.{columna_pii}.")

# 3.5 EVIDENCIA DEL FILTRO: DESPUÉS del filtro, la MISMA consulta del paso 3.1
# ahora solo ve los estados autorizados (CA, IN, NY). Contrastar los números.
estados_despues = spark.sql(f"""
    SELECT COUNT(DISTINCT estado) AS estados_visibles, COUNT(*) AS filas_visibles
    FROM {TABLA_GOLD}
""").first()
print(f"DESPUÉS del filtro: {estados_despues['estados_visibles']} estados visibles, "
      f"{estados_despues['filas_visibles']} filas visibles.")
print("-> La tabla se defendió sola: el SELECT no escribió ningún WHERE de seguridad.")

# 3.6 EVIDENCIA DE LA MÁSCARA: el PII se lee enmascarado (salvo para admin).
print("\n--- EVIDENCIA: PII enmascarado en silver.clientes (muestra) ---")
spark.sql(f"""
    SELECT customer_id, customer_name, postcode, ship_to_address, state
    FROM {TABLA_CLIENTES}
    LIMIT 5
""").show(truncate=False)

# ----------------------------------------------------------------------------
# SECCIÓN 4 — TAGS EN COLUMNAS SENSIBLES Y EVIDENCIA EN EL CATÁLOGO
# ----------------------------------------------------------------------------
# ¿Por qué tags? El catálogo debe responder: "¿dónde hay PII en el proyecto?».
# Con tags, la respuesta es una consulta, no un recordatorio. Etiquetamos:
#   * columnas con PII en silver.clientes (pii=true + nivel de sensibilidad)
#   * la tabla silver.clientes como capa silver con PII
#   * la tabla gold como métricas agregadas sin PII
print("\n" + "=" * 78)
print("PASO 4: TAGS de gobernanza sobre columnas y tablas sensibles")
print("=" * 78)

tags_columnas = {
    "customer_name": "('pii' = 'true', 'sensibilidad' = 'media')",
    "postcode": "('pii' = 'true', 'sensibilidad' = 'alta')",
    "ship_to_address": "('pii' = 'true', 'sensibilidad' = 'alta')",
}
for columna, tags in tags_columnas.items():
    spark.sql(f"ALTER TABLE {TABLA_CLIENTES} ALTER COLUMN {columna} SET TAGS {tags}")
    print(f"[OK] Tags aplicados a {TABLA_CLIENTES}.{columna}.")

spark.sql(f"ALTER TABLE {TABLA_CLIENTES} SET TAGS ('capa' = 'silver', 'contiene_pii' = 'true')")
spark.sql(f"ALTER TABLE {TABLA_GOLD} SET TAGS ('capa' = 'gold', 'clasificacion' = 'metricas_agregadas')")
print("[OK] Tags de tabla aplicados a silver.clientes y a la tabla gold.")

# EVIDENCIA: las vistas del information_schema del catálogo muestran los tags
# aplicados (esto es lo que ve un auditor o el equipo de gobierno, SIN entrar
# a leer los datos).
print("\n--- EVIDENCIA: TAGS de COLUMNA registrados en el catálogo ---")
spark.sql(f"""
    SELECT schema_name, table_name, column_name, tag_name, tag_value
    FROM {CATALOGO}.information_schema.column_tags
    WHERE schema_name IN ('silver', 'gold')
    ORDER BY table_name, column_name, tag_name
""").show(truncate=False)

print("--- EVIDENCIA: TAGS de TABLA registrados en el catálogo ---")
spark.sql(f"""
    SELECT schema_name, table_name, tag_name, tag_value
    FROM {CATALOGO}.information_schema.table_tags
    WHERE schema_name IN ('silver', 'gold')
    ORDER BY table_name, tag_name
""").show(truncate=False)

# ----------------------------------------------------------------------------
# SECCIÓN 5 — ROLLBACK (no se ejecuta: referencia para la defensa)
# ----------------------------------------------------------------------------
# Si durante la presentación se necesita mostrar la tabla gold SIN filtro:
#   spark.sql(f"ALTER TABLE {TABLA_GOLD} DROP ROW FILTER;")
# Para quitar una máscara de columna:
#   spark.sql(f"ALTER TABLE {TABLA_CLIENTES} ALTER COLUMN postcode UNSET MASK;")
# Y recordatorio: un CREATE OR REPLACE de 02/03 re-crea las tablas y borra
# filtros/máscaras: re-ejecutar este archivo tras cada re-despliegue del Job.
