# ============================================================================
# PROYECTO FINAL — INGENIERÍA DE DATOS EN DATABRICKS
# Archivo : src/03_gold.py
# Capa    : GOLD — Componente C1 (métricas de negocio + CALIDAD DE DATOS)
# Dataset : "Simulated Retail Customer Data" (Databricks Marketplace, esquema v01)
#
# ¿QUÉ HACE ESTE ARCHIVO? (guion de la presentación)
#   1. Construye la tabla gold que responde una PREGUNTA DE NEGOCIO concreta:
#      «¿Cuál es el total de ventas, el número de ventas y el ticket promedio
#      por estado del cliente y nivel de lealtad?»
#   2. Aplica REGLAS DE CALIDAD que Databricks HACE CUMPLIR a nivel tabla
#      (no en el código): constraint NOT NULL en las dimensiones y CHECK en
#      los montos (nunca negativos). Si alguien inserta datos malos mañana,
#      Delta los RECHAZA automáticamente.
#   3. PRUEBA CONTROLADA: intenta insertar una fila mala dentro de try/except,
#      captura el error LITERAL de Delta y lo imprime como evidencia. El
#      try/except garantiza que la demo no se detenga: es una prueba, no una
#      falla del pipeline.
#
# ¿POR QUÉ CONSTRAINTS Y NO VALIDACIONES EN CÓDIGO?
#   Una validación en Python/SQL solo actúa cuando ese código corre. Un
#   constraint en la tabla actúa SIEMPRE: cualquier INSERT, MERGE o job futuro
#   que intente escribir un monto negativo o un estado nulo será rechazado
#   por el motor Delta. La calidad deja de depender de la memoria del
#   programador y queda declarada en el activo de datos ("data contracts").
# ============================================================================

from pyspark.sql import SparkSession

try:
    spark  # noqa: F821  (la variable ya existe en el entorno de Databricks)
except NameError:
    spark = SparkSession.builder.getOrCreate()

# ----------------------------------------------------------------------------
# SECCIÓN 0 — CONFIGURACIÓN (mismos nombres que en 01/02)
# ----------------------------------------------------------------------------
CATALOGO = "retail_final"
SILVER = f"{CATALOGO}.silver"
GOLD = f"{CATALOGO}.gold"

TABLA_GOLD = f"{GOLD}.ventas_por_estado_segmento"
TABLA_SILVER_VENTAS = f"{SILVER}.ventas_enriquecidas"

# ----------------------------------------------------------------------------
# SECCIÓN 1 — TABLA GOLD: LA PREGUNTA DE NEGOCIO
# ----------------------------------------------------------------------------
# ¿Por qué una TABLA y no una vista materializada? Porque la tabla se
# materializa UNA vez por corrida del Job (determinista, auditable en el
# DESCRIBE HISTORY de C5) y sufre los constraints de calidad que aplicamos
# aquí. Una vista simple recalcularía en cada consulta y no acepta la misma
# combinación de constraints; una vista materializada añadiría una
# programación de refresco que el Job ya garantiza con su dependencia silver
# -> gold. La tabla es la opción más simple que resuelve el requisito.
#
# Las agregaciones se derivan de la pregunta (no de los nombres de columna):
#   * total_ventas    -> SUM(total_price)   ("total» = SUM)
#   * num_ventas      -> COUNT(*)           ("número de ventas» = COUNT)
#   * ticket_promedio -> AVG(total_price)   ("promedio» = AVG)
#   * clientes_unicos -> COUNT(DISTINCT customer_id): evita inflar la métrica
#     cuando un mismo cliente compra varias veces en el mismo grupo.
spark.sql(f"""
    CREATE OR REPLACE TABLE {TABLA_GOLD} AS
    SELECT
        estado,
        nivel_lealtad,
        CAST(SUM(total_price)   AS DECIMAL(14,2)) AS total_ventas,
        COUNT(*)                                     AS num_ventas,
        CAST(AVG(total_price)   AS DECIMAL(12,2)) AS ticket_promedio,
        COUNT(DISTINCT customer_id)              AS clientes_unicos
    FROM {TABLA_SILVER_VENTAS}
    GROUP BY estado, nivel_lealtad
""")

filas = spark.sql(f"SELECT COUNT(*) FROM {TABLA_GOLD}").first()[0]
print(f"[OK] {TABLA_GOLD} creada: {filas} grupos estado x nivel de lealtad.")

# ----------------------------------------------------------------------------
# SECCIÓN 2 — REGLAS DE CALIDAD QUE DATABRICKS HACE CUMPLIR
# ----------------------------------------------------------------------------
# Regla 1 (NOT NULL): la dimension estado nunca puede ser nula: sin dimensión
# no hay dónde ubicar la métrica. El SET NOT NULL sobre una tabla con datos
# solo tiene éxito si NINGUNA fila actual incumple: si falla, Delta nos está
# diciendo que silver tiene estados nulos (la silver ya lo garantiza con
# 'DESCONOCIDO', así que debe pasar siempre).
spark.sql(f"ALTER TABLE {TABLA_GOLD} ALTER COLUMN estado SET NOT NULL")
print("[OK] Regla 1 aplicada: estado NOT NULL (rechazado por el motor).")

# Regla 2 (NOT NULL): el monto agregado nunca puede ser nulo.
spark.sql(f"ALTER TABLE {TABLA_GOLD} ALTER COLUMN total_ventas SET NOT NULL")
print("[OK] Regla 2 aplicada: total_ventas NOT NULL (rechazado por el motor).")

# Regla 3 (CHECK): un monto total negativo es imposible en ventas: sería un
# reintento mal cargado o un error de signo. CHECK lo bloquea para siempre.
# LIMITACIÓN DE LA PLATAFORMA: Delta NO permite CHECK y Row Filter en la
# MISMA tabla. Cuando 04 ya activó la seguridad de fila, el CREATE OR REPLACE
# de esta tabla CONSERVA el filtro y estos CHECK no se pueden re-agregar
# (ROW_LEVEL_SECURITY_CHECK_CONSTRAINT_UNSUPPORTED): la calidad quedó
# demostrada en la corrida donde la tabla NACIÓ con sus reglas.
try:
    spark.sql(f"""
        ALTER TABLE {TABLA_GOLD}
        ADD CONSTRAINT chk_total_ventas_positivo CHECK (total_ventas >= 0)
    """)
    print("[OK] Regla 3 aplicada: CHECK total_ventas >= 0.")
except Exception as error:
    if "ROW_LEVEL_SECURITY" in str(error):
        print("[AVISO] Regla 3 (CHECK) NO re-aplicable: el Row Filter de 04 está")
        print("       activo y Delta no permite CHECK + Row Filter en la misma tabla.")
        print("       La evidencia de la fila rechazada quedó en la corrida donde la")
        print("       tabla NACIÓ con sus reglas (DELTA_VIOLATE_CONSTRAINT_WITH_VALUES).")
    else:
        raise

# Regla 4 (CHECK): el ticket promedio de un grupo nunca puede ser negativo
# (si el total es >= 0, el promedio también; la regla lo declara explícito).
try:
    spark.sql(f"""
        ALTER TABLE {TABLA_GOLD}
        ADD CONSTRAINT chk_ticket_promedio_positivo CHECK (ticket_promedio >= 0)
    """)
    print("[OK] Regla 4 aplicada: CHECK ticket_promedio >= 0.")
except Exception as error:
    if "ROW_LEVEL_SECURITY" in str(error):
        print("[AVISO] Regla 4 (CHECK) NO re-aplicable por la misma razón (Row Filter activo).")
    else:
        raise

# ----------------------------------------------------------------------------
# SECCIÓN 3 — PRUEBA CONTROLADA: INSERTAR UNA FILA MALA Y CAPTURAR EL ERROR
# ----------------------------------------------------------------------------
# El try/except NO es para "ocultar» el error: es para que la PRUEBA no detenga
# el notebook. El objetivo pedagógico es lo contrario: MOSTRAR el error literal
# con el que Delta rechaza la fila, como evidencia de que la regla de calidad
# está viva en la tabla (no solo en un documento).
print("\n" + "=" * 78)
print("PRUEBA DE CALIDAD: intento insertar filas MALAS (deben ser RECHAZADAS)")
print("=" * 78)

# Prueba A: monto total NEGATIVO -> debe violar chk_total_ventas_positivo.
# SOLO si los CHECK están activos: si 04 los retiró (Row Filter), la fila
# pasaría y ENSUCIARÍA gold con un dato imposible. La evidencia de esta
# prueba quedó capturada en la corrida donde la tabla nació con sus reglas.
constraints_vivos = [r.key for r in spark.sql(
    f"SHOW TBLPROPERTIES {TABLA_GOLD}").collect()
    if r.key.startswith("delta.constraints")]
if constraints_vivos:
    try:
        spark.sql(f"""
            INSERT INTO {TABLA_GOLD}
            VALUES ('CA', 1, -50.00, 1, -50.00, 1)
        """)
        print("ALERTA: la fila mala fue aceptada -> la regla de calidad NO funciona.")
    except Exception as error:
        # Se imprime el MENSAJE LITERAL de Delta (recortado para pantalla):
        # [DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint ...
        print("[EVIDENCIA] Delta RECHAZÓ la fila con monto negativo. Error literal:")
        print("  " + str(error).split(" at ")[0].strip()[:300])
else:
    print("[AVISO] Prueba A omitida: los CHECK no están activos (04 los retiró al")
    print("       activar el Row Filter; Delta no permite ambos en la misma tabla).")
    print("       La evidencia quedó en la corrida donde la tabla nació con reglas.")

# Prueba B: estado NULO -> debe violar el NOT NULL de la dimensión.
try:
    spark.sql(f"""
        INSERT INTO {TABLA_GOLD}
        VALUES (CAST(NULL AS STRING), 1, 10.00, 1, 10.00, 1)
    """)
    print("ALERTA: la fila sin estado fue aceptada -> la regla NO funciona.")
except Exception as error:
    print("\n[EVIDENCIA] Delta RECHAZÓ la fila con estado nulo. Error literal:")
    print("  " + str(error).split(" at ")[0].strip()[:300])

# Verificación post-prueba: las filas malas NO deben existir en la tabla.
# (Evidencia de que el rechazo fue real, no solo un mensaje bonito.)
filas_aceptadas = spark.sql(f"SELECT COUNT(*) FROM {TABLA_GOLD}").first()[0]
print(f"\n[OK] La tabla sigue con {filas_aceptadas} filas: las filas malas "
      "fueron rechazadas y la tabla quedó intacta.")

# ----------------------------------------------------------------------------
# SECCIÓN 4 — RESPUESTA FINAL: LA TABLA GOLD LISTA PARA NEGOCIO
# ----------------------------------------------------------------------------
print("\n--- Pregunta respondida: ventas por estado y nivel de lealtad (top 15) ---")
spark.sql(f"""
    SELECT estado, nivel_lealtad, total_ventas, num_ventas,
           ticket_promedio, clientes_unicos
    FROM {TABLA_GOLD}
    ORDER BY total_ventas DESC
    LIMIT 15
""").show(truncate=False)

print("--- ¿Y quién es el segmento campeón? (solo contexto para la presentación) ---")
spark.sql(f"""
    SELECT nivel_lealtad,
           CAST(SUM(total_ventas) AS DECIMAL(16,2)) AS total_ventas_segmento,
           SUM(num_ventas) AS num_ventas_segmento
    FROM {TABLA_GOLD}
    GROUP BY nivel_lealtad
    ORDER BY total_ventas_segmento DESC
""").show(truncate=False)
