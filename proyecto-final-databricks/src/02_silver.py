# ============================================================================
# PROYECTO FINAL — INGENIERÍA DE DATOS EN DATABRICKS
# Archivo : src/02_silver.py
# Capa    : SILVER — Columna vertebral V2 (datos limpios y enriquecidos)
# Dataset : "Simulated Retail Customer Data" (Databricks Marketplace, esquema v01)
#
# ¿QUÉ HACE ESTE ARCHIVO? (guion de la presentación)
#   1. Mide el estado ANTES: cuántas filas, duplicados y nulos trae bronze
#      (bronze es crudo: llega texto, con repeticiones y campos vacíos).
#   2. Construye las tablas silver aplicando, en orden:
#      a) CASTEO DE TIPOS  -> de texto (bronze) a BIGINT/DATE/DECIMAL/TIMESTAMP.
#      b) REGLAS DE NULOS  -> claras y explicables (ver abajo por tabla).
#      c) DEDUPLICACIÓN    -> por LLAVE DE NEGOCIO, con criterio documentado.
#      d) JOINS            -> enriquecer ventas y órdenes con datos del cliente.
#   3. Mide el estado DESPUÉS y muestra la tabla comparativa ANTES vs DESPUÉS
#      (filas, duplicados eliminados, nulos excluidos/normalizados).
#
# REGLAS DE NEGOCIO (las preguntas que hará el jurado, respondidas aquí):
#   * customers: es una tabla con HISTORIAL de versiones (columnas valid_from /
#     valid_to tipo SCD). REGLA: nos quedamos con la versión MÁS RECIENTE de cada
#     cliente (MAX(valid_from)). Un cliente vivo con varias filas es historia,
#     no duplicado técnico: en silver debe existir UNA fila por cliente.
#   * sales: la llave de negocio es (customer_id, product_name, order_date).
#     REGLA: si esa combinación aparece varias veces (reintento de carga), nos
#     quedamos con la de MAYOR total_price (la versión con el dato completo).
#   * sales_orders: la llave de negocio es order_number. REGLA 1: una orden sin
#     fecha (order_datetime nulo) NO puede atribuirse a ningún período -> se
#     EXCLUYE y se cuenta en el resumen (no se "inventa" una fecha). REGLA 2:
#     si una orden aparece varias veces, nos quedamos con la versión MÁS
#     COMPLETA (mayor number_of_line_items).
#   * Nulos en atributos descriptivos (unit, district, city): se normalizan a
#     'DESCONOCIDO' para que el reporting nunca muestre NULLs ambiguos.
#
# POR QUÉ TRY_CAST Y NO CAST (hallazgo real del dataset):
#   El CSV usa el TEXTO literal 'NULL' en campos vacíos (p. ej. valid_to) y
#   campos citados con comillas dobladas. CAST estricto FALLA la corrida con
#   el error "'NULL' cannot be cast to BIGINT". TRY_CAST convierte lo
#   malformado en NULL y la REGLA DE NEGOCIO decide qué hacer con él: el
#   pipeline nunca se cae por un dato sucio (resiliencia ante la realidad).
#
#   Además, NULLIF(columna, 'NULL') normaliza el texto 'NULL' a NULL real para
#   que COALESCE pueda reemplazarlo por 'DESCONOCIDO' (COALESCE no atrapa el
#   texto 'NULL' porque técnicamente no es nulo: es un string con 4 letras).
# ============================================================================

from pyspark.sql import SparkSession

try:
    spark  # noqa: F821  (la variable ya existe en el entorno de Databricks)
except NameError:
    spark = SparkSession.builder.getOrCreate()

# ----------------------------------------------------------------------------
# SECCIÓN 0 — CONFIGURACIÓN (mismos nombres que en 01_bronze.py)
# ----------------------------------------------------------------------------
CATALOGO = "retail_final"
BRONZE = f"{CATALOGO}.bronze"
SILVER = f"{CATALOGO}.silver"

# Origen (bronze) -> destino (silver) de cada flujo de limpieza.
FLUJOS = {
    "clientes": (f"{BRONZE}.customers", f"{SILVER}.clientes"),
    "ventas_enriquecidas": (f"{BRONZE}.sales", f"{SILVER}.ventas_enriquecidas"),
    "ordenes_enriquecidas": (f"{BRONZE}.sales_orders", f"{SILVER}.ordenes_enriquecidas"),
}

# ----------------------------------------------------------------------------
# SECCIÓN 1 — MÉTRICAS "ANTES" (fotografía del estado sucio de bronze)
# ----------------------------------------------------------------------------
def metricas_antes():
    """Mide filas, duplicados y nulos de las tablas bronze.

    ¿Por qué medir ANTES? Porque la evidencia de la limpieza es comparativa:
    "eliminamos N duplicados" solo es defendible si se muestra de dónde salió N.
    Estas métricas son las MISMAS que usará el resumen final ANTES vs DESPUÉS.
    """
    metricas = {}

    # --- customers: duplicados = filas - clientes distintos (versiones viejas)
    fila = spark.sql(f"""
        SELECT COUNT(*)                          AS filas,
               COUNT(DISTINCT customer_id)        AS llaves_distintas,
               SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS nulos_llave
        FROM {FLUJOS['clientes'][0]}
    """).first()
    metricas["clientes"] = {
        "filas": fila["filas"],
        "llaves_unicas": fila["llaves_distintas"],
        "duplicados_eliminables": fila["filas"] - fila["llaves_distintas"] - fila["nulos_llave"],
        "nulos_excluidos": fila["nulos_llave"],
        "nulos_normalizados": spark.sql(f"""
            SELECT COUNT(*) FROM {FLUJOS['clientes'][0]}
            WHERE unit IS NULL OR district IS NULL OR district = 'NULL'
        """).first()[0],
    }

    # --- sales: duplicados por (customer_id, product_name, order_date)
    fila = spark.sql(f"""
        SELECT COUNT(*) AS filas,
               COUNT(DISTINCT CONCAT(customer_id, '|', product_name, '|', order_date)) AS llaves_distintas,
               SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS nulos_llave
        FROM {FLUJOS['ventas_enriquecidas'][0]}
    """).first()
    metricas["ventas_enriquecidas"] = {
        "filas": fila["filas"],
        "llaves_unicas": fila["llaves_distintas"],
        "duplicados_eliminables": fila["filas"] - fila["llaves_distintas"] - fila["nulos_llave"],
        "nulos_excluidos": fila["nulos_llave"],
        "nulos_normalizados": 0,
    }

    # --- sales_orders: duplicados por order_number + órdenes sin fecha
    fila = spark.sql(f"""
        SELECT COUNT(*) AS filas,
               COUNT(DISTINCT order_number) AS llaves_distintas,
               SUM(CASE WHEN TRY_CAST(order_datetime AS BIGINT) IS NULL
                        THEN 1 ELSE 0 END) AS sin_fecha
        FROM {FLUJOS['ordenes_enriquecidas'][0]}
    """).first()
    metricas["ordenes_enriquecidas"] = {
        "filas": fila["filas"],
        "llaves_unicas": fila["llaves_distintas"],
        "duplicados_eliminables": (
            # Ojo: sobre las órdenes CON fecha se deduplica; sin fecha se excluye.
            # Aproximamos el techo de duplicados como filas - llaves - sin_fecha
            # y el número exacto lo da el resumen final (antes - después - excluidos).
            fila["filas"] - fila["llaves_distintas"] - fila["sin_fecha"]
        ),
        "nulos_excluidos": fila["sin_fecha"],
        "nulos_normalizados": 0,
    }
    return metricas


# ----------------------------------------------------------------------------
# SECCIÓN 2 — SILVER.CLIENTES (dedup + casteo + normalización de nulos)
# ----------------------------------------------------------------------------
def construir_clientes():
    """Una fila por cliente: la versión más reciente de su historial.

    El ROW_NUMBER particiona por cliente y ordena por valid_from DESC:
    numero_version = 1 es la fila más reciente (la "foto vigente" del cliente).
    Es el patrón estándar para elegir la fila actual de un historial (SCD).
    """
    spark.sql(f"""
        CREATE OR REPLACE TABLE {FLUJOS['clientes'][1]} AS
        WITH versiones AS (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY TRY_CAST(customer_id AS BIGINT)
                    ORDER BY TRY_CAST(valid_from AS BIGINT) DESC NULLS LAST
                ) AS numero_version
            FROM {FLUJOS['clientes'][0]}
            WHERE customer_id IS NOT NULL   -- sin llave no hay identidad
        )
        SELECT
            TRY_CAST(customer_id AS BIGINT)       AS customer_id,
            customer_name,
            -- Normalización de nulos: NULLIF convierte el texto 'NULL' en NULL
            -- real y COALESCE lo cambia por 'DESCONOCIDO'. Dos pasos, un objetivo.
            COALESCE(NULLIF(unit,    'NULL'), 'DESCONOCIDO') AS unit,
            COALESCE(NULLIF(district, 'NULL'), 'DESCONOCIDO') AS district,
            COALESCE(NULLIF(city,     'NULL'), 'DESCONOCIDO') AS city,
            COALESCE(NULLIF(region,   'NULL'), 'DESCONOCIDO') AS region,
            state, postcode, street, `number`,
            TRY_CAST(lon AS DOUBLE)               AS lon,
            TRY_CAST(lat AS DOUBLE)               AS lat,
            ship_to_address,
            TRY_CAST(valid_from AS BIGINT)        AS valid_from,
            TRY_CAST(valid_to AS BIGINT)         AS valid_to,
            TRY_CAST(units_purchased AS BIGINT)  AS units_purchased,
            TRY_CAST(loyalty_segment AS BIGINT)   AS loyalty_segment,
            _source_file   -- trazabilidad: conservamos de qué archivo vino
        FROM versiones
        WHERE numero_version = 1
    """)
    filas = spark.sql(f"SELECT COUNT(*) FROM {FLUJOS['clientes'][1]}").first()[0]
    print(f"[OK] silver.clientes: {filas} filas (una por cliente).")


# ----------------------------------------------------------------------------
# SECCIÓN 3 — SILVER.VENTAS_ENRIQUECIDAS (dedup + cast + JOIN con clientes)
# ----------------------------------------------------------------------------
def construir_ventas():
    """Ventas deduplicadas y enriquecidas con el perfil del cliente.

    El JOIN (LEFT) con silver.clientes agrega estado, ciudad y segmento de
    lealtad a cada venta: es el enriquecimiento que luego permite responder en
    gold "¿cómo vendemos por estado / segmento?" sin volver a cruzar tablas.
    COALESCE(..., 'DESCONOCIDO') en los atributos del join cubre dos casos a
    la vez: cliente que no existe (join sin match) y cliente con el dato vacío.
    """
    spark.sql(f"""
        CREATE OR REPLACE TABLE {FLUJOS['ventas_enriquecidas'][1]} AS
        WITH deduplicadas AS (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY TRY_CAST(customer_id AS BIGINT),
                             product_name,
                             TRY_CAST(order_date AS DATE)
                    ORDER BY TRY_CAST(total_price AS DECIMAL(12,2)) DESC NULLS LAST
                ) AS numero_fila
            FROM {FLUJOS['ventas_enriquecidas'][0]}
            WHERE customer_id IS NOT NULL
        )
        SELECT
            TRY_CAST(v.customer_id AS BIGINT)      AS customer_id,
            v.product_name,
            TRY_CAST(v.order_date AS DATE)         AS order_date,
            v.product_category,
            TRY_CAST(v.total_price AS DECIMAL(12,2)) AS total_price,
            COALESCE(NULLIF(c.state, 'NULL'), 'DESCONOCIDO') AS estado,
            COALESCE(NULLIF(c.city,  'NULL'), 'DESCONOCIDO') AS ciudad,
            c.loyalty_segment                      AS nivel_lealtad,
            v._source_file
        FROM deduplicadas v
        LEFT JOIN {FLUJOS['clientes'][1]} c
            ON TRY_CAST(v.customer_id AS BIGINT) = c.customer_id
        WHERE v.numero_fila = 1
    """)
    fila = spark.sql(f"""
        SELECT COUNT(*) AS filas,
               SUM(CASE WHEN estado = 'DESCONOCIDO' THEN 1 ELSE 0 END) AS sin_cliente
        FROM {FLUJOS['ventas_enriquecidas'][1]}
    """).first()
    print(f"[OK] silver.ventas_enriquecidas: {fila['filas']} filas, "
          f"{fila['sin_cliente']} sin datos de cliente.")


# ----------------------------------------------------------------------------
# SECCIÓN 4 — SILVER.ORDENES_ENRIQUECIDAS (exclusión + dedup + JOIN)
# ----------------------------------------------------------------------------
def construir_ordenes():
    """Órdenes válidas: con fecha, una por order_number, con perfil del cliente.

    Orden de las reglas (importa para explicar la evidencia):
      1) EXCLUIR órdenes sin fecha válida (TRY_CAST nulo): una orden sin fecha
         no pertenece a ningún período; inventarle una fecha sería mentir al
         reporte. Se excluye y queda contada en el resumen ANTES vs DESPUÉS.
      2) DEDUPLICAR por order_number quedándonos con la versión más completa
         (mayor número de líneas): el reintento suele traer la versión mejor
         cargada.
      3) CONVERTIR el epoch (segundos UNIX) a TIMESTAMP legible con
         from_unixtime: '1564627663' -> '2019-08-01 03:07:43'.
      4) ENRIQUECER con estado y segmento del cliente (mismo LEFT JOIN).
    """
    spark.sql(f"""
        CREATE OR REPLACE TABLE {FLUJOS['ordenes_enriquecidas'][1]} AS
        WITH ordenes_validas AS (
            SELECT *
            FROM {FLUJOS['ordenes_enriquecidas'][0]}
            WHERE TRY_CAST(order_datetime AS BIGINT) IS NOT NULL  -- REGLA 1: fecha
              AND order_number IS NOT NULL                         -- REGLA 2: llave
        ),
        deduplicadas AS (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY TRY_CAST(order_number AS BIGINT)
                    ORDER BY TRY_CAST(number_of_line_items AS BIGINT) DESC NULLS LAST
                ) AS numero_fila
            FROM ordenes_validas
        )
        SELECT
            TRY_CAST(o.order_number AS BIGINT)    AS order_number,
            TRY_CAST(o.customer_id AS BIGINT)      AS customer_id,
            from_unixtime(TRY_CAST(o.order_datetime AS BIGINT)) AS fecha_hora_orden,
            TRY_CAST(o.number_of_line_items AS BIGINT) AS numero_lineas,
            COALESCE(NULLIF(c.state, 'NULL'), 'DESCONOCIDO') AS estado,
            c.loyalty_segment                      AS nivel_lealtad,
            o._source_file
        FROM deduplicadas o
        LEFT JOIN {FLUJOS['clientes'][1]} c
            ON TRY_CAST(o.customer_id AS BIGINT) = c.customer_id
        WHERE o.numero_fila = 1
    """)
    filas = spark.sql(f"SELECT COUNT(*) FROM {FLUJOS['ordenes_enriquecidas'][1]}").first()[0]
    print(f"[OK] silver.ordenes_enriquecidas: {filas} filas (con fecha y únicas).")


# ----------------------------------------------------------------------------
# SECCIÓN 5 — EJECUCIÓN Y RESUMEN COMPARATIVO ANTES vs DESPUÉS
# ----------------------------------------------------------------------------
# El orden de construcción importa: las ventas y las órdenes hacen JOIN con
# silver.clientes, así que primero se construye clientes.
antes = metricas_antes()
construir_clientes()
construir_ventas()
construir_ordenes()

# ----------------- Métricas DESPUÉS (fotografía del estado limpio) -------------
print("\n" + "=" * 78)
print("RESUMEN COMPARATIVO: ANTES (bronze crudo) vs DESPUÉS (silver limpia)")
print("=" * 78)

filas_resumen = []
for flujo, (origen, destino) in FLUJOS.items():
    filas_despues = spark.sql(f"SELECT COUNT(*) FROM {destino}").first()[0]
    m = antes[flujo]
    filas_resumen.append((
        flujo,                       # tabla silver
        m["filas"],                  # filas antes (bronze)
        filas_despues,              # filas después (silver)
        m["filas"] - filas_despues - m["nulos_excluidos"],  # duplicados eliminados
        m["nulos_excluidos"],        # filas excluidas por regla de negocio
        m["nulos_normalizados"],     # nulos convertidos en 'DESCONOCIDO'
    ))

resumen = spark.createDataFrame(
    filas_resumen,
    "tabla_silver STRING, filas_antes BIGINT, filas_despues BIGINT, "
    "duplicados_eliminados BIGINT, nulos_excluidos_por_regla BIGINT, "
    "nulos_normalizados BIGINT",
)
# La tabla de evidencia que se muestra en la presentación: cada número de la
# columna "duplicados_eliminados" y "nulos_excluidos" es rastreable a una
# REGLA escrita arriba, no a un criterio oculto.
resumen.show(truncate=False)

# ----------------- Muestras finales para defender la limpieza ---------------
print("\n--- Muestra silver.ventas_enriquecidas (ya casteada, única y enriquecida) ---")
spark.sql(f"""
    SELECT customer_id, product_name, order_date, total_price, estado,
           nivel_lealtad, _source_file
    FROM {FLUJOS['ventas_enriquecidas'][1]}
    LIMIT 5
""").show(truncate=30)

print("--- Muestra silver.ordenes_enriquecidas (epoch convertido a fecha legible) ---")
spark.sql(f"""
    SELECT order_number, customer_id, fecha_hora_orden, numero_lineas,
           estado, nivel_lealtad
    FROM {FLUJOS['ordenes_enriquecidas'][1]}
    LIMIT 5
""").show(truncate=30)
