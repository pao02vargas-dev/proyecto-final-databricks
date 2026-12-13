# ============================================================================
# PROYECTO FINAL — INGENIERÍA DE DATOS EN DATABRICKS
# Archivo : src/01_bronze.py
# Capa    : BRONZE — Columna vertebral V1 (ingesta incremental)
# Dataset : "Simulated Retail Customer Data" (Databricks Marketplace, esquema v01)
#
# ¿QUÉ HACE ESTE ARCHIVO? (guion de la presentación)
#   PASO 1  Crea la estructura del proyecto en Unity Catalog:
#           catálogo `retail_final` + esquemas (bronze, silver, gold, governance)
#           + un volumen propio de "landing" para recibir los lotes de datos.
#   PASO 2  Prepara 2 LOTES a partir de los CSV del Marketplace: cada CSV se
#           divide en dos mitades (cada mitad con su encabezado) para simular
#           dos llegadas de datos en momentos distintos, como en producción.
#   PASO 3  Define la ingesta INCREMENTAL con Auto Loader (cloudFiles):
#           - schemaLocation  -> guarda/evoluciona el esquema inferido.
#           - checkpointLocation -> registra qué archivos ya se procesaron
#             (garantía de "exactamente una vez" aunque el proceso se repita).
#           - columna _source_file -> trazabilidad: qué archivo trajo cada fila.
#   PASO 4  PRUEBA EN VIVO: Lote 1 -> ingesta -> conteo; Lote 2 -> re-ingesta
#           -> conteo por lote demostrando que CADA LOTE APARECE UNA SOLA VEZ.
#
# ¿POR QUÉ AUTO LOADER Y NO COPY INTO?
#   Auto Loader detecta solo los archivos NUEVOS gracias al checkpoint, escala
#   a millones de archivos y evoluciona el esquema automáticamente. COPY INTO
#   re-enumera todo el directorio en cada corrida y no evoluciona el esquema.
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F  # para _metadata.file_path y current_timestamp

# En un notebook de Databricks `spark` ya existe; en un script de Job también,
# pero esta guarda lo hace robusto si el archivo se ejecuta en otro contexto.
try:
    spark  # noqa: F821  (la variable ya existe en el entorno de Databricks)
except NameError:
    spark = SparkSession.builder.getOrCreate()

# ----------------------------------------------------------------------------
# SECCIÓN 0 — CONFIGURACIÓN GENERAL DEL PROYECTO
# ----------------------------------------------------------------------------
# Todas las rutas y nombres viven aquí: si mañana cambia el catálogo o el
# volumen, se modifica UNA sola constante y no cien líneas de código.
CATALOGO = "retail_final"
ESQUEMAS = {
    "bronze": f"{CATALOGO}.bronze",      # datos crudos tal como llegaron
    "silver": f"{CATALOGO}.silver",      # datos limpios y enriquecidos
    "gold": f"{CATALOGO}.gold",          # métricas listas para negocio
    "governance": f"{CATALOGO}.governance",  # gobernanza: mapeos y funciones
}

# Volumen de landing PROPIO del proyecto (aquí copiamos los lotes desde el
# dataset del Marketplace, porque sobre ese volumen no podemos escribir).
VOLUMEN_LANDING = f"/Volumes/{CATALOGO}/bronze/landing"

# Volumen de origen del Marketplace (SOLO LECTURA: es el dataset instalado).
VOLUMEN_MARKETPLACE = (
    "/Volumes/databricks_simulated_retail_customer_data/v01/source_files"
)

# Tablas del dataset del Marketplace que vamos a ingerir. Mantenemos los
# nombres ORIGINALES en bronze para que la trazabilidad hacia la fuente sea
# directa (quien vea bronze.sales_orders sabe exactamente de dónde salió).
TABLAS = ["customers", "sales", "sales_orders"]

# Modo de ejecución:
#   True  -> ejecuta la DEMOSTRACIÓN completa con los 2 lotes (presentación).
#   False -> solo ingiere archivos nuevos pendientes en datos/ (modo Job diario:
#            en producción los archivos caen solos al landing; aquí ya están).
EJECUTAR_PRUEBA_DEMO = True


# ----------------------------------------------------------------------------
# SECCIÓN 1 — CREAR LA ESTRUCTURA EN UNITY CATALOG
# ----------------------------------------------------------------------------
def crear_estructura():
    """Crea catálogo, esquemas y volumen de landing si no existen.

    Se usa IF NOT EXISTS en todo: la función es IDEMPOTENTE, se puede correr
    mil veces sin romper nada (clave cuando el Job diario la re-ejecuta).
    """
    # El catálogo es la frontera principal de gobierno: agrupa todo el proyecto.
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")

    # Un esquema por capa del patrón medallion + uno para gobernanza.
    for esquema in ESQUEMAS.values():
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {esquema}")

    # El volumen de landing es la "zona de recepción": aquí caen los CSV.
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {ESQUEMAS['bronze']}.landing")

    print(f"[OK] Estructura lista: catálogo '{CATALOGO}', esquemas "
          f"{list(ESQUEMAS.values())} y volumen 'landing'.")


# ----------------------------------------------------------------------------
# SECCIÓN 2 — PREPARAR LOS LOTES (simulan llegadas de datos en 2 momentos)
# ----------------------------------------------------------------------------
def preparar_lotes():
    """Divide cada CSV del Marketplace en 2 mitades (lote_1 y lote_2).

    Cada mitad conserva la fila de encabezado, porque Auto Loader leerá cada
    archivo de forma independiente (un CSV sin encabezado perdería columnas).

    ¿Por qué no copiar el CSV completo dos veces? Porque el objetivo es
    demostrar INCREMENTALIDAD: primero llega la mitad de los datos, se ingiere,
    y DESPUÉS llega el resto. Es el mismo patrón de un sistema real donde los
    archivos van llegando durante el día.
    """
    import os

    for tabla in TABLAS:
        ruta_origen = f"{VOLUMEN_MARKETPLACE}/{tabla}.csv"
        with open(ruta_origen, "r", encoding="utf-8") as archivo:
            lineas = archivo.read().splitlines()

        encabezado, cuerpo = lineas[0], lineas[1:]
        mitad = len(cuerpo) // 2

        for lote, filas in (("lote_1", cuerpo[:mitad]), ("lote_2", cuerpo[mitad:])):
            carpeta_destino = f"{VOLUMEN_LANDING}/lotes/{lote}"
            os.makedirs(carpeta_destino, exist_ok=True)
            with open(f"{carpeta_destino}/{tabla}.csv", "w", encoding="utf-8") as salida:
                salida.write("\n".join([encabezado] + filas) + "\n")

        print(f"[OK] {tabla}: {len(cuerpo)} filas divididas -> "
              f"lote_1={mitad} filas, lote_2={len(cuerpo) - mitad} filas.")


def cargar_lote(numero_lote):
    """Copia un lote a la carpeta 'datos/' que vigila Auto Loader.

    'lotes/' es el almacén de lotes preparados; 'datos/' es la carpeta viva
    que Auto Loader lee. Copiar con el nombre 'lote_<n>_<tabla>.csv' deja en
    el propio nombre del archivo la evidencia del lote de origen (además de
    la columna _source_file que registra la ruta completa).
    """
    import os
    import shutil

    for tabla in TABLAS:
        destino = f"{VOLUMEN_LANDING}/datos/{tabla}"
        os.makedirs(destino, exist_ok=True)
        shutil.copy(
            f"{VOLUMEN_LANDING}/lotes/lote_{numero_lote}/{tabla}.csv",
            f"{destino}/lote_{numero_lote}_{tabla}.csv",
        )

    print(f"[OK] Lote {numero_lote} copiado a 'datos/'. Auto Loader ya puede verlo.")


# ----------------------------------------------------------------------------
# SECCIÓN 3 — INGESTA INCREMENTAL CON AUTO LOADER
# ----------------------------------------------------------------------------
def ejecutar_ingesta():
    """Ingiere SOLO los archivos nuevos de 'datos/' hacia las tablas bronze.

    Decisiones técnicas dentro de esta función (por qué cada opción existe):

    * format "cloudFiles"   -> es el motor de Auto Loader.
    * cloudFiles.format=csv  -> los lotes del Marketplace son CSV.
    * header=true            -> primera fila del CSV con nombres de columna.
    * escape='"'             -> CRÍTICO en este dataset: los CSV traen comillas
      DOBLADAS ("") dentro de campos citados (p. ej. el JSON de clicked_items).
      Sin esta opción el parser desalinea columnas y fechas/montos terminan en
      la columna equivocada. Se detectó probando el dato real: con escape,
      0 valores no casteables en las 3 tablas.
    * cloudFiles.schemaLocation -> guarda el esquema inferido de la PRIMERA
      corrida y lo EVOLUCIONA en corridas futuras (columnas nuevas sin romper
      la tabla histórica). Sin esto, cada corrida re-inferiría desde cero.
    * _metadata.file_path   -> ruta del archivo de origen de cada fila. La
      guardamos como _source_file: trazabilidad total fila -> archivo -> lote.
    * _ingested_at           -> hora exacta de ingesta (auditoría temporal).
    * checkpointLocation     -> carpeta donde Auto Loader anota qué archivos ya
      procesó. ES LA PIEZA CLAVE: gracias al checkpoint, re-ejecutar esta
      función NO duplica datos (procesa únicamente lo nuevo).
    * trigger(availableNow=True) -> procesa todo lo pendiente y TERMINA
      (no deja un stream corriendo para siempre; ideal para un Job por lotes).
    * awaitTermination()     -> bloquea hasta que el lote se comprometa en
      Delta; sin esto, la consulta siguiente podría no ver los datos aún.

    ¿Por qué NO casteamos tipos aquí? Porque bronze es la CAPA CRUDA: su rol
    es preservar el dato EXACTAMENTE como llegó (la inferencia de Auto Loader
    sobre CSV deja texto y columnas rescatadas como _rescued_data). El cast y
    la limpieza son responsabilidad de silver (02_silver.py). Así, si un día
    cambia el criterio de limpieza, bronze NO se re-ingesta: se re-procesa.
    """
    for tabla in TABLAS:
        ruta_datos = f"{VOLUMEN_LANDING}/datos/{tabla}"

        lector = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.schemaLocation", f"{VOLUMEN_LANDING}/esquemas/{tabla}")
            .option("header", "true")
            .option("escape", '"')  # comillas dobladas ("") dentro de campos citados
            .load(ruta_datos)
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp())
        )

        consulta = (
            lector.writeStream.format("delta")
            .option("checkpointLocation", f"{VOLUMEN_LANDING}/checkpoints/{tabla}")
            .trigger(availableNow=True)
            .toTable(f"{ESQUEMAS['bronze']}.{tabla}")
        )
        consulta.awaitTermination()

        filas = spark.sql(f"SELECT COUNT(*) FROM {ESQUEMAS['bronze']}.{tabla}").first()[0]
        print(f"[OK] {tabla}: ingesta incremental terminada. Total en bronze: {filas}.")


# ----------------------------------------------------------------------------
# SECCIÓN 4 — PRUEBA EN VIVO DE INCREMENTALIDAD (evidencia para la demo)
# ----------------------------------------------------------------------------
if EJECUTAR_PRUEBA_DEMO:
    # Cada print es un "guión" de lo que va a verse en pantalla durante la
    # presentación: se explica un paso, se ejecuta y se verifica el resultado.
    print("=" * 78)
    print("PASO 1: Creando estructura (catálogo, esquemas, volumen de landing)")
    print("=" * 78)
    crear_estructura()

    print("=" * 78)
    print("PASO 2: Preparando los lotes (cada CSV se divide en dos mitades)")
    print("=" * 78)
    preparar_lotes()

    # ------------------- Primera llegada de datos: LOTE 1 --------------------
    print("=" * 78)
    print("PASO 3: Cargando el LOTE 1 al landing y ejecutando la ingesta")
    print("=" * 78)
    cargar_lote(1)
    ejecutar_ingesta()

    print("\n--- Conteo en bronze tras el LOTE 1 (solo debe existir lote_1) ---")
    for tabla in TABLAS:
        spark.sql(f"""
            SELECT '{tabla}' AS tabla,
                   regexp_extract(_source_file, '(lote_[0-9]+)', 1) AS lote,
                   COUNT(*) AS filas
            FROM {ESQUEMAS['bronze']}.{tabla}
            GROUP BY lote
            ORDER BY lote
        """).show()

    # ------------------- Segunda llegada de datos: LOTE 2 -------------------
    print("=" * 78)
    print("PASO 4: Cargando el LOTE 2 y RE-EJECUTANDO la misma ingesta")
    print("=" * 78)
    cargar_lote(2)
    ejecutar_ingesta()

    # EVIDENCIA FINAL: conteo por lote en las 3 tablas. La consulta agrupa por
    # la columna _source_file extrayendo 'lote_N' de la ruta del archivo.
    # Si la ingesta fuera correcta: cada lote aparece EXACTAMENTE UNA VEZ y la
    # suma de filas de ambos lotes es igual al total del CSV original.
    # Si el checkpoint no funcionara, veríamos los lotes repetidos -> bug.
    print("\n--- EVIDENCIA FINAL: cada lote aparece UNA SOLA VEZ (por tabla) ---")
    consulta_evidencia = " UNION ALL ".join(
        f"""
            SELECT '{tabla}' AS tabla,
                   regexp_extract(_source_file, '(lote_[0-9]+)', 1) AS lote,
                   COUNT(*) AS filas
            FROM {ESQUEMAS['bronze']}.{tabla}
            GROUP BY tabla, lote
        """
        for tabla in TABLAS
    )
    spark.sql(consulta_evidencia + " ORDER BY tabla, lote").show(20, truncate=False)
else:
    # Modo Job diario: sin lotes de prueba, solo procesa lo pendiente.
    crear_estructura()
    ejecutar_ingesta()


# ----------------------------------------------------------------------------
# UTILIDAD EXTRA (no se ejecuta sola) — reiniciar la demostración
# ----------------------------------------------------------------------------
# Para repetir la demo desde cero en la presentación, llamar manualmente a
# esta función desde un notebook/celda: borra los datos de prueba, los
# checkpoints y las tablas bronze, dejando el landing limpio. Sin esto, la
# segunda corrida de la demo vería los archivos ya procesados y no haría
# nada (que también es una prueba válida de idempotencia).
def reiniciar_demostracion():
    """Limpia landing/datos, checkpoints y esquemas para re-demostración.

    NO borra los lotes preparados en landing/lotes (solo se generan una vez).
    ADVERTENCIA: elimina datos de las tablas bronze. Usar solo en desarrollo.
    """
    import shutil

    for carpeta in ("datos", "checkpoints", "esquemas"):
        shutil.rmtree(f"{VOLUMEN_LANDING}/{carpeta}", ignore_errors=True)
    for tabla in TABLAS:
        spark.sql(f"DROP TABLE IF EXISTS {ESQUEMAS['bronze']}.{tabla}")
    print("[OK] Landing y tablas bronze reiniciados. Listo para re-demostración.")
