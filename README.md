# Proyecto Final — Retail Medallion en Databricks

Pipeline de datos de extremo a extremo sobre el dataset **"Simulated Retail Customer Data"** (Databricks Marketplace, esquema `v01`), construido con el patrón medallion (Bronze → Silver → Gold) sobre Unity Catalog, con orquestación por Lakeflow Job, gobernanza de datos y observabilidad con system tables.

**Pregunta de negocio que responde:** *¿Cuál es el total de ventas, el número de ventas y el ticket promedio por estado del cliente y nivel de lealtad?*

> 📐 Este README lo trae todo: **qué es cada archivo, cómo ejecutarlo, cómo presentar la demo y el porqué de cada decisión de diseño** (resumen ejecutivo y detalle capa por capa).

---

## Arquitectura del pipeline (de la ingesta a gold)

```mermaid
flowchart TD
    MKT["Marketplace · databricks_simulated_retail_customer_data<br/>v01/source_files · CSV · solo lectura"]
    LND["Volumen · retail_final.bronze.landing<br/>lotes/ · datos/ · checkpoints/ · esquemas/"]
    BR["Bronze · customers · sales · sales_orders<br/>crudo tal cual llegó + _source_file · _ingested_at"]
    SV["Silver · clientes · ventas_enriquecidas · ordenes_enriquecidas<br/>TRY_CAST · NULLIF · dedup por llave de negocio · LEFT JOIN con clientes"]
    GD["Gold · ventas_por_estado_segmento<br/>SUM · COUNT · AVG · COUNT DISTINCT + constraints"]
    APP["Consumo · app retail-gold-app (consulta en vivo) + presentación"]

    MKT -->|"copia por lotes"| LND
    LND -->|"Auto Loader: incremental + checkpoint (exactamente una vez)"| BR
    BR -->|"02_silver.py · limpieza y enriquecimiento"| SV
    SV -->|"03_gold.py · agregación + reglas de calidad"| GD
    GD -->|"SELECT con mínimo privilegio"| APP
```

Alrededor del flujo:

* **Orquestación (C2):** un Lakeflow Job ejecuta 01 → 02 → 03 diariamente a las 6:00 a. m. (TZ Costa Rica), con reintentos; la dependencia lineal hace el orden imposible de romper.
* **Gobernanza (C3):** `governance` aplica un Row Filter sobre la tabla gold y Column Masks sobre la PII de silver — la seguridad viaja con las tablas, no con las consultas.
* **Observabilidad (C5):** system tables registran auditoría, linaje bronze→silver→gold y la salud de cada corrida; `bronze.sales_orders` usa Liquid Clustering por `customer_id`.

**Decisiones de arquitectura:**

* **Un catálogo propio (`retail_final`)**: todo el proyecto vive dentro de una sola frontera de gobierno. Conceder o revocar acceso al proyecto es una operación sobre el catálogo, no sobre veinte tablas.
* **Un esquema por capa + uno de gobernanza** (`bronze`, `silver`, `gold`, `governance`): la separación por capa permite dar permisos por esquema (mínimo privilegio natural) y hace obvio dónde vive cada tabla.
* **Volumen de landing propio (`retail_final.bronze.landing`)**: el volumen del Marketplace es de solo lectura; el proyecto copia los CSV a su propia zona de recepción, donde Auto Loader los vigila.
* **Nombres originales en bronze** (`customers`, `sales`, `sales_orders`): quien ve `bronze.sales_orders` sabe exactamente de qué archivo salió; en silver se renombran a español porque son activos nuevos (limpios y enriquecidos).

**Vista visual del pipeline:**

![Arquitectura de Datos Retail · Databricks Lakehouse Pipeline](img/arquitectura_retail.jpg)

---

## Componentes del proyecto y temas opcionales

**Componentes implementados** (la columna vertebral y todos los componentes):

| Componente | Dónde vive | En una línea |
| --- | --- | --- |
| **V1** · Bronze incremental | `src/01_bronze.py` | Auto Loader con checkpoint: cada archivo se procesa exactamente una vez |
| **V2** · Silver limpia | `src/02_silver.py` | TRY_CAST, deduplicación por llave de negocio y joins de enriquecimiento |
| **C1** · Gold y calidad | `src/03_gold.py` | Métricas del negocio + constraints que Delta hace cumplir siempre |
| **C2** · Orquestación | UI del Lakeflow Job | Tareas 01→02→03, reintentos y disparador diario 6:00 a. m. (TZ Costa Rica) |
| **C3** · Gobernanza | `src/04_gobernanza.py` | Grants de mínimo privilegio, Row Filter, Column Mask y TAGS |
| **C4** · CI/CD | Git: development → PR → main | Solo código revisado llega a main; el Job lee de la rama main |
| **C5** · Observabilidad | `src/05_observabilidad.py` | System tables (audit · linaje · corridas) + Liquid Clustering + OPTIMIZE |

**Temas opcionales: NINGUNO elegido** (regla del proyecto, sin excepciones). Ningún componente fue reemplazado por un opcional: cada necesidad que un opcional habría cubierto queda resuelta con los componentes base:

| Opcional contemplado | No elegido porque… | Lo cubre |
| --- | --- | --- |
| Vista materializada | añadiría una programación de refresco que la dependencia silver→gold del Job ya garantiza | tabla gold (C1) |
| Expectativas de un pipeline declarativo | el proyecto no usa pipelines declarativos | TRY_CAST + reglas de negocio (V2) y constraints Delta (C1) |
| Job como código (YAML / bundles) | regla del proyecto: orquestación en la interfaz | Job configurado en la UI, documentado paso a paso en la sección «C2 — Orquestación» más abajo |
| Streaming continuo | la ingesta es por lotes, no un stream eterno | `trigger(availableNow=True)` + checkpoint (V1) |

---

## Estructura del repositorio

```
retail_final/
├── README.md                  # Este archivo: qué es, cómo ejecutarlo y el porqué de cada decisión
└── src/
    ├── 01_bronze.py           # V1: ingesta incremental con Auto Loader + prueba de 2 lotes
    ├── 02_silver.py           # V2: limpieza, cast, dedup, joins y resumen ANTES vs DESPUÉS
    ├── 03_gold.py             # C1: métricas de negocio + reglas de calidad (constraints)
    ├── 04_gobernanza.py       # C3: permisos, Row Filter, Column Mask y TAGS
    └── 05_observabilidad.py   # C5: system tables + Liquid Clustering + OPTIMIZE
```

 La orquestación (C2) se configura en la interfaz del Lakeflow Job y el flujo Git (C4) se documenta en la sección «Decisiones de diseño — detalle capa por capa» de este README.

## Objetos que crea el proyecto (Unity Catalog)

* **Catálogo:** `retail_final`
* **Esquemas:** `retail_final.bronze`, `retail_final.silver`, `retail_final.gold`, `retail_final.governance`
* **Volumen:** `retail_final.bronze.landing` (recepción de lotes: `lotes/`, `datos/`, `checkpoints/`, `esquemas/`)
* **Tablas bronze:** `customers`, `sales`, `sales_orders` (crudas, con `_source_file` y `_ingested_at`)
* **Tablas silver:** `clientes`, `ventas_enriquecidas`, `ordenes_enriquecidas`
* **Tabla gold:** `ventas_por_estado_segmento` (con constraints NOT NULL y CHECK)
* **Gobernanza:** `governance.mapa_acceso_estado` + funciones `filtro_acceso_por_estado` y `enmascarar_pii`

## Prerrequisitos

1. Tener instalado el dataset del Marketplace: **Marketplace → Simulated Retail Customer Data → Get data** (crea el catálogo `databricks_simulated_retail_customer_data`).
2. Permisos para crear catálogos y esquemas en Unity Catalog (el usuario dueño del proyecto).
3. Opcional (solo para la parte de permisos): que un admin del workspace cree los grupos `analistas_retail` y `retail_admins` (Admin Console → Identity & access → Groups). Si no existen, los GRANT quedan pendientes y el resto continúa.

## Orden de ejecución

| Paso | Archivo | Qué hace | Se ejecuta… |
| --- | --- | --- | --- |
| 1 | `src/01_bronze.py` | Crea estructura + prepara lotes + ingiere con Auto Loader y corre la prueba de los 2 lotes | En la presentación (con `EJECUTAR_PRUEBA_DEMO = True`) |
| 2 | `src/02_silver.py` | Limpia, castea, deduplica, enriquece y muestra ANTES vs DESPUÉS | Tras el paso 1 (y en el Job diario) |
| 3 | `src/03_gold.py` | Construye la tabla gold + aplica constraints + prueba las filas malas | Tras el paso 2 (y en el Job diario) |
| 4 | `src/04_gobernanza.py` | Permisos, Row Filter, Column Mask y TAGS | Tras desplegar (re-ejecutar tras cada re-despliegue: los `CREATE OR REPLACE` reinician filtros) |
| 5 | `src/05_observabilidad.py` | Audit + linaje + corridas del Job + Liquid Clustering + OPTIMIZE | Cuando se quiera revisar la salud/optimización |

**Para repetir la demo desde cero:** en un notebook, importar y llamar `reiniciar_demostracion()` de `01_bronze.py` (limpia lotes cargados, checkpoints, esquemas y tablas bronze).

**Sobre la bandera `EJECUTAR_PRUEBA_DEMO`:** puede quedarse en `True` incluso con el Job programado. Verificado en las corridas reales: re-ejecutar la tarea re-copia los lotes con nueva fecha de modificación, pero el checkpoint de Auto Loader registra los archivos por RUTA, así que NO los re-ingiere (bronze se mantuvo en 4,074 filas tras dos corridas del Job). Para producción se recomienda `False` por eficiencia: la tarea diaria solo procesa lo pendiente (detallado en la sección «C2 — Orquestación»).

## Cómo ejecutar los archivos

* **Desde un notebook:** `%run /Workspace/Users/pao02.vargas@gmail.com/retail_final/src/01_bronze.py` (idéntico para los demás), o abrir cada archivo y usar Run all.
* **Como Job (C2):** tareas tipo *Python script* apuntando a cada archivo, con dependencias 01 → 02 → 03, reintentos y disparador diario. Configuración exacta en la sección «C2 — Orquestación» más abajo.

---

## Evidencia en imágenes (capturas de las corridas reales)

> En los notebooks, la evidencia es la salida de una celda; las capturas de pantalla viven aquí, en el README. Cada imagen proviene de una corrida real del proyecto (diciembre 2026) y sigue el orden del guion de presentación.

### V1 — Ingesta incremental (Auto Loader)

![Evidencia V1: cada lote aparece exactamente una vez](img/evidencia_01_ingesta_incremental.png)

*Notebook `01_bronze.py`, PASO 4: `sales_orders` con 2,037 + 2,037 = 4,074 filas — cada lote aparece exactamente una vez. Es la garantía del checkpoint de Auto Loader.*

### V2 — Limpieza en silver

![Evidencia V2: antes vs después de la limpieza](img/evidencia_02_limpieza_silver.png)

*Notebook `02_silver.py`: clientes 28,813 → 28,670 · ventas 360 → 300 · órdenes 4,074 → 3,955. Cada número es rastreable a una regla escrita en el código.*

### C1 — Calidad: la fila rechazada

![Evidencia C1: Delta rechaza la fila con total negativo](img/evidencia_03_fila_rechazada.png)

*Notebook `03_gold.py`: el motor rechaza el INSERT con `DELTA_VIOLATE_CONSTRAINT_WITH_VALUES` y la verificación muestra que la tabla quedó intacta.*

### C2 — El Job y sus corridas

![Evidencia C2: historial de corridas del Job](img/evidencia_04_job_runs.png)

*UI del Lakeflow Job: la corrida #1 con fallo en `03_gold`, reintento automático y reparación (ERROR → SUCCEEDED), y la corrida #2 SUCCEEDED.*

### C3 — Row Filter: la tabla se defiende sola

![Evidencia C3: Row Filter](img/evidencia_05_row_filter.png)

*Notebook `04_gobernanza.py`: un SELECT sin ningún WHERE devuelve solo los estados permitidos (6 filas de 20 grupos).*

### C3 — PII enmascarado

![Evidencia C3: column mask sobre el PII](img/evidencia_06_pii_enmascarado.png)

*`***ENMASCARADO***` en `customer_name`, `postcode` y `ship_to_address` para quien no pertenece al grupo administrador.*

### C3 — Grants y tags

![Evidencia C3: grants y tags](img/evidencia_07_gobernanza_tags_grants.png)

*`SHOW GRANTS` (grupo `analistas_retail` + service principal de la app) y los tags de gobernanza registrados en `information_schema`.*

### C5 — Observabilidad

![Evidencia C5: linaje y corridas del Job](img/evidencia_08_observabilidad.png)

*Notebook `05_observabilidad.py`: linaje bronze → silver → gold (`system.access.table_lineage`) y las corridas del Job (`system.lakeflow.job_run_timeline`).*

### C5 — Liquid Clustering

![Evidencia C5: clustering y historia de la tabla](img/evidencia_09_clustering.png)

*`clusteringColumns = [customer_id]` (DESCRIBE DETAIL) y la historia de versiones de la tabla (DESCRIBE HISTORY: CREATE → STREAMING UPDATE × 2 → CLUSTER BY → OPTIMIZE × 2 → LIQUID TAGGING).*

### Consumo — la app en vivo

![Evidencia app: panel sobre gold](img/evidencia_10_app.png)

*`retail-gold-app` consultando gold con su propio service principal: 6 grupos, estados CA y NY, $325,761 — el Row Filter también aplica a la app.*

---

## Decisiones de diseño (resumen ejecutivo)

El detalle completo, capa por capa, está más abajo en «Decisiones de diseño — detalle capa por capa»; esta tabla es la vista rápida:

| Decisión | Por qué |
| --- | --- |
| Un catálogo propio (`retail_final`) | una sola frontera de gobierno: dar o quitar acceso al proyecto es una operación sobre el catálogo |
| Volumen de landing propio | el del Marketplace es de solo lectura; Auto Loader necesita una zona propia donde vigilar archivos |
| Auto Loader (no COPY INTO) | procesa solo archivos nuevos (checkpoint), escala y evoluciona el esquema |
| `escape='"'` en la lectura CSV | hallazgo crítico: sin ella, 3,266 de 4,074 órdenes quedan con las columnas desalineadas |
| Bronze crudo, sin cast de tipos | la limpieza es responsabilidad de silver: si cambia el criterio, no se re-ingiere |
| TRY_CAST + NULLIF + COALESCE | el pipeline no se cae con datos sucios: decide qué hacer con ellos |
| Tabla gold (no vista ni MV) | se materializa una vez por corrida, es auditable en su historia Delta y soporta constraints |
| Constraints (no validaciones en código) | el motor los hace cumplir SIEMPRE, no solo cuando corre el código de alguien |
| Job en la interfaz, sin YAML | repositorio minimalista; la configuración queda documentada y es recreable en minutos |
| Mapa de acceso como tabla | gobernanza como dato: cambiar quién ve qué es un INSERT, no un despliegue |
| Liquid Clustering (no particiones) | sin carpetas desbalanceadas; ordena por la clave de join (`customer_id`) y permite cambiar la clave sin reescribir |

---



## Decisiones de diseño — detalle capa por capa

### V1 — Bronze incremental (`src/01_bronze.py`)

| Decisión | Por qué (defensa) |
| --- | --- |
| **Auto Loader (cloudFiles) en vez de COPY INTO** | Auto Loader procesa solo archivos NUEVOS (checkpoint), escala a millones de archivos y evoluciona el esquema. COPY INTO re-enumera todo el directorio en cada corrida y no evoluciona el esquema. |
| **`checkpointLocation` en el volumen de landing** | Es la garantía de «exactamente una vez»: re-ejecutar la ingesta no duplica datos. Es la pieza que la prueba de los 2 lotes demuestra en vivo. |
| **`cloudFiles.schemaLocation`** | Guarda el esquema inferido en la primera corrida y lo EVOLUCIONA después (columnas nuevas no rompen la tabla). |
| **Columna `_source_file` (vía `_metadata.file_path`)** | Trazabilidad fila → archivo → lote: permite auditar qué archivo trajo cada fila y es la base de la prueba de incrementalidad. |
| **`trigger(availableNow=True)` + `awaitTermination()`** | Procesa lo pendiente y TERMINA (Job por lotes, no un stream eterno). Sin `awaitTermination()`, la consulta siguiente puede no ver los datos (hallazgo real de las pruebas). |
| **`escape='"'` en la lectura** | **Hallazgo crítico del dataset:** los CSV traen comillas dobladas (`""`) dentro de campos citados (JSON de `clicked_items`). Sin esta opción el parser desalinea columnas y 3,266 de 4,074 fechas de `sales_orders` caen en la columna equivocada. Con ella: 0 valores no casteables en las 3 tablas. |
| **Bronze crudo, SIN cast de tipos** | Bronze preserva el dato exactamente como llegó; la limpieza es responsabilidad de silver. Si cambia el criterio de limpieza, bronze no se re-ingiere: se re-procesa. |
| **Lotes = mitades del CSV** (lote_1, lote_2) | Simula dos llegadas de datos en momentos distintos para demostrar incrementalidad sin inventar datos. |
| **`EJECUTAR_PRUEBA_DEMO` como bandera** | `True` para la presentación (corre la prueba de lotes); `False` para el Job programado (solo ingiere archivos nuevos pendientes). Evita que el Job diario re-cargue los lotes de prueba. |

**Evidencia esperada de la prueba de lotes** (por tabla): cada `lote_N` aparece EXACTAMENTE una vez y la suma de ambos lotes es igual al total del CSV original.

### V2 — Silver limpia (`src/02_silver.py`)

| Decisión | Por qué (defensa) |
| --- | --- |
| **`TRY_CAST` y no `CAST`** | El CSV usa el TEXTO literal `'NULL'` en campos vacíos (p. ej. `valid_to`); `CAST` estricto tumba la corrida. `TRY_CAST` convierte lo malformado en NULL y la REGLA DE NEGOCIO decide qué hacer: resiliencia ante datos sucios. |
| **`NULLIF(col,'NULL')` + `COALESCE(...,'DESCONOCIDO')`** | El texto `'NULL'` no es nulo para SQL (es un string de 4 letras): hay que convertirlo primero en NULL real y luego normalizarlo. Sin esto, el reporting mostraría «NULL» como si fuera un valor. |
| **Dedup de `customers` por `customer_id` (versión más reciente por `valid_from`)** | La tabla trae HISTORIAL de versiones (SCD). En silver debe existir UNA fila por cliente: la foto vigente. |
| **Dedup de `sales` por `(customer_id, product_name, order_date)` con mayor `total_price`** | Es la llave de negocio real de una venta sin order_number; ante reintentos, la versión con mayor monto es la completa. |
| **Dedup de `sales_orders` por `order_number` con más líneas** | La versión más completa de la orden (reintentos suelen traer la mejor). |
| **Excluir órdenes sin fecha (`order_datetime` nulo)** | Una orden sin fecha no puede atribuirse a ningún período: inventarle una sería mentir al reporte. Se excluye y queda CONTADA en el resumen (transparencia). |
| **JOIN (LEFT) con `silver.clientes`** | Enriquece ventas y órdenes con estado y segmento del cliente: el análisis por estado/segmento se hace una vez aquí, no en cada consulta. |
| **Resumen ANTES vs DESPUÉS** | La evidencia de la limpieza es comparativa y cada número es rastreable a una regla escrita en el código. |

**Números reales del dataset (para la defensa):**

| Tabla | Bronze (antes) | Silver (después) | Duplicados eliminados | Excluidos por regla |
| --- | --- | --- | --- | --- |
| clientes | 28,813 | 28,670 | 143 | 0 |
| ventas_enriquecidas | 360 | 300 | 60 | 0 |
| ordenes_enriquecidas | 4,074 | 3,955 | 74 | 45 (sin fecha) |

### C1 — Gold y calidad de datos (`src/03_gold.py`)

* **Pregunta de negocio:** ¿total de ventas, número de ventas y ticket promedio por estado del cliente y nivel de lealtad?
* **Tabla (no vista materializada):** se materializa una vez por corrida del Job, es auditable en su historia Delta y soporta constraints. Una vista recalcularía en cada consulta y una vista materializada añadiría una programación de refresco que la dependencia silver → gold del Job ya garantiza.
* **Agregaciones derivadas de la pregunta:** total = SUM, número = COUNT, ticket promedio = AVG, clientes únicos = COUNT(DISTINCT) para no inflar la métrica con clientes que compran varias veces.
* **Reglas de calidad que Databricks HACE CUMPLIR (no validaciones en código):**
  * `estado NOT NULL` — sin dimensión no hay dónde ubicar la métrica.
  * `total_ventas NOT NULL` — el monto agregado nunca puede faltar.
  * `CHECK (total_ventas >= 0)` — un monto negativo es imposible en ventas.
  * `CHECK (ticket_promedio >= 0)` — el promedio tampoco puede ser negativo.
* **Prueba controlada con try/except:** intenta insertar una fila con monto negativo y otra con estado nulo, captura el ERROR LITERAL de Delta (p. ej. `DELTA_VIOLATE_CONSTRAINT_WITH_VALUES`) y verifica que la tabla quedó intacta. El try/except es para que la PRUEBA no detenga el notebook, no para ocultar el error.
* **Limitación de plataforma descubierta en la práctica:** Delta NO permite mantener CHECK constraints y un Row Filter en la MISMA tabla (`ROW_LEVEL_SECURITY_CHECK_CONSTRAINT_UNSUPPORTED`, verificado en ambos órdenes). Decisión: la tabla gold NACE con sus constraints en `03_gold.py` — donde queda capturada la evidencia de la fila rechazada — y `04_gobernanza.py` retira los CHECK al activar la seguridad de fila (las reglas NOT NULL sí coexisten con el filtro y permanecen). Cada script tolera ambos estados con try/except explicativos, de modo que el pipeline completo puede coexistir.

### C2 — Orquestación con Lakeflow Job (configurado en la interfaz)

> **Sobre `EJECUTAR_PRUEBA_DEMO` en el Job:** verificado en las corridas reales. Con `True`, la tarea re-copia los lotes de prueba, pero el checkpoint de Auto Loader registra los archivos por RUTA: un archivo re-copiado en la misma ruta NO se re-ingiere (bronze se mantuvo en 4,074 filas tras dos corridas del Job con la bandera en `True`). La recomendación de `False` para producción es de eficiencia (la tarea diaria solo procesa lo pendiente), no de corrección.

**Creación del Job** (interfaz de Databricks, sin YAML):

1. Menú lateral **Jobs & Pipelines** → botón **+ Create Job** (o **Create with AI**).
2. **Nombre:** `Retail Final — Pipeline Medallion`.
3. **Tareas** (se agregan con **+ Add task**, una por archivo, tipo **Python script**, fuente **Workspace**):

| # | Nombre de tarea | Path (Workspace) | Depende de | Reintentos |
| --- | --- | --- | --- | --- |
| 1 | `01_bronze` | `/Workspace/Users/pao02.vargas@gmail.com/retail_final/src/01_bronze.py` | — | 2 |
| 2 | `02_silver` | `.../retail_final/src/02_silver.py` | 01_bronze | 1 |
| 3 | `03_gold` | `.../retail_final/src/03_gold.py` | 02_silver | 1 |

4. **Cómputo:** Serverless (sin clúster que administrar; se paga por lo que se usa).
5. **Disparador (Schedule):** en el Job → **Triggers** → **Add trigger** → tipo **Scheduled**:
   * **Cron:** `0 6 * * *` (diario a las 6:00 a. m.).
   * **Zona horaria:** `America/Costa_Rica` (el negocio es local: el reporte debe estar listo antes del inicio del día).
6. **Notificaciones de falla:** Job → **Notifications** → email del propietario, activar **on failure**. Es el aviso pasivo de que algo requiere revisión (complementa la consulta de corridas fallidas de C5).

**Por qué esta forma:**

* **Dependencias lineales bronze → silver → gold:** no se puede limpiar lo que no se ha ingerido ni agregar lo que no se ha limpiado. La dependencia hace que el orden sea imposible de romper por configuración.
* **Reintentos:** la tarea de ingesta (bronze) es la más expuesta a lo externo (archivos a medio copiar, almacenamiento transitorio), por eso tiene más reintentos (2). Gracias al checkpoint de Auto Loader, reintentar es SEGURO: no duplica datos.
* **¿Por qué 04_gobernanza y 05_observabilidad NO van en el Job diario?** Gobernanza es un cambio de CONFIGURACIÓN (se ejecuta al desplegar o cuando cambian permisos/máscaras: es idempotente, se re-ejecuta a mano tras cada re-despliegue) y observabilidad es una CONSULTA de diagnóstico (se ejecuta cuando se quiere revisar). Solo la columna vertebral + gold se orquestan a diario.

### C3 — Gobernanza en Unity Catalog (`src/04_gobernanza.py`)

| Decisión | Por qué (defensa) |
| --- | --- |
| **Mínimo privilegio: `USE CATALOG` + `USE SCHEMA` + `SELECT` SOLO en `gold`** | Los USE son el «permiso de paso»: sin ellos, SELECT es inútil. El grupo de lectura solo llega a gold: ni bronze, ni silver, ni escritura. |
| **Verificación con `SHOW GRANTS`** | La evidencia sale del motor, no de una lista escrita a mano. |
| **Mapa de acceso como TABLA (`governance.mapa_acceso_estado`)** | Gobernanza como DATO: cambiar quién ve qué estado es un INSERT, no un despliegue. |
| **Row Filter sobre `gold.ventas_por_estado_segmento`** | La seguridad viaja CON LA TABLA: cada SELECT se filtra por estado autorizado, sin depender de que el consumidor recuerde filtrar. |
| **Column Mask sobre PII (`customer_name`, `tax_id`, `ship_to_address`)** | Solo el grupo administrador (`retail_admins`) ve el dato real; todos los demás ven `***ENMASCARADO***`. La máscara se evalúa en cada lectura. |
| **TAGS (`pii=true`, `sensibilidad`) en columnas y tablas** | El catálogo responde «¿dónde hay PII?» con una consulta (information_schema.column_tags / table_tags), no con memoria. |

**Advertencias conocidas (comportamiento esperado, no bugs):**

* El Row Filter y las máscaras aplican también al DUEÑO de la tabla: ver `***ENMASCARADO***` y solo 3 estados siendo dueño ES la evidencia.
* `CREATE OR REPLACE` (02/03) re-crea las tablas y BORRA filtros/máscaras: re-ejecutar `04_gobernanza.py` tras cada re-despliegue (es idempotente).
* Los grupos los crea un admin del workspace (Admin Console → Identity & access → Groups); si no existen, los GRANT quedan PENDIENTES (try/except) y el resto de la demo continúa.

### C4 — CI/CD con Git: development → Pull Request → main (sin YAML)

**Flujo:**

1. **Rama `development`** es la rama de trabajo: todos los cambios (nuevos archivos, correcciones) se hacen ahí.
2. **Regla de oro antes de cada commit/push:** hacer `git pull origin development` (y en `main` al sincronizar) ANTES de commitear o pushear, para verificar si el remoto trae cambios nuevos (evita sorpresas y conflictos).
3. **Pull Request:** cuando la funcionalidad está probada, se abre PR de `development` → `main` en la UI de GitHub. El PR es la revisión: otro par de ojos ve el diff antes de producción.
4. **Merge a `main`:** solo código revisado llega a `main`. `main` es la rama de PRODUCCIÓN.
5. **El Job lee de `main`:** las rutas de las tareas del Job apuntan a la carpeta sincronizada con la rama `main` (en Databricks: Git folder). Así el Job diario ejecuta exactamente lo que se revisó en el PR.

**Por qué sin YAML (archivos de job como código):** es una regla del proyecto. El Job se configura una vez en la interfaz (sección «C2 — Orquestación») y el código vive versionado en Git: la configuración de orquestación no compite con el código en el repositorio. El costo es que la configuración del Job no está versionada (se documenta aquí y puede re-crearse en minutos); el beneficio es un repositorio minimalista y fácil de revisar en un PR.

**Qué se commitea:** `src/*.py` y este `README.md`. Nada de datos: los datos viven en Unity Catalog, no en Git.

### C5 — Observabilidad y optimización (`src/05_observabilidad.py`)

**System tables (el «caja negra» del workspace, consultable con SQL):**

| Pregunta | Tabla | Filtro del proyecto |
| --- | --- | --- |
| ¿Quién hizo qué? | `system.access.audit` | `request_params` contiene `retail_final` (ventana 7 días) |
| ¿De dónde vienen los datos? | `system.access.table_lineage` | tablas fuente/destino como `retail_final.%` |
| ¿Cómo fueron las corridas? | `system.lakeflow.job_run_timeline` | `run_name LIKE 'Retail Final%'` (ventana 30 días) + `result_state = 'FAILED'` para salud |

*Notas :* el log de auditoría tiene latencia de minutos/horas; el linaje y las corridas popularán cuando el Job exista y haya corrido. Las consultas están envueltas en try/except con mensaje claro si alguna system table no está habilitada en el workspace.

**Liquid Clustering:**

* **Tabla:** `bronze.sales_orders` (la más grande del proyecto).
* **Clave:** `customer_id` — la clave de join contra clientes: ordenar por ella hace que los joins y filtros por cliente salten archivos (data skipping).
* **Por qué no particiones:** las particiones parten carpetas por un valor fijo elegido hoy; en tablas pequeñas generan demasiadas carpetas (small files) y en grandes se desbalancean. Liquid Clustering ordena dentro de los archivos, se puede cambiar la clave sin reescribir y siempre aplica data skipping.
* **Evidencia:** `DESCRIBE DETAIL` muestra `clusteringColumns = ["customer_id"]` y `DESCRIBE HISTORY` registra las versiones `CLUSTER BY` y `OPTIMIZE` (el motor deja la huella, no la documentación a mano).

---


## Verificado contra el dato real

Los números de la demo no son estimaciones: se validaron contra el dataset real (perfilado antes de programar):

* 0 valores no casteables en las 3 tablas tras la opción `escape` (antes: 3,266 filas de `sales_orders` desalineadas).
* El join ventas→clientes cubre el 100% de las ventas (300 de 300).
* Los errores literales de los constraints (`DELTA_VIOLATE_CONSTRAINT_WITH_VALUES`, `DELTA_NOT_NULL_CONSTRAINT_VIOLATED`) se capturaron en pruebas reales.

---

## Limitaciones y riesgos conocidos 

* **Volumen de datos pequeño** (miles de filas): las mejoras de OPTIMIZE/clustering no se notan en milisegundos; el valor demostrado es el MECANISMO y su evidencia, no la ganancia de rendimiento.
* **`sales.csv` es pequeño** (360 filas) frente a `sales_orders`: la tabla gold de ventas por estado/segmento tiene grupos con pocas filas — correcto para la demo, irrelevante para decisión de negocio real.
* **Grupos `analistas_retail` / `retail_admins`** pueden no existir: los GRANT quedan pendientes (try/except) y las funciones de filtro/máscara se aplican igual (comprobable por el dueño).
* **La re-copia de lotes re-ingesta:** si se necesita repetir la demo completa, usar `reiniciar_demostracion()` de `01_bronze.py` (limpia datos/checkpoints/esquemas y tablas bronze).

---

## Mapa del proyecto → rúbrica

| Requisito de la rúbrica | Dónde está | Evidencia en vivo |
| --- | --- | --- |
| V1 Bronze incremental | `src/01_bronze.py` | Prueba de 2 lotes: cada lote aparece una vez (conteo por `_source_file`) |
| V2 Silver limpia | `src/02_silver.py` | Tabla ANTES vs DESPUÉS + muestras casteadas/enriquecidas |
| C1 Gold y calidad | `src/03_gold.py` | Top de ventas por estado/segmento + errores literales de Delta al insertar filas malas |
| C2 Orquestación | UI del Job (sección «C2» de este README) | UI del Job: tareas, dependencias, reintentos y disparador |
| C3 Gobernanza | `src/04_gobernanza.py` | SHOW GRANTS, gold filtrado a 3 estados, PII enmascarado, tags en el catálogo |
| C4 CI/CD | Git folder (sección «C4» de este README) | Ramas/PR en GitHub + Job leyendo de main |
| C5 Observabilidad y optimización | `src/05_observabilidad.py` | audit + lineage + corridas del Job; DESCRIBE DETAIL/HISTORY del clustering |
