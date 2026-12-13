# DECISIONES TÉCNICAS — Proyecto Final: Retail Medallion en Databricks

> **Dataset:** "Simulated Retail Customer Data" (Databricks Marketplace, esquema `v01`)
> **Alcance:** columna vertebral (V1 Bronze incremental + V2 Silver limpia) y componentes C1 (Gold y calidad), C2 (Orquestación), C3 (Gobernanza), C4 (CI/CD) y C5 (Observabilidad y optimización).
> **Regla del proyecto:** sin temas opcionales y sin archivos YAML: toda la orquestación se configura en la interfaz de Databricks.

---

## 1. Arquitectura general

```
Marketplace (v01)          Landing propio                 Unity Catalog (catálogo retail_final)
───────────────────  copia por lotes  ──────────────────►  ┌────────────────────────────────┐
source_files/  ─────►  retail_final.bronze.landing        │ bronze  : crudo, tal cual llegó  │
 (CSV, solo lectura)      │                                │ silver  : limpio + enriquecido   │
                          ▼  Auto Loader                   │ gold    : métricas de negocio    │
                    (incremental + checkpoint)             │ governance: mapeos y funciones   │
                                                          └────────────────────────────────┘
```

**Decisiones:**

* **Un catálogo propio (`retail_final`)**: todo el proyecto vive dentro de una sola frontera de gobierno. Conceder o revocar acceso al proyecto es una operación sobre el catálogo, no sobre veinte tablas.
* **Un esquema por capa + uno de gobernanza** (`bronze`, `silver`, `gold`, `governance`): la separación por capa permite dar permisos por esquema (mínimo privilegio natural) y hace obvio dónde vive cada tabla.
* **Volumen de landing propio (`retail_final.bronze.landing`)**: el volumen del Marketplace es de solo lectura; el proyecto copia los CSV a su propia zona de recepción, donde Auto Loader los vigila.
* **Nombres originales en bronze** (`customers`, `sales`, `sales_orders`): quien ve `bronze.sales_orders` sabe exactamente de qué archivo salió; en silver se renombran a español porque son activos nuevos (limpios y enriquecidos).

---

## 2. V1 — Bronze incremental (`src/01_bronze.py`)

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

---

## 3. V2 — Silver limpia (`src/02_silver.py`)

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

---

## 4. C1 — Gold y calidad de datos (`src/03_gold.py`)

* **Pregunta de negocio:** ¿total de ventas, número de ventas y ticket promedio por estado del cliente y nivel de lealtad?
* **Tabla (no vista materializada):** se materializa una vez por corrida del Job, es auditable en su historia Delta y soporta constraints. Una vista recalcularía en cada consulta y una vista materializada añadiría una programación de refresco que la dependencia silver → gold del Job ya garantiza.
* **Agregaciones derivadas de la pregunta:** total = SUM, número = COUNT, ticket promedio = AVG, clientes únicos = COUNT(DISTINCT) para no inflar la métrica con clientes que compran varias veces.
* **Reglas de calidad que Databricks HACE CUMPLIR (no validaciones en código):**
  * `estado NOT NULL` — sin dimensión no hay dónde ubicar la métrica.
  * `total_ventas NOT NULL` — el monto agregado nunca puede faltar.
  * `CHECK (total_ventas >= 0)` — un monto negativo es imposible en ventas.
  * `CHECK (ticket_promedio >= 0)` — el promedio tampoco puede ser negativo.
* **Prueba controlada con try/except:** intenta insertar una fila con monto negativo y otra con estado nulo, captura el ERROR LITERAL de Delta (p. ej. `DELTA_VIOLATE_CONSTRAINT_WITH_VALUES`) y verifica que la tabla quedó intacta. El try/except es para que la PRUEBA no detenga el notebook, no para ocultar el error.

---

## 5. C2 — Orquestación con Lakeflow Job (configuración en la interfaz)

> **Importante antes de programar el Job:** en `src/01_bronze.py` cambiar la constante `EJECUTAR_PRUEBA_DEMO = False`. Con `True`, la tarea volvería a copiar los lotes de prueba y Auto Loader los re-ingresaría (la re-copia cambia la fecha de modificación del archivo y lo vuelve «nuevo»). Con `False`, la tarea solo procesa archivos realmente pendientes.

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

---

## 6. C3 — Gobernanza en Unity Catalog (`src/04_gobernanza.py`)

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

---

## 7. C4 — CI/CD con Git: development → Pull Request → main (sin YAML)

**Flujo:**

1. **Rama `development`** es la rama de trabajo: todos los cambios (nuevos archivos, correcciones) se hacen ahí.
2. **Regla de oro antes de cada commit/push:** hacer `git pull origin development` (y en `main` al sincronizar) ANTES de commitear o pushear, para verificar si el remoto trae cambios nuevos (evita sorpresas y conflictos).
3. **Pull Request:** cuando la funcionalidad está probada, se abre PR de `development` → `main` en la UI de GitHub. El PR es la revisión: otro par de ojos ve el diff antes de producción.
4. **Merge a `main`:** solo código revisado llega a `main`. `main` es la rama de PRODUCCIÓN.
5. **El Job lee de `main`:** las rutas de las tareas del Job apuntan a la carpeta sincronizada con la rama `main` (en Databricks: Git folder). Así el Job diario ejecuta exactamente lo que se revisó en el PR.

**Por qué sin YAML (archivos de job como código):** es una regla del proyecto. El Job se configura una vez en la interfaz (sección 5) y el código vive versionado en Git: la configuración de orquestación no compite con el código en el repositorio. El costo es que la configuración del Job no está versionada (se documenta aquí y puede re-crearse en minutos); el beneficio es un repositorio minimalista y fácil de revisar en un PR.

**Qué se commitea:** `src/*.py`, `README.md`, `DECISIONES_TECNICAS.md` (este archivo). Nada de datos: los datos viven en Unity Catalog, no en Git.

---

## 8. C5 — Observabilidad y optimización (`src/05_observabilidad.py`)

**System tables (el «caja negra» del workspace, consultable con SQL):**

| Pregunta | Tabla | Filtro del proyecto |
| --- | --- | --- |
| ¿Quién hizo qué? | `system.access.audit` | `request_params` contiene `retail_final` (ventana 7 días) |
| ¿De dónde vienen los datos? | `system.access.table_lineage` | tablas fuente/destino como `retail_final.%` |
| ¿Cómo fueron las corridas? | `system.lakeflow.job_run_timeline` | `run_name LIKE 'Retail Final%'` (ventana 30 días) + `result_state = 'FAILED'` para salud |

*Notas de honestidad:* el log de auditoría tiene latencia de minutos/horas; el linaje y las corridas popularán cuando el Job exista y haya corrido. Las consultas están envueltas en try/except con mensaje claro si alguna system table no está habilitada en el workspace.

**Liquid Clustering:**

* **Tabla:** `bronze.sales_orders` (la más grande del proyecto).
* **Clave:** `customer_id` — la clave de join contra clientes: ordenar por ella hace que los joins y filtros por cliente salten archivos (data skipping).
* **Por qué no particiones:** las particiones parten carpetas por un valor fijo elegido hoy; en tablas pequeñas generan demasiadas carpetas (small files) y en grandes se desbalancean. Liquid Clustering ordena dentro de los archivos, se puede cambiar la clave sin reescribir y siempre aplica data skipping.
* **Evidencia:** `DESCRIBE DETAIL` muestra `clusteringColumns = ["customer_id"]` y `DESCRIBE HISTORY` registra las versiones `CLUSTER BY` y `OPTIMIZE` (el motor deja la huella, no la documentación a mano).

---

## 9. Limitaciones y riesgos conocidos (honestidad para la defensa)

* **Volumen de datos pequeño** (miles de filas): las mejoras de OPTIMIZE/clustering no se notan en milisegundos; el valor demostrado es el MECANISMO y su evidencia, no la ganancia de rendimiento.
* **`sales.csv` es pequeño** (360 filas) frente a `sales_orders`: la tabla gold de ventas por estado/segmento tiene grupos con pocas filas — correcto para la demo, irrelevante para decisión de negocio real.
* **Grupos `analistas_retail` / `retail_admins`** pueden no existir: los GRANT quedan pendientes (try/except) y las funciones de filtro/máscara se aplican igual (comprobable por el dueño).
* **La re-copia de lotes re-ingesta:** si se necesita repetir la demo completa, usar `reiniciar_demostracion()` de `01_bronze.py` (limpia datos/checkpoints/esquemas y tablas bronze).

---

## 10. Mapa del proyecto → rúbrica

| Requisito de la rúbrica | Dónde está | Evidencia en vivo |
| --- | --- | --- |
| V1 Bronze incremental | `src/01_bronze.py` | Prueba de 2 lotes: cada lote aparece una vez (conteo por `_source_file`) |
| V2 Silver limpia | `src/02_silver.py` | Tabla ANTES vs DESPUÉS + muestras casteadas/enriquecidas |
| C1 Gold y calidad | `src/03_gold.py` | Top de ventas por estado/segmento + errores literales de Delta al insertar filas malas |
| C2 Orquestación | Sección 5 de este archivo | UI del Job: tareas, dependencias, reintentos y disparador |
| C3 Gobernanza | `src/04_gobernanza.py` | SHOW GRANTS, gold filtrado a 3 estados, PII enmascarado, tags en el catálogo |
| C4 CI/CD | Sección 7 de este archivo | Ramas/PR en GitHub + Job leyendo de main |
| C5 Observabilidad y optimización | `src/05_observabilidad.py` | audit + lineage + corridas del Job; DESCRIBE DETAIL/HISTORY del clustering |
