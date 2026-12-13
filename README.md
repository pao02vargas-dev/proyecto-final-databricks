# Proyecto Final — Retail Medallion en Databricks

Pipeline de datos de extremo a extremo sobre el dataset **"Simulated Retail Customer Data"** (Databricks Marketplace, esquema `v01`), construido con el patrón medallion (Bronze → Silver → Gold) sobre Unity Catalog, con orquestación por Lakeflow Job, gobernanza de datos y observabilidad con system tables.

**Pregunta de negocio que responde:** *¿Cuál es el total de ventas, el número de ventas y el ticket promedio por estado del cliente y nivel de lealtad?*

> 📐 El detalle de cada decisión y su justificación está en **[DECISIONES_TECNICAS.md](DECISIONES_TECNICAS.md)** (qué se decidió y por qué). Este README explica **qué es cada archivo, cómo ejecutarlo y cómo presentar la demo**.

---

## Estructura del repositorio

```
retail_final/
├── README.md                  # Este archivo: cómo ejecutar y presentar
├── DECISIONES_TECNICAS.md     # El "porqué" de cada decisión, capa por capa
└── src/
    ├── 01_bronze.py           # V1: ingesta incremental con Auto Loader + prueba de 2 lotes
    ├── 02_silver.py           # V2: limpieza, cast, dedup, joins y resumen ANTES vs DESPUÉS
    ├── 03_gold.py             # C1: métricas de negocio + reglas de calidad (constraints)
    ├── 04_gobernanza.py       # C3: permisos, Row Filter, Column Mask y TAGS
    └── 05_observabilidad.py   # C5: system tables + Liquid Clustering + OPTIMIZE
```

Sin archivos YAML y sin temas opcionales (regla del proyecto): la orquestación (C2) se configura en la interfaz del Lakeflow Job y el flujo Git (C4) se documenta en DECISIONES_TECNICAS.md.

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

**Antes de programar el Job diario:** cambiar `EJECUTAR_PRUEBA_DEMO = False` en `01_bronze.py` (detallado en DECISIONES_TECNICAS.md, sección 5).

## Cómo ejecutar los archivos

* **Desde un notebook:** `%run /Workspace/Users/pao02.vargas@gmail.com/retail_final/src/01_bronze.py` (idéntico para los demás), o abrir cada archivo y usar Run all.
* **Como Job (C2):** tareas tipo *Python script* apuntando a cada archivo, con dependencias 01 → 02 → 03, reintentos y disparador diario. Configuración exacta en DECISIONES_TECNICAS.md, sección 5.

---

## Guion de presentación (20 minutos)

| Minutos | Tema | Archivo / acción | Evidencia que se muestra en vivo |
| --- | --- | --- | --- |
| 0–2 | Contexto y arquitectura | README + diagrama | Catálogo `retail_final` en Catalog Explorer: esquemas por capa |
| 2–6 | **V1 Bronze incremental** | `01_bronze.py` | Prueba de 2 lotes: conteo por lote donde CADA lote aparece una sola vez (checkpoint en acción) |
| 6–10 | **V2 Silver limpia** | `02_silver.py` | Tabla ANTES vs DESPUÉS: 28,813→28,670 clientes, 360→300 ventas, 4,074→3,955 órdenes (45 excluidas + 74 duplicadas) |
| 10–12 | **C1 Gold y calidad** | `03_gold.py` | Top ventas por estado/segmento + error LITERAL de Delta al insertar monto negativo y estado nulo |
| 12–14 | **C2 Orquestación** | UI del Lakeflow Job | Tareas 01→02→03 con dependencias, reintentos, disparador 6:00 a. m. TZ Costa Rica y una corrida exitosa |
| 14–16 | **C3 Gobernanza** | `04_gobernanza.py` | SHOW GRANTS, gold filtrada a 3 estados por el Row Filter, PII `***ENMASCARADO***`, tags en `information_schema` |
| 16–18 | **C5 Observabilidad** | `05_observabilidad.py` | audit + linaje bronze→silver→gold + corridas del Job; `DESCRIBE DETAIL` con `clusteringColumns=[customer_id]` y `DESCRIBE HISTORY` con OPTIMIZE |
| 18–20 | Cierre y decisiones | DECISIONES_TECNICAS.md | El «porqué» de cada decisión + limitaciones conocidas (honestidad) |

### Frases clave para la defensa

* **Bronze:** «El checkpoint de Auto Loader garantiza exactamente una vez: por eso cada lote aparece una sola vez aunque re-ejecute la ingesta.»
* **Silver:** «TRY_CAST y reglas de negocio: el pipeline no se cae por datos sucios, decide qué hacer con ellos.»
* **Gold:** «La calidad no depende de que alguien la verifique: es un constraint del motor Delta y rechaza lo malo para siempre.»
* **Gobernanza:** «La seguridad viaja con la tabla: el SELECT nunca escribió un WHERE de seguridad y aun así solo vio 3 estados.»
* **Observabilidad:** «El workspace se audita a sí mismo y todo es consultable con SQL, sin herramientas externas.»

---

## Verificado contra el dato real

Los números de la demo no son estimaciones: se validaron contra el dataset real (perfilado antes de programar):

* 0 valores no casteables en las 3 tablas tras la opción `escape` (antes: 3,266 filas de `sales_orders` desalineadas).
* El join ventas→clientes cubre el 100% de las ventas (300 de 300).
* Los errores literales de los constraints (`DELTA_VIOLATE_CONSTRAINT_WITH_VALUES`, `DELTA_NOT_NULL_CONSTRAINT_VIOLATED`) se capturaron en pruebas reales.
