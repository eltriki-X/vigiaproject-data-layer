# Documentación del Caso de Uso: Compliance (Factiva)

Este documento describe la arquitectura y los componentes desarrollados para el caso de uso de Compliance, enfocado en la integración con el proveedor de noticias **Factiva**, la gestión de taxonomías, configuración dinámica de streams de búsqueda, y la recolección de noticias para análisis de riesgo y alertas.

## 1. Extracción de Taxonomías (ADF Pipelines)
Estos pipelines de Azure Data Factory se encargan de extraer los catálogos y diccionarios (taxonomías) desde la API de Factiva.

* **`pl_factiva_taxonomy_category.json`**:
  Ejecuta un bucle `ForEach` para extraer las taxonomías base de Factiva, tales como `companies`, `executives`, y `news_subjects`. La extracción se realiza mediante llamadas HTTP GET (usando un origen de tipo Avro) y los datos se almacenan en la capa *landing* de Azure Data Lake Storage (ADLS).

* **`pl_factiva_taxonomy_category_extended.json`**:
  Funciona de manera casi idéntica al pipeline anterior pero está enfocado en extraer información extendida de las entidades, lo que permite obtener atributos adicionales o enriquecidos provistos por la API de Factiva para una taxonomía en específico (ej. añadiendo el sufijo `_extended`).

---

## 2. Definición de Modelos de Datos en Databricks (Tablas Delta)
Se han desarrollado notebooks para inicializar la estructura de datos en Databricks, separando las tablas de configuración (Silver) de las tablas orientadas al negocio o aplicación (Gold).

* **`00_create_app_tables.py`**:
  Crea el esquema `cdu_compliance` en la capa **Gold**. Define una amplia variedad de tablas Delta que darán soporte a la aplicación final (frontend/backend) incluyendo: `alerts`, `cases`, `news_articles`, `users`, `blacklists`, `taxonomy_companies`, `taxonomy_executives`, el historial de noticias y metadatos de las alertas.
  
* **`05_create_factiva_tables.py`**:
  Crea el esquema `compliance` en la capa **Silver**. En este esquema se almacenan las tablas maestras de configuración necesarias para orquestar la ingesta de noticias: `factiva_master_entity` (empresas y directivos a monitorizar), `factiva_entity_alias` (alias o nombres alternativos para búsqueda por texto libre), y `factiva_news_filters` (reglas base como idioma o filtros de fechas).

---

## 3. Configuración y Orquestación de Streams (Databricks)
Estos scripts procesan la configuración manual provista y generan dinámicamente las consultas (queries) complejas que se enviarán a Factiva para suscribirse a las noticias relevantes.

* **`10_ingest_factiva_masters.py`**:
  Lee la configuración maestra desde archivos locales YAML (códigos de entidades, alias y reglas de filtrado en `config/compliance/`). Realiza validaciones estrictas de esquema y ejecuta operaciones `MERGE` para volcar/actualizar estos datos en las tablas Delta de la capa Silver, manteniendo un control de estado mediante la columna `is_active`.

* **`20_publish_factiva_config.py`**:
  Transforma la configuración de la capa Silver hacia la capa Gold (`factiva_stream_config`). 
  A partir de los filtros base (idiomas, temas, fechas) y las entidades/alias activas, **construye dinámicamente sentencias WHERE (queries)** optimizadas mediante expresiones regulares y divididas en "chunks" (bloques) para no saturar los límites de caracteres de la API de Factiva. Utiliza hashes MD5 de la query resultante para detectar cambios en la configuración y actualizar el histórico sin eliminar registros (versionado).

---

## 4. Ingesta de Noticias en cada 30 minutos (`Compliance_stream`)
Todo el código contenido en la nueva carpeta `Compliance_stream` corresponde a una aplicación de ingesta en Python independiente, encargada de consumir el torrente de noticias de Factiva de manera ininterrumpida.

Esta aplicación funciona como un servicio continuo con las siguientes responsabilidades:

* **`main.py`**: Es el punto de entrada. Se encarga de arrancar el proceso, cargar las configuraciones generadas en Databricks, conectarse a las suscripciones de **Google Cloud Pub/Sub** (tecnología usada subyacentemente por Factiva Streams) e iterar en un bucle síncrono para hacer *pull* de los mensajes (noticias). También incluye un modo *mock* para generar datos de prueba locales de forma controlada.
* **`factiva_client.py`**: Contiene la lógica para interactuar con la API de Factiva, gestionar las credenciales de Service Account de GCP provistas dinámicamente, y mapear/resolver las suscripciones asociadas a las configuraciones de búsqueda activas en la capa Gold.
* **`adls_writer.py`**: Recibe los bytes de los mensajes leídos desde Pub/Sub y los escribe directamente en Azure Data Lake Storage (ADLS) u otra ruta de almacenamiento, dejándolos disponibles para que la capa Bronze de Databricks los consuma y los integre al flujo de datos estándar.
* **Despliegue (Docker / Azure Pipelines)**: El directorio incluye un `Dockerfile` para empaquetar la aplicación de forma autocontenida y un `azure-pipelines.yml` para integrarla en los flujos de integración y despliegue continuo (CI/CD), lo que indica que se despliega como un contenedor Docker productivo (por ejemplo, en Azure Container Instances).

---

## 5. Workflows de Databricks y Control de Calidad (Lakehouse)
Se han normalizado los despliegues de infraestructura y flujos de trabajo (Databricks Asset Bundles) para separar la inicialización del entorno de la ejecución de la ingesta de datos, asegurando buenas prácticas y un control robusto del ciclo de vida.

* **Workflows Desplegados (`resources/`)**:
  * **`spokedata_factiva_setup.yml`**: Define el job de configuración inicial. Ejecuta los scripts de inicialización (`00_create_app_tables`, `05_create_factiva_tables`, etc.) para levantar la infraestructura de esquemas y volcar los diccionarios *masters* de compliance.
  * **`spokedata_factiva_on_demand.yml`**: Ejecuta el motor Medallion estándar pero filtrando dinámicamente por la etiqueta `schedule_group: "factiva_on_demand"`. Está diseñado para procesar el catálogo de taxonomías y la carga histórica de noticias sin interferir con la rutina de ejecución automática `nrt_30_min`.

* **Control de Calidad (Data Quality)**:
  * **`90_control_name_mismatches.py`**: Notebook de auditoría diseñado para identificar discrepancias entre los nombres ingresados manualmente en la tabla maestra de entidades (`factiva_master_entity`) y los diccionarios oficiales provenientes de las taxonomías de Factiva (`taxonomy_companies_extended` y `taxonomy_executives`). Recolecta todos los nombres válidos, los normaliza y genera un DataFrame de control para revisión humana detallando si hay errores de coincidencia.

* **Configuración Gold Orientada a Aplicación (`config/gold/cdu_compliance/`)**:
  * Los YAML de la capa Gold utilizan consultas estrictas (`full_query_sql: |-`) para proyectar explícitamente **únicamente** las columnas requeridas por el modelo de datos de la aplicación (frontend/backend). Esto protege el contrato de datos al ocultar atributos transaccionales de Silver que no aportan valor de negocio.
