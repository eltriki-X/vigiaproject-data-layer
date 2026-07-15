# Orquestación y Despliegue del Lakehouse

Este documento describe cómo se orquestan, despliegan y administran los procesos de datos del proyecto utilizando **Databricks Asset Bundles (DAB)** e integración continua (CI/CD) a través de **Azure Pipelines**.

## Diagrama Global de Orquestación y Despliegue

```mermaid
flowchart TD
    subgraph CICD ["Azure DevOps CI/CD Pipeline"]
        direction LR
        Commit[Push a develop / main] --> Install[Instalar Databricks CLI]
        Install --> Validate[databricks bundle validate]
        Validate --> Deploy[databricks bundle deploy]
        Deploy --> RunSetup[bundle run spokedata_setup]
    end

    subgraph Databricks ["Databricks Workflows Desplegados"]
        direction TB

        subgraph Setup ["Job: spokedata_setup"]
            direction LR
            T00(00_provision_infrastructure.py) --> T01(01_sync_yaml_configs.py)
        end
        
        Setup ~~~ Medallion

        subgraph Medallion ["Jobs: spokedata_daily_* / nrt / manual_run"]
            direction LR
            T10(10_ingest_landing_to_bronze.py) --> T20(20_transform_bronze_to_silver.py)
            T20 --> T30(30_publish_silver_to_gold.py)
        end
        
        Medallion ~~~ Factiva

        subgraph Factiva ["Job: spokedata_factiva"]
            direction LR
            F00(00_create_app_tables.py)
            F05(05_create_factiva_tables.py)
            F10(10_ingest_factiva_masters.py)
            F20(20_publish_factiva_config.py)
            
            F00 --> F10
            F05 --> F10
            F10 --> F20
        end
    end

    Deploy -. "Sincroniza src/, YAMLs y crea Jobs" .-> Databricks
    RunSetup -. "Lanza automáticamente tras desplegar" .-> Setup
```


## 1. Databricks Asset Bundles (DAB)
El proyecto utiliza la funcionalidad de Databricks Asset Bundles para gestionar los Workflows (Jobs) como código (IaC). El archivo principal `databricks.yml` agrupa las configuraciones y define los entornos (Targets) hacia donde se desplegarán los artefactos.

### 1.1 Definición de Entornos (Targets)
El archivo `databricks.yml` configura variables globales (como el nombre del catálogo operativo, ej. `catalog_ops`) e inyecta valores específicos dependiendo del entorno al que se apunte:
*   **`desa` (Desarrollo):** Entorno predeterminado, se utiliza desde la terminal local apuntando al workspace de desarrollo y utilizando el catálogo `desa_ops`. Su `mode` está configurado en `development`.
*   **`pre` (Preproducción):** Apunta al workspace de pruebas. Despliega los trabajos utilizando el catálogo `pre_ops`.
*   **`prod` (Producción):** Apunta al workspace productivo. Despliega los trabajos utilizando el catálogo `prod_ops`.

### 1.2 Workflows Definidos (`resources/*.yaml`)
Las definiciones de los diferentes flujos de ejecución están modularizadas en archivos YAML dentro del directorio `resources/`. Todos los trabajos inyectan las variables parametrizadas desde `databricks.yml` a los scripts de Python:

*   **`spokedata_setup.yml`:** Trabajo de inicialización crítica. Ejecuta el aprovisionamiento de las tablas delta de la infraestructura (`00_provision_infrastructure.py`) seguido por la sincronización de las configuraciones en formato YAML hacia Delta (`01_sync_yaml_configs.py`).
*   **`spokedata_manual_run.yml`:** Flujo parametrizado pensado para la ejecución manual/ad-hoc. Permite ejecutar la tubería Medallion completa pasando filtros por dominio, sistema origen, objeto, etc. (`domain_filter`, `object_filter`, `target_table_filter`).
*   **Jobs Programados (Batch & Micro-Batch):**
    *   `spokedata_daily_0415.yml`: Tubería ejecutada a diario a las 04:15 AM (huso horario Europe/Madrid) inyectando el filtro `schedule_group: "daily_04_15"`.
    *   `spokedata_daily_0515.yml`: Tubería paralela ejecutada a las 05:15 AM para objetos con otro grupo de programación.
    *   `spokedata_nrt.yml`: Trabajo de *Near Real Time* que se ejecuta con una cadencia de 30 minutos inyectando el filtro `schedule_group: "nrt_30_min"`.
*   **`spokedata_factiva.yml`:** Trabajo especializado para el Caso de Uso de Compliance. Orquesta scripts exclusivos para crear el modelo físico del proyecto Factiva, ingestar sus tablas maestras y publicar sus configuraciones dinámicas.

---

## 2. CI/CD: Pipeline de Azure DevOps
El despliegue hacia los entornos controlados (`pre` y `prod`) está automatizado mediante Azure DevOps (`azure-pipelines.yml`).

### 2.1 Autenticación (Service Principal)
Para interactuar con la Databricks API de forma desatendida durante el pipeline, se utilizan credenciales de Service Principal inyectadas a través de variables en Azure DevOps:
*   `ARM_CLIENT_ID`
*   `ARM_CLIENT_SECRET`
*   `ARM_TENANT_ID`

### 2.2 Flujo de Despliegue Automatizado
El pipeline evalúa la rama que disparó el cambio para decidir a qué entorno impactar:
*   Cambios en la rama `develop` → Despliegue en **Pre** (`-t pre`).
*   Cambios en la rama `main` → Despliegue en **Producción** (`-t prod`).

En ambos casos, el pipeline sigue una secuencia estricta de pasos:
1.  **Instalación del Databricks CLI:** Obtiene la última versión utilizando el script oficial `setup.sh`.
2.  **`databricks bundle validate -t <env>`:** Revisa sintaxis e integridad local de las configuraciones YAML sin tocar la infraestructura real.
3.  **`databricks bundle deploy -t <env>`:** Empaqueta y sincroniza el código fuente (`src/`), los YAMLs de configuración, y registra/actualiza los Workflows en el Workspace destino de Databricks.
4.  **`databricks bundle run spokedata_setup -t <env>`:** Una vez desplegado, **automáticamente lanza el workflow de setup** en Databricks. Este paso garantiza que cualquier nueva tabla de configuración o modificaciones a los ficheros YAML locales sean impactadas (MERGE) en las tablas de infraestructura operativas de manera transparente e inmediata, habilitando el motor con la última versión de la lógica.
