# Spokedata DBK — Databricks Data Lakehouse

Este repositorio contiene el código fuente, configuración de infraestructura como código (Databricks Asset Bundles) y pruebas unitarias del motor de procesamiento de datos **Metadata-Driven** basado en Databricks. Sigue los principios de la **Medallion Architecture** (Landing → Bronze → Silver → Gold) y está desplegado bajo un enfoque CI/CD en Azure DevOps.

## 📖 Documentación del Proyecto

Toda la documentación arquitectónica, técnica y funcional se encuentra centralizada en la carpeta `docs/`. Se recomienda su lectura en el siguiente orden para entender el funcionamiento global del pipeline:

### Arquitectura Core
1. [Arquitectura del Lakehouse (Medallion)](docs/00_lakehouse_architecture.md): Diseño técnico del motor, tablas de control (metadata-driven), Auto Loader y el flujo de los datos desde Bronze hasta Gold.
2. [Arquitectura de Unity Catalog](docs/10_unity_catalog_architecture.md): Modelo de gobierno, catálogos, esquemas y control de accesos.
3. [Orquestación y Despliegue (DAB)](docs/20_lakehouse_orchestation.md): Cómo funcionan los Databricks Asset Bundles, definición de entornos (`desa`, `pre`, `prod`) y el pipeline automatizado de Azure DevOps.

### Casos de Uso (Negocio)
Detalles específicos de integración (ej. extracción vía Azure Data Factory) y el procesamiento particular para cada dominio de negocio en Databricks:
- [Proyecto VIGIA (SAP BW)](docs/use_cases/vigia_project.md)
- [Buzón de Proveedores](docs/use_cases/buzon_de_proveedores.md)
- [Compliance (Factiva)](docs/use_cases/compliance.md)

---

## 📂 Estructura del Proyecto

```text
spokedata-dbk/
├── databricks.yml              # Databricks Asset Bundle (DAB) - Entrypoint
├── azure-pipelines.yml         # CI/CD pipeline definition
├── docs/                       # Documentación Core y Casos de Uso (Léeme)
├── resources/                  # Definición YAML de Workflows/Jobs de Databricks
├── src/
│   ├── engine/                 # Notebooks base del pipeline (00_ a 30_)
│   ├── lib/                    # Librerías Python compartidas (transformaciones, utils)
│   └── use_cases/              # Notebooks específicos por caso de uso
├── tests/                      # Framework de Pruebas Unitarias (Pytest)
├── requirements.txt            # Dependencias de producción
└── requirements-dev.txt        # Dependencias de testing local (Delta, PySpark, Pytest)
```

---

## 🚀 Getting Started (Desarrollo y Testing Local)

El repositorio cuenta con una suite completa de pruebas unitarias y de integración preparadas para ser ejecutadas sin depender de Databricks, simulando el entorno de Delta Lake de manera local.

### 1. Requisitos Locales
- Python 3.10+
- Java JRE (requerido para ejecutar Spark/Delta Lake localmente)
- Databricks CLI v0.200+ (para interactuar con el workspace)

### 2. Configurar Entorno e Instalar Dependencias
```bash
# Ejemplo para entornos WSL / Ubuntu
sudo apt update && sudo apt install default-jre -y

# Instalar dependencias de desarrollo y testing
pip install -r requirements-dev.txt
```

### 3. Ejecutar la Suite de Pruebas (Pytest)
```bash
pytest tests/
```
Esto levantará una sesión temporal en memoria con extensiones `delta-spark`, validando lógicas complejas como transformaciones, merges (Upserts), idempotencia y parseo de SQL de forma aislada sin tocar la nube.

### 4. Interacción con Databricks CLI
Para validar o probar despliegues manuales hacia tu entorno de desarrollo (`desa`) o preproducción (`pre`):

```bash
# 1. Autentícate (si no usas Service Principal localmente)
databricks auth login

# 2. Valida la sintaxis del bundle
databricks bundle validate -t desa

# 3. Despliega el código y jobs al entorno
databricks bundle deploy -t desa

# 4. Lanza una ejecución manual de un job específico
databricks bundle run spokedata_manual_run -t desa
```
