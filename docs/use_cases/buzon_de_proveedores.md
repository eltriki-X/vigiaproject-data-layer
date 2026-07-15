# Documentación: Extracción de Facturas de Proveedores

Este documento detalla el funcionamiento y la configuración requerida para la integración entre Databricks y Azure Data Factory en el proceso de extracción de facturas.

## Flujo del Proceso
El proceso de integración sigue la siguiente secuencia de ejecución:
1. **Invocación desde Databricks:** El script en Databricks (`10_get_supplier_invoice.py`) actúa como el orquestador principal. Tras autenticarse en Azure mediante un Service Principal, Databricks invoca la API REST de Azure Management para **lanzar la ejecución del pipeline** en Azure Data Factory (ADF).
2. **Ejecución del Pipeline (ADF):** Azure Data Factory recibe la petición, lee los parámetros (ej. el ID del proveedor) y ejecuta el pipeline (`pl_sap_odata_z_sb_buzon_facturas`). Durante esta ejecución, ADF se conecta al backend de SAP a través de un Integration Runtime local y recolecta los datos.
3. **Obtención y Retorno de Resultados:** Mientras el pipeline se ejecuta, Databricks realiza consultas periódicas (*polling*) para monitorear su estado. Una vez que el pipeline finaliza con éxito, **Databricks consulta la salida (output) del pipeline** (específicamente, el resultado de la actividad web) y **devuelve** el objeto JSON final con la información de las facturas para su posterior uso en el CDU.

### Diagrama de Secuencia

```mermaid
sequenceDiagram
    participant DBK as Databricks<br>(10_get_supplier_invoice.py)
    participant Azure as Azure API
    participant ADF as Azure Data Factory
    participant SAP as SAP S/4HANA<br>(vía Integration Runtime)

    DBK->>Azure: Autenticación (Service Principal / Managed Identity)
    Azure-->>DBK: Token de Acceso OAuth2
    DBK->>ADF: 1. Trigger Pipeline (parámetro: supplier)
    activate ADF
    
    ADF->>SAP: 2. Consulta OData (InvoiceStatus)
    SAP-->>ADF: Respuesta JSON de facturas
    
    loop Polling
        DBK->>ADF: Consultar estado de ejecución
        ADF-->>DBK: Status (In Progress)
    end
    
    ADF-->>DBK: Status (Succeeded)
    deactivate ADF
    
    DBK->>ADF: 3. Extraer Output de Actividad (web_get_invoice)
    ADF-->>DBK: Payload JSON
    Note over DBK: Retorna el objeto JSON final<br>para consumo dentro del CDU
```

## Archivos Analizados
1. `10_get_supplier_invoice.py` (Script de orquestación en Databricks)
2. `pl_sap_odata_z_sb_buzon_facturas.json` (Definición del Pipeline en Azure Data Factory)

---

## 1. Script en Databricks (`10_get_supplier_invoice.py`)
Este script en Python se encarga de autenticarse en Azure, iniciar la ejecución del pipeline de Azure Data Factory (ADF) a través de su API REST, hacer un "polling" del estado hasta que termine, y recolectar los resultados del pipeline (el cuerpo de la respuesta de la actividad web).

> ℹ️ **NOTA: Uso de Parámetros de Prueba (Proveedor)**
> Actualmente, en el script se invoca al pipeline pasando parámetros definidos en el `payload`. Se está enviando un **proveedor de prueba** con el valor `"53378"` (`"supplier": "53378"`).
> Es fundamental tener en cuenta que **este parámetro será proporcionado dinámicamente por la solución que se desarrollará en el CDU**, por lo que dejará de estar fijado en el código en el futuro.

---

## 2. Pipeline de ADF (`pl_sap_odata_z_sb_buzon_facturas.json`)
Este archivo JSON define el pipeline de Azure Data Factory que se encarga de conectarse al backend de SAP (vía OData) para consultar el estado de las facturas (`InvoiceStatus`).

### Configuración Previa Necesaria
Para que este pipeline y la integración funcionen correctamente, se requiere configurar previamente ciertos componentes de infraestructura en Azure. Esta configuración está presente en el entorno actual y **deberá replicarse y actualizarse al pasar a Producción**:

> ❗ **IMPORTANTE:**
> - **Integration Runtime:** 
>   El pipeline utiliza un Integration Runtime con el nombre `integrationRuntimeEESAP` (propiedad `connectVia`). Esto es vital para tener conectividad hacia la máquina SAP en la red interna (`vhnvsn4dci.sap.navantia.es:44300`). En producción, se debe disponer de un Integration Runtime con permisos y visibilidad hacia el SAP productivo.
>
> - **Linked Service (Azure Key Vault):** 
>   La autenticación hacia SAP no almacena la contraseña directamente en el pipeline, sino que se apoya en un Linked Service hacia Azure Key Vault llamado `akv_data_desa`. En producción, este Linked Service deberá apuntar al Azure Key Vault del entorno productivo (`akv_data_prod`).
>
> - **Credenciales en Key Vault:** 
>   La actividad utiliza autenticación `Basic` con el usuario `E5075CDVN` y obtiene la contraseña accediendo al secreto `sap-s4hana` (versión actual: `6dbd7b2c55e54a8e91cb560d8d148aa5`). Al pasar a producción, el secreto, la versión y el usuario deberán corresponderse con los entornos definitivos.

### Configuración del Service Principal (Tokens)
Para que el script `10_get_supplier_invoice.py` tenga los permisos suficientes para interactuar con la Management API de Azure y ejecutar el pipeline, se emplea un **Service Principal (App Registration)**.

En la configuración actual, se utilizan los siguientes parámetros para obtener el token `OAuth2`:
- **Tenant ID:** `540e01f8-335d-43ec-b511-d1c2789763e4`
- **Client ID:** `9b29ff6c-0196-47af-b3a9-d0dca76edce8`
- **Client Secret:** `dato_almacenado_en_key_vault`

> ⚠️ **ADVERTENCIA: Consideraciones para Producción**
> Aunque en la configuración actual de desarrollo se utilizan credenciales directas de un Service Principal, **al pasar a producción se utilizará una Managed Identity (Identidad Administrada)**. Databricks operará bajo una Managed Identity que tendrá los permisos necesarios asignados sobre el Azure Data Factory del entorno productivo, eliminando así la necesidad de gestionar y configurar explícitamente el Tenant ID, Client ID y Client Secret en el código.
