# Databricks notebook source
# MAGIC %md
# MAGIC # Control de Calidad: Mismatch de Nombres de Entidades
# MAGIC Este script compara los nombres ingresados manualmente en `silver.compliance.factiva_master_entity` 
# MAGIC contra los nombres oficiales proveídos por los diccionarios de Factiva (`taxonomy_companies_extended` y `taxonomy_executives`).

# COMMAND ----------

import pyspark.sql.functions as F

# 1. Leer las tablas de Silver
# Nota: La tabla maestra de entidades se llama factiva_master_entity en lugar de entity_code
df_master = spark.table("silver.compliance.factiva_master_entity")
df_comp = spark.table("silver.compliance.taxonomy_companies_extended_dedup")
df_exec = spark.table("silver.compliance.taxonomy_executives_dedup")

# 2. Preparar los Nombres Válidos de EMPRESAS
# Agrupamos por código (coalesce entre code y company_code por seguridad)
# Extraemos name y company_name para tener todas las opciones posibles de coincidencia
df_comp_norm = df_comp.select(
    F.coalesce(F.col("code"), F.col("company_code")).alias("factiva_code"),
    F.trim(F.lower(F.col("name"))).alias("name_1"),
    F.trim(F.lower(F.col("company_name"))).alias("name_2")
)

df_comp_grouped = df_comp_norm.groupby("factiva_code").agg(
    F.flatten(F.collect_list(F.array(F.col("name_1"), F.col("name_2")))).alias("valid_names_comp")
)

# 3. Preparar los Nombres Válidos de EJECUTIVOS
df_exec_norm = df_exec.select(
    F.col("executive_factiva_code").alias("factiva_code"),
    F.trim(F.lower(F.col("full_name"))).alias("name_1")
)

df_exec_grouped = df_exec_norm.groupby("factiva_code").agg(
    F.collect_list("name_1").alias("valid_names_exec")
)

# 4. Unificar la Taxonomía
df_tax_all = df_comp_grouped.join(df_exec_grouped, on="factiva_code", how="outer")

# Concatenamos los arrays de empresas y ejecutivos en una sola lista gigante por factiva_code
df_tax_all = df_tax_all.withColumn(
    "all_valid_names",
    F.expr("concat(coalesce(valid_names_comp, array()), coalesce(valid_names_exec, array()))")
)

# Limpiamos nulos y vacíos del array para que el array_contains funcione perfecto
df_tax_all = df_tax_all.withColumn(
    "all_valid_names", 
    F.expr("filter(all_valid_names, x -> x is not null and x != '')")
)

# 5. Cruzar contra la Tabla Maestra
# Se hace el cruce por factiva_code y se evalúa si el entity_name limpio existe dentro del array de la taxonomía
df_control = df_master.join(
    df_tax_all,
    on="factiva_code",
    how="left"
).withColumn(
    "master_name_clean", F.trim(F.lower(F.col("entity_name")))
).withColumn(
    "has_match",
    F.expr("array_contains(all_valid_names, master_name_clean)")
)

# 6. Filtrar y Mostrar solo las Discrepancias
# Nos quedamos con los que "has_match" sea False (no coincidió el nombre) 
# o Nulo (el código no existe en la taxonomía)
df_mismatches = df_control.filter((F.col("has_match") == False) | (F.col("has_match").isNull())).select(
    "entity_type",
    "factiva_code",
    F.col("entity_name").alias("nombre_ingresado_manualmente"),
    F.col("all_valid_names").alias("nombres_oficiales_factiva"),
    F.when(F.col("has_match").isNull(), "Código No Existe en Taxonomía")
     .otherwise("Mismach de Nombre").alias("motivo_error")
).orderBy("entity_type", "nombre_ingresado_manualmente")

# Mostrar resultado para revisión humana
display(df_mismatches)
