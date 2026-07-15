# Databricks notebook source
import sys
import os
from delta.tables import DeltaTable

sys.path.append(os.path.abspath(os.path.join(os.getcwd(), '../..')))
from lib.log_utils import get_logger
from lib.env_utils import resolve_env_catalog

logger = get_logger("compliance_create_tables")

try:
    dbutils.widgets.text("catalog_ops", "bronze")
except NameError:
    pass

catalog_ops = dbutils.widgets.get("catalog_ops") if 'dbutils' in globals() else "bronze"
catalog_gold = resolve_env_catalog("gold.", catalog_ops).rstrip('.')

logger.info("Asegurando esquema cdu_compliance...")
#spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_gold}.cdu_compliance")

tables_schema = {
    "alerts": [
        ("id", "STRING"), ("type", "STRING"), ("title", "STRING"), ("preview", "STRING"), 
        ("date", "STRING"), ("read", "STRING"), ("area", "STRING"), ("content", "STRING"), 
        ("user_id", "STRING"), ("news_article_id", "STRING")
    ],
    "blacklist_words": [
        ("id", "STRING"), ("blacklist_id", "STRING"), ("word", "STRING")
    ],
    "blacklists": [
        ("id", "STRING"), ("title", "STRING"), ("user_id", "STRING"), ("active", "BOOLEAN")
    ],
    "case_related_entities": [
        ("id", "STRING"), ("case_id", "STRING"), ("type", "STRING"), ("name", "STRING"), 
        ("relationship_with_navantia", "STRING"), ("aliases", "STRING")
    ],
    "cases": [
        ("id", "STRING"), ("type", "STRING"), ("name", "STRING"), ("relationship_with_navantia", "STRING"), 
        ("registration_date", "STRING"), ("last_modified_date", "STRING"), ("notifications_enabled", "STRING"), 
        ("aliases", "STRING"), ("user_id", "STRING"), ("status", "STRING"), ("themes", "STRING")
    ],
    "conversations": [
        ("id", "STRING"), ("role", "STRING"), ("text", "STRING"), ("generated_at", "STRING"), 
        ("conversation_id", "STRING"), ("user_id", "STRING")
    ],
    "map_alerts_black_list_words": [
        ("id", "STRING"), ("black_list_words_id", "STRING"), ("alert_id", "STRING")
    ],
    "map_alerts_related_entities": [
        ("id", "STRING"), ("case_related_entity_id", "STRING"), ("alert_id", "STRING")
    ],
    "map_alerts_cases": [
        ("id", "STRING"), ("case_id", "STRING"), ("alert_id", "STRING")
    ],
    "new_article_themes": [
        ("article_id", "STRING"), ("theme", "STRING")
    ],
    "news_articles": [
        ("id", "STRING"), ("headline", "STRING"), ("body", "STRING"), ("summary", "STRING"), 
        ("source", "STRING"), ("publish_date", "STRING"), ("author", "STRING"), ("words", "STRING"), 
        ("language", "STRING"), ("media", "STRING"), ("sentiment", "STRING"), ("is_trusted", "STRING"), 
        ("created_at", "STRING"), ("updated_at", "STRING"), ("keywords", "ARRAY<STRING>"), ("duplicate_of", "STRING")
    ],
    "users": [
        ("id", "STRING"), ("email", "STRING"), ("name", "STRING"), ("oid_entra_id", "STRING"), ("role", "STRING")
    ],
    "taxonomy_companies": [
        ("code", "STRING"), ("name", "STRING"), ("sedol", "STRING"), ("duns", "STRING"), 
        ("cusip", "STRING"), ("isin", "STRING"), ("company_code", "STRING"), ("code_status", "STRING"), 
        ("company_type_code", "STRING"), ("company_type_name", "STRING"), ("list_status", "STRING"), 
        ("company_name", "STRING"), ("newscoded_status", "STRING"), ("aliases", "STRING"), 
        ("auto_aliases", "STRING"), ("local_name", "STRING"), ("region_code", "STRING"), 
        ("region_name", "STRING"), ("iso2", "STRING"), ("iso3", "STRING"), ("primary_industry_code", "STRING"), 
        ("primary_industry_name", "STRING"), ("immediate_parent_code", "STRING"), ("ultimate_parent_code", "STRING"), 
        ("creation_datetime", "STRING"), ("modification_datetime", "STRING"), ("dj_ticker", "STRING"), 
        ("ticker", "STRING"), ("ticker_exchange", "STRING"), ("exchange", "STRING"), ("primary_exchange", "STRING"), 
        ("address_1", "STRING"), ("address_2", "STRING"), ("address_3", "STRING"), ("city", "STRING"), 
        ("state_province", "STRING"), ("postal_code", "STRING"), ("registration_id", "STRING"), ("primary_domain", "STRING")
    ],
    "taxonomy_executives": [
        ("executive_factiva_code", "STRING"), ("associated_company_factiva_code", "STRING"), ("full_name", "STRING"), 
        ("associated_company_name", "STRING"), ("company_ticker", "STRING"), ("last_name", "STRING"), 
        ("first_name", "STRING"), ("company_sales", "STRING"), ("company_employees", "STRING"), ("job_title", "STRING"), 
        ("news_coded_flag", "STRING")
    ],
    "notification_topics": [
        ("id", "STRING"), ("topic", "STRING"), ("active", "BOOLEAN"), ("created_at", "TIMESTAMP"), ("updated_at", "TIMESTAMP")
    ],
    "notification_recipients": [
        ("id", "STRING"), ("email", "STRING"), ("active", "BOOLEAN"), ("created_at", "TIMESTAMP"), ("updated_at", "TIMESTAMP")
    ],
    "news_insights": [
        ("id", "STRING"), ("article_id", "STRING"), ("insights", "STRING"), ("highlights", "STRING"), ("generated_at", "STRING")
    ],
    "news_history": [
        ("source_name", "STRING"), ("ingestion_datetime", "STRING"), ("currency_codes", "STRING"), 
        ("company_codes_association_ticker_exchange", "STRING"), ("title", "STRING"), ("snippet", "STRING"), 
        ("company_codes_lineage_ticker_exchange", "STRING"), ("an", "STRING"), ("company_codes_occur_ticker_exchange", "STRING"), 
        ("copyright", "STRING"), ("modification_date", "STRING"), ("industry_codes", "STRING"), ("language_code", "STRING"), 
        ("company_codes_ticker_exchange", "STRING"), ("region_of_origin", "STRING"), ("company_codes_relevance", "STRING"), 
        ("word_count", "STRING"), ("company_codes_about", "STRING"), ("byline", "STRING"), ("person_codes", "STRING"), 
        ("company_codes_lineage", "STRING"), ("body", "STRING"), ("publication_datetime", "STRING"), ("publication_date", "STRING"), 
        ("subject_codes", "STRING"), ("publisher_name", "STRING"), ("source_code", "STRING"), ("credit", "STRING"), 
        ("art", "STRING"), ("company_codes_association", "STRING"), ("document_type", "STRING"), ("modification_datetime", "STRING"), 
        ("company_codes", "STRING"), ("action", "STRING"), ("region_codes", "STRING"), ("market_index_codes", "STRING"), 
        ("company_codes_about_ticker_exchange", "STRING"), ("company_codes_occur", "STRING"), ("section", "STRING"), 
        ("company_codes_relevance_ticker_exchange", "STRING")
    ],
    "news_articles_read": [
        ("id", "STRING"), ("news_article_id", "STRING"), ("user_id", "STRING"), ("read_at", "TIMESTAMP")
    ]
}

from lib.common import create_delta_tables_from_schema

create_delta_tables_from_schema(
    spark=spark,
    catalog=catalog_gold,
    schema="cdu_compliance",
    tables_schema=tables_schema,
    logger=logger
)

logger.info("Todas las tablas delta han sido creadas/verificadas con exito.")
