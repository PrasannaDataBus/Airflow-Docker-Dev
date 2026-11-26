"""
Airflow Datasets for the GCP MarTech Analytics Warehouse.

Single source of truth for the Bronze (raw) tables that link extract DAGs
to dbt mart DAGs:
  - an extract DAG lists the table it loads in its task `outlets`
  - a mart DAG lists the tables it needs in its `schedule`
Airflow then starts the mart DAG only after ALL of those tables have been
updated successfully - no fixed clock time, no race with the extracts.

URIs follow bigquery://<project>/<dataset>/<table>. They are logical
identifiers used by Airflow only (each Airflow instance tracks its own
events), so Dev and Prod use the same names.

This file contains no DAG; Airflow parses it and moves on.
"""

from airflow.datasets import Dataset

_RAW = "bigquery://gcp-martech-analytics/marketing_raw"

# --- Google Ads ---
GOOGLE_ADS_PERFORMANCE_RAW = Dataset(f"{_RAW}/google_ads_performance_raw")
GOOGLE_ADS_CAMPAIGN_DIM = Dataset(f"{_RAW}/google_ads_campaign_dim")
GOOGLE_ADS_CAMPAIGN_PERFORMANCE_RAW = Dataset(f"{_RAW}/google_ads_campaign_performance_raw")
GOOGLE_ADS_CONVERSION_ACTION_RAW = Dataset(f"{_RAW}/google_ads_conversion_action_raw")
GOOGLE_ADS_AGE_RANGE_RAW = Dataset(f"{_RAW}/google_ads_age_range_raw")
GOOGLE_ADS_GENDER_RAW = Dataset(f"{_RAW}/google_ads_gender_raw")
GOOGLE_ADS_SEARCH_TERMS_RAW = Dataset(f"{_RAW}/google_ads_search_terms_raw")
GOOGLE_ADS_USER_LOCATION_CONVERSIONS_RAW = Dataset(f"{_RAW}/google_ads_user_location_conversions_raw")

# --- Meta Ads ---
META_ADS_PERFORMANCE_RAW = Dataset(f"{_RAW}/meta_ads_performance_raw")
META_ADS_CAMPAIGN_DIM = Dataset(f"{_RAW}/meta_ads_campaign_dim")
META_ADS_CONVERSION_ACTION_RAW = Dataset(f"{_RAW}/meta_ads_conversion_action_raw")
META_ADS_AGE_GENDER_RAW = Dataset(f"{_RAW}/meta_ads_age_gender_raw")
META_ADS_COUNTRY_RAW = Dataset(f"{_RAW}/meta_ads_country_raw")

# --- CRM ---
CRM_CONVERSIONS_RAW = Dataset(f"{_RAW}/crm_conversions_raw")