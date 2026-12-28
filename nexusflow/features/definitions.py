"""Feast entities, feature views and feature services. Sources are the dbt feature tables."""

from __future__ import annotations

from datetime import timedelta

from feast import Entity, FeatureService, FeatureView, Field, ValueType
from feast.infra.offline_stores.contrib.postgres_offline_store.postgres_source import PostgreSQLSource
from feast.types import Float64, Int64, String

customer = Entity(
    name="customer", join_keys=["customer_id"], value_type=ValueType.STRING, description="Shop customer (C000001 ...)"
)

PURCHASE_FEATURES = [
    "sessions_1d",
    "views_1d",
    "cart_additions_1d",
    "sessions_7d",
    "views_7d",
    "searches_7d",
    "cart_additions_7d",
    "cart_removals_7d",
    "checkouts_7d",
    "purchases_7d",
    "sessions_30d",
    "views_30d",
    "purchases_30d",
    "failed_payments_30d",
    "spend_30d_usd",
    "purchases_to_date",
    "days_since_last_purchase",
    "tenure_days",
    "cart_rate_7d",
]
_FLOAT = {"spend_30d_usd", "cart_rate_7d"}

customer_activity = FeatureView(
    name="customer_activity",
    entities=[customer],
    ttl=timedelta(days=2),  # a snapshot older than two days is treated as missing
    schema=[Field(name=f, dtype=Float64 if f in _FLOAT else Int64) for f in PURCHASE_FEATURES],
    source=PostgreSQLSource(
        name="feat_customer_daily", query="SELECT * FROM features.feat_customer_daily", timestamp_field="feature_ts"
    ),
    online=True,
    description="Point-in-time activity aggregates (1/7/30 days, to date), from dbt feat_customer_daily.",
    tags={"owner": "data-platform", "model": "purchase-propensity"},
)

PROFILE_FEATURES = {
    "events_to_date": Int64,
    "purchases_to_date": Int64,
    "avg_purchase_usd": Float64,
    "max_purchase_usd": Float64,
    "failed_payments_7d": Int64,
    "countries_to_date": Int64,
    "tenure_days": Int64,
    "home_country": String,
    "usual_device": String,
    "usual_payment_method": String,
}

customer_profile = FeatureView(
    name="customer_profile",
    entities=[customer],
    ttl=timedelta(days=2),
    schema=[Field(name=f, dtype=t) for f, t in PROFILE_FEATURES.items()],
    source=PostgreSQLSource(
        name="feat_customer_profile", query="SELECT * FROM features.feat_customer_profile", timestamp_field="feature_ts"
    ),
    online=True,
    description="Point-in-time customer history for fraud scoring, from dbt feat_customer_profile.",
    tags={"owner": "data-platform", "model": "fraud-detector"},
)

edit_user = Entity(
    name="edit_user", join_keys=["user_id"], value_type=ValueType.STRING, description="Wiki author (hash)"
)
edit_page = Entity(name="edit_page", join_keys=["page_id"], value_type=ValueType.STRING, description="Wiki page")

EDIT_USER_FEATURES = {
    "user_edits_24h": Int64,
    "user_new_pages_24h": Int64,
    "user_page_hours_24h": Int64,
    "user_active_hours_24h": Int64,
    "user_avg_abs_bytes_24h": Float64,
    "user_shrinking_share_24h": Float64,
}
EDIT_PAGE_FEATURES = {
    "page_edits_24h": Int64,
    "page_unregistered_edits_24h": Int64,
    "page_editor_hours_24h": Int64,
    "page_active_hours_24h": Int64,
    "page_abs_bytes_24h": Int64,
}


def _edit_view(name: str, entity: Entity, table: str, features: dict, description: str) -> FeatureView:
    return FeatureView(
        name=name,
        entities=[entity],
        ttl=timedelta(hours=24),  # older activity is no recent activity
        schema=[Field(name=f, dtype=t) for f, t in features.items()],
        source=PostgreSQLSource(name=table, query=f"SELECT * FROM features.{table}", timestamp_field="feature_ts"),
        online=True,
        description=description,
        tags={"owner": "data-platform", "model": "edit-revert-risk"},
    )


edit_user_activity = _edit_view(
    "edit_user_activity", edit_user, "feat_edit_user_hourly", EDIT_USER_FEATURES, "An author's edits in the last 24 h."
)
edit_page_activity = _edit_view(
    "edit_page_activity", edit_page, "feat_edit_page_hourly", EDIT_PAGE_FEATURES, "Edits to a page in the last 24 h."
)

SHOPIFY_FEATURES = {
    "orders_30d": Int64,
    "orders_to_date": Int64,
    "paid_30d": Float64,
    "paid_to_date": Float64,
    "refunded_to_date": Float64,
    "failed_payments_30d": Int64,
    "days_since_last_order": Int64,
    "tenure_days": Int64,
}
# Empty until a Shopify store is connected. No model uses it yet: that needs real order history to learn from.
shopify_customer_activity = FeatureView(
    name="shopify_customer_activity",
    entities=[customer],
    ttl=timedelta(days=2),
    schema=[Field(name=f, dtype=t) for f, t in SHOPIFY_FEATURES.items()],
    source=PostgreSQLSource(
        name="feat_shopify_customer_daily",
        query="SELECT * FROM features.feat_shopify_customer_daily",
        timestamp_field="feature_ts",
    ),
    online=True,
    description="Order history of the Shopify store's customers, from dbt feat_shopify_customer_daily.",
    tags={"owner": "data-platform", "source": "shopify"},
)

purchase_model_v1 = FeatureService(name="purchase_model_v1", features=[customer_activity])
fraud_model_v1 = FeatureService(name="fraud_model_v1", features=[customer_profile])

shopify_customers_v1 = FeatureService(name="shopify_customers_v1", features=[shopify_customer_activity])
edit_model_v1 = FeatureService(name="edit_model_v1", features=[edit_user_activity, edit_page_activity])

OBJECTS = [
    customer, customer_activity, customer_profile, purchase_model_v1, fraud_model_v1,
    edit_user, edit_page, edit_user_activity, edit_page_activity, edit_model_v1,
    shopify_customer_activity, shopify_customers_v1,
]  # fmt: skip
