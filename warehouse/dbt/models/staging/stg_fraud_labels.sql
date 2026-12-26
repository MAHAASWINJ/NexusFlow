select order_id, customer_id, is_fraud, transaction_ts, label_ts
from {{ source('raw', 'fraud_labels') }}
