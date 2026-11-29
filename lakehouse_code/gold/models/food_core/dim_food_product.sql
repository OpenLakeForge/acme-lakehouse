-- Incremental: each run merges only the products Silver changed since this
-- table's newest row. `olf product run --full-refresh` rebuilds it.
{{ config(materialized='incremental', unique_key='code', incremental_strategy='merge') }}

select
    code,
    product_name,
    brands,
    categories,
    last_modified_t,
    last_modified_at
from {{ source('food', 'products') }}
{% if is_incremental() %}
where last_modified_t > (select coalesce(max(last_modified_t), 0) from {{ this }})
{% endif %}
