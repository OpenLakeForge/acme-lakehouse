-- Incremental: each run merges only the products Silver changed since this
-- table's newest row. `olf product run --full-refresh` rebuilds it.
{{ config(materialized='incremental', unique_key='code', incremental_strategy='merge') }}

select
    code,
    -- A product Open Food Facts has not graded carries no grade. It counts as
    -- 'unknown', a row dim_nutriscore_grade always holds, so the join keeps it.
    coalesce(nutriscore_grade, 'unknown') as nutriscore_grade,
    nova_group,
    energy_kcal_100g,
    sugars_100g,
    salt_100g,
    -- The UK front-of-pack thresholds for total sugars per 100 g of food.
    case
        when sugars_100g is null then 'unknown'
        when sugars_100g > 22.5 then 'high'
        when sugars_100g > 5 then 'medium'
        else 'low'
    end as sugar_level,
    last_modified_t,
    last_modified_at
from {{ source('food', 'products') }}
{% if is_incremental() %}
where last_modified_t > (select coalesce(max(last_modified_t), 0) from {{ this }})
{% endif %}
