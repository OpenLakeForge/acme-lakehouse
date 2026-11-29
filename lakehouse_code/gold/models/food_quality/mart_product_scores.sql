-- Incremental: each run merges only the products food_core changed since this
-- table's newest row. `olf product run --full-refresh` rebuilds it.
{{ config(materialized='incremental', unique_key='code', incremental_strategy='merge') }}

select
    fct_product_nutrition.code,
    dim_food_product.product_name,
    dim_food_product.brands,
    fct_product_nutrition.nutriscore_grade,
    fct_product_nutrition.nova_group,
    fct_product_nutrition.energy_kcal_100g,
    fct_product_nutrition.sugars_100g,
    fct_product_nutrition.salt_100g,
    fct_product_nutrition.sugar_level,
    fct_product_nutrition.last_modified_t,
    fct_product_nutrition.last_modified_at
from {{ ref('fct_product_nutrition') }} as fct_product_nutrition
join {{ ref('dim_food_product') }} as dim_food_product on fct_product_nutrition.code = dim_food_product.code
{% if is_incremental() %}
where fct_product_nutrition.last_modified_t > (select coalesce(max(last_modified_t), 0) from {{ this }})
{% endif %}
