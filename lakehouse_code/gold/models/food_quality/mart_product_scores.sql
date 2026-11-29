-- A full rebuild on purpose: it joins two food_core tables that a failed
-- food_core run can leave out of step. An incremental merge would move its
-- cursor past products whose dimension row was missing or stale, and no later
-- run would read them again; a rebuild repairs them on the next run.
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
