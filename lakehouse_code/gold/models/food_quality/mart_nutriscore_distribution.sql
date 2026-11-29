-- A full rebuild on purpose: a grade's share depends on every product, so
-- merging only the changed products would leave the other grades' shares stale.
select
    fct_product_nutrition.nutriscore_grade,
    dim_nutriscore_grade.grade_rank,
    count(*) as products,
    cast(round(100.0 * count(*) / sum(count(*)) over (), 2) as double) as share_pct,
    avg(fct_product_nutrition.sugars_100g) as avg_sugars_100g
from {{ ref('fct_product_nutrition') }} as fct_product_nutrition
join {{ ref('dim_nutriscore_grade') }} as dim_nutriscore_grade
    on fct_product_nutrition.nutriscore_grade = dim_nutriscore_grade.nutriscore_grade
group by fct_product_nutrition.nutriscore_grade, dim_nutriscore_grade.grade_rank
