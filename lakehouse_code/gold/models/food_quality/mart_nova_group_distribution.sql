-- A full rebuild on purpose: a group's share depends on every product, so
-- merging only the changed products would leave the other groups' shares stale.
select
    coalesce(dim_nova_group.nova_label, 'Not classified') as nova_label,
    fct_product_nutrition.nova_group,
    count(*) as products,
    cast(round(100.0 * count(*) / sum(count(*)) over (), 2) as double) as share_pct,
    avg(fct_product_nutrition.sugars_100g) as avg_sugars_100g,
    avg(fct_product_nutrition.salt_100g) as avg_salt_100g
from {{ ref('fct_product_nutrition') }} as fct_product_nutrition
left join {{ ref('dim_nova_group') }} as dim_nova_group on fct_product_nutrition.nova_group = dim_nova_group.nova_group
group by coalesce(dim_nova_group.nova_label, 'Not classified'), fct_product_nutrition.nova_group
