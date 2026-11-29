-- NOVA has four groups. A group a loaded product carries outside them still
-- gets a row, so the fact's relationships test holds; its label says so and
-- names the group, so labels stay unique.
-- A full rebuild on purpose: a handful of rows.
with scale (nova_group, nova_label) as (
    values
        (cast(1 as bigint), 'Unprocessed or minimally processed foods'),
        (cast(2 as bigint), 'Processed culinary ingredients'),
        (cast(3 as bigint), 'Processed foods'),
        (cast(4 as bigint), 'Ultra-processed food and drink products')
),

known_groups as (
    select nova_group from scale
    union
    select nova_group from {{ source('food', 'products') }} where nova_group is not null
)

select
    known_groups.nova_group,
    coalesce(scale.nova_label, 'Outside the NOVA classification (' || cast(known_groups.nova_group as varchar) || ')') as nova_label,
    known_groups.nova_group = 4 as is_ultra_processed
from known_groups
left join scale on known_groups.nova_group = scale.nova_group
