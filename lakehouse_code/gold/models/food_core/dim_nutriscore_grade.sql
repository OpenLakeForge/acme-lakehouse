-- The grades Open Food Facts lists in its facet and every grade a loaded
-- product carries, so a grade the scale below does not know yet still gets a
-- row and the fact's relationships test holds; its rank is then null. A full
-- rebuild on purpose: a handful of rows, and the facet is replaced every run.
with scale (nutriscore_grade, grade_rank, grade_description) as (
    values
        ('a', 1, 'Best nutritional quality on the Nutri-Score scale.'),
        ('b', 2, 'Good nutritional quality.'),
        ('c', 3, 'Average nutritional quality.'),
        ('d', 4, 'Poor nutritional quality.'),
        ('e', 5, 'Lowest nutritional quality on the Nutri-Score scale.'),
        ('unknown', cast(null as integer), 'Not graded: Open Food Facts lacks the data to compute a grade.'),
        ('not-applicable', cast(null as integer), 'Not graded: the Nutri-Score does not apply to the product category.')
),

facet as (
    select
        grade as nutriscore_grade,
        products
    from {{ source('food', 'nutrition_grades') }}
),

grades as (
    select nutriscore_grade from scale
    union
    select nutriscore_grade from facet
    union
    select coalesce(nutriscore_grade, 'unknown') from {{ source('food', 'products') }}
)

select
    grades.nutriscore_grade,
    cast(scale.grade_rank as integer) as grade_rank,
    coalesce(scale.grade_description, 'A grade outside the known Nutri-Score scale.') as grade_description,
    facet.products as world_product_count
from grades
left join scale on grades.nutriscore_grade = scale.nutriscore_grade
left join facet on grades.nutriscore_grade = facet.nutriscore_grade
