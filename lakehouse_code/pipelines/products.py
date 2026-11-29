from __future__ import annotations

from openlakeforge_runtime.code_location import ProductOverrides
from openlakeforge_runtime.product_dagster import ProductCadence

# A product needs an entry only to depart from its defaults, which the descriptors already supply: its job is built
# from governance.yml, its inputs from the dbt and Floe projects, and without a cadence its PROD schedule is daily at
# 03:00 UTC and ships STOPPED. Every schedule here ships STOPPED too, because each run calls a public service; set
# enabled_in_prod=True to have PROD run it on deploy.
# Each *_core product owns the facts and dimensions its domain's marts read, so it runs first: a reading product's dbt
# step fails when the model it reads has never been built or its owner is still running.
PRODUCTS: dict[str, ProductOverrides] = {
    "food_core": ProductOverrides(cadence=ProductCadence(cron="0 2 * * *")),
    "food_quality": ProductOverrides(cadence=ProductCadence(cron="0 3 * * *")),
    "rna_core": ProductOverrides(cadence=ProductCadence(cron="30 2 * * *")),
    "rna_catalog": ProductOverrides(cadence=ProductCadence(cron="30 3 * * *")),
}
