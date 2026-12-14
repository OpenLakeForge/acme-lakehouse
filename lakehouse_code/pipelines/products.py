from __future__ import annotations

from openlakeforge_runtime.code_location import ProductOverrides
from openlakeforge_runtime.product_dagster import ProductCadence

# A product needs an entry only to depart from its defaults, which the descriptors already supply: its job is built
# from governance.yml, its inputs from the dbt and Floe projects, and without a cadence its PROD schedule is daily at
# 03:00 UTC and ships STOPPED. Only PROD carries schedules; DEV stays manual.
# Each *_core product owns the facts and dimensions its domain's marts read, so it runs first: a reading product's dbt
# step fails when the model it reads has never been built or its owner is still running.
# Every schedule runs in PROD on deploy (enabled_in_prod=True), because a product's `sla` in governance.yml is judged
# only while its schedule runs: a stopped schedule reads `not_applicable`. Each cron here is the `availability.schedule`
# of that product's `sla`; change both together. Each run calls a public service once a day: Open Food Facts within its
# page budget, RNAcentral within `max_rows_per_run`. Set enabled_in_prod=False to ship a schedule STOPPED again.
# The flag sets the default status only: a status set in the Dagster UI wins, and a deploy keeps it, until Dagster's
# "reset to default schedule status" action clears it.
PRODUCTS: dict[str, ProductOverrides] = {
    "food_core": ProductOverrides(cadence=ProductCadence(cron="0 2 * * *", enabled_in_prod=True)),
    "food_quality": ProductOverrides(cadence=ProductCadence(cron="0 3 * * *", enabled_in_prod=True)),
    "rna_core": ProductOverrides(cadence=ProductCadence(cron="30 2 * * *", enabled_in_prod=True)),
    "rna_catalog": ProductOverrides(cadence=ProductCadence(cron="30 3 * * *", enabled_in_prod=True)),
}
