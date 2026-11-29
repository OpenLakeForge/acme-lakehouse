-- A full rebuild on purpose: dim_expert_database is small and rebuilt whole
-- on every rna_core run, so there is no delta to merge.
select
    expert_database_id as id,
    database_name,
    is_active,
    num_sequences,
    num_organisms,
    last_import_date
from {{ ref('dim_expert_database') }}
