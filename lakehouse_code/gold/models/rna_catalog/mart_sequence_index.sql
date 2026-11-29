-- Incremental: each run merges only the sequences rna_core added past this
-- table's highest id. `olf product run --full-refresh` rebuilds it.
{{ config(materialized='incremental', unique_key='urs', incremental_strategy='merge') }}

select
    id,
    urs,
    length,
    length_band,
    md5,
    created_at
from {{ ref('fct_sequences') }}
{% if is_incremental() %}
where id > (select coalesce(max(id), 0) from {{ this }})
{% endif %}
