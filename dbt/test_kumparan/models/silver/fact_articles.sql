{{
  config(
    materialized='incremental',
    unique_key='id',
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns',
    post_hook="
      update {{ this }} f
      set is_hard_deleted = true,
          deleted_at = now()
      where f.is_hard_deleted = false
        and not exists (
          select 1
          from {{ source('kumparan_source', 'articles') }} s
          where s.id = f.id
        )
    "
  )
}}

with raw_articles as (

    select
        id, author_id, title, content,
        published_at, created_at, updated_at, deleted_at
    from {{ source('kumparan_raw', 'articles') }}

    {% if is_incremental() %}
    where updated_at >= (
        select coalesce(max(updated_at), '1900-01-01'::timestamptz) from {{ this }}
    ) - interval '15 minutes'
    {% endif %}

)

select
    id,
    cast(to_char(published_at at time zone 'Asia/Jakarta', 'YYYYMMDDHH24') as bigint) as published_date_hour_key,
    author_id,
    title,
    length(content)  as content_length,  
    published_at,
    created_at,
    updated_at,
    deleted_at,                          
    false            as is_hard_deleted
from raw_articles