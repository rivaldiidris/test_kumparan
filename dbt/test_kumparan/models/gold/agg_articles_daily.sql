select
    d.date_day,
    d.year,
    d.quarter,
    d.month,
    d.month_name,
    count(*)                                              as published_count,
    count(*) filter (where f.deleted_at is null
                       and f.is_hard_deleted = false)     as active_count,
    count(*) filter (where f.deleted_at is not null
                       and f.is_hard_deleted = false)     as soft_deleted_count,
    count(*) filter (where f.is_hard_deleted = true)      as hard_deleted_count,
    count(distinct f.author_id)                           as distinct_authors,
    round(avg(f.content_length), 1)                       as avg_content_length
from {{ ref('fact_articles') }} f
join {{ ref('dim_date') }} d
    on f.published_date_hour_key = d.date_hour_key
group by 1, 2, 3, 4, 5
order by d.date_day