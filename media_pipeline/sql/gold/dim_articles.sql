-- Hard-deleted articles are removed. Soft-deleted ones stay as status 'deleted'.
with tags as (
    select b.article_id, list(t.name order by t.name) as tags
    from bronze.article_tags as b
    inner join bronze.tags as t
        on b.tag_id = t.id
    group by b.article_id
)

, primary_category as (
    select b.article_id, c.category_name, c.parent_category_name
    from bronze.article_categories as b
    inner join silver.std_categories as c
        on b.category_id = c.category_id
    where b.is_primary
)

select
    a.article_id
    , a.title
    , a.word_count
    , a.reading_minutes
    , a.article_status
    , coalesce(au.canonical_author_id, -1) as author_key
    , c.category_name
    , c.parent_category_name
    , coalesce(t.tags, []) as tags
    , a.is_published_before_created
    , a.published_at
    , (a.published_at at time zone 'Asia/Jakarta')::date as published_date_wib
    , a.created_at
    , a.updated_at
    , a.deleted_at
from silver.std_articles as a
anti join silver.cdc_article_hard_deletes as h
    on a.article_id = h.article_id
left join silver.std_authors as au
    on a.author_id = au.author_id
left join primary_category as c
    on a.article_id = c.article_id
left join tags as t
    on a.article_id = t.article_id
