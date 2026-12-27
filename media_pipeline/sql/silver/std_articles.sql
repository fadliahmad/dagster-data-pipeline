with cleaned as (
    select
        *
        , regexp_replace(trim(title), '\s+', ' ', 'g') as clean_title
        , nullif(trim(regexp_replace(
            replace(replace(regexp_replace(content, '<[^>]+>', ' ', 'g'), '&nbsp;', ' '), '&amp;', '&')
            , '\s+', ' ', 'g'
        )), '') as content_text
    from bronze.articles
)

, counted as (
    select *, coalesce(len(string_split(content_text, ' ')), 0) as word_count
    from cleaned
)

select
    id as article_id
    -- All-caps titles become title case. Others keep their acronyms, such as DPRD.
    , case
        when clean_title = upper(clean_title)
            then array_to_string(
                list_transform(string_split(lower(clean_title), ' '), lambda w: upper(w[1]) || w[2:]), ' ')
        else clean_title
    end as title
    , content_text
    , word_count
    , ceil(word_count / 200)::integer as reading_minutes
    , author_id
    , case
        when deleted_at is not null then 'deleted'
        when published_at is null then 'draft'
        else 'published'
    end as article_status
    , coalesce(published_at < created_at, false) as is_published_before_created
    , published_at
    , created_at
    , updated_at
    , deleted_at
from counted
