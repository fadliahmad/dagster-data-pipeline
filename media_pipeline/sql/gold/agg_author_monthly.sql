with published as (
    select
        date_trunc('month', published_date_wib)::date as month_wib
        , author_key
        , count(*) as articles_published
        , round(avg(word_count))::integer as avg_word_count
    from gold.dim_articles
    where article_status = 'published'
    group by all
)

, engagement as (
    select
        date_trunc('month', date_wib)::date as month_wib
        , author_key
        , sum(view_count)::bigint as view_count
        , sum(comment_count)::bigint as comment_count
    from gold.agg_article_daily
    group by all
)

select
    month_wib
    , author_key
    , d.author_name
    , d.author_type
    , coalesce(p.articles_published, 0) as articles_published
    , p.avg_word_count
    , coalesce(e.view_count, 0) as view_count
    , coalesce(e.comment_count, 0) as comment_count
from published as p
full join engagement as e
    using (month_wib, author_key)
inner join gold.dim_authors as d
    using (author_key)
