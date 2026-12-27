select
    a.article_id
    , a.title
    , a.author_id
    , a.updated_at as last_seen_updated_at
from silver.std_articles as a
anti join bronze.article_ids as s
    on a.article_id = s.id
