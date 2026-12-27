select
    comment_id
    , article_id
    , user_id
    , parent_comment_id
    , is_reply
    , deleted_at is not null as is_deleted
    , created_at
    , (created_at at time zone 'Asia/Jakarta')::date as commented_date_wib
from silver.std_comments
