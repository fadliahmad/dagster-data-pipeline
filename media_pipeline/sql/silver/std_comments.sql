select
    id as comment_id
    , article_id
    , user_id
    , parent_comment_id
    , trim(body) as body
    , parent_comment_id is not null as is_reply
    , created_at
    , deleted_at
from bronze.comments
