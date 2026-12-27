select
    author_id as author_key
    , author_name
    , author_type
    , deleted_at is not null as is_deleted
from silver.std_authors
where author_id = canonical_author_id

union all

-- Target for articles whose author row no longer exists.
select -1, 'Unknown', 'unknown', false
