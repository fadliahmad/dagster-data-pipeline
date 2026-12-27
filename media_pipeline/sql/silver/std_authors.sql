with cleaned as (
    select
        id as author_id
        , array_to_string(list_transform(string_split(lower(regexp_replace(trim(name), '\s+', ' ', 'g')), ' '), lambda w: upper(w[1]) || w[2:]), ' ') as author_name
        , nullif(lower(trim(email)), '') as email
        , author_type
        , created_at
        , updated_at
        , deleted_at
    from bronze.authors
)

select
    *
    -- The same person registered twice shares an email. Keep the oldest id.
    , case when email is null then author_id else min(author_id) over (partition by email) end as canonical_author_id
from cleaned
