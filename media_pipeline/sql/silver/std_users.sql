-- Name and email stop in bronze. Nothing after this layer identifies a reader.
select
    id as user_id
    , case lower(trim(gender))
        when 'male' then 'male'
        when 'm' then 'male'
        when 'laki-laki' then 'male'
        when 'female' then 'female'
        when 'f' then 'female'
        when 'perempuan' then 'female'
        else 'unknown'
    end as gender
    , case when birth_year between 1920 and year(current_date) - 10 then birth_year end as birth_year
    , nullif(array_to_string(list_transform(string_split(lower(regexp_replace(trim(city), '\s+', ' ', 'g')), ' '), lambda w: upper(w[1]) || w[2:]), ' '), '') as city
    , created_at
    , deleted_at
from bronze.users
