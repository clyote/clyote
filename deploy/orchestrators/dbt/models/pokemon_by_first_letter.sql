select
    substr(name, 1, 1) as first_letter,
    count(*) as pokemon
from {{ ref('stg_pokemon') }}
group by 1
