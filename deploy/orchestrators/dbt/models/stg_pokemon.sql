select
    name,
    url,
    _clyote_loaded_at as loaded_at
from {{ source('clyote', 'pokemon') }}
