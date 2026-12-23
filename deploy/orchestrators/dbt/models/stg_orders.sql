select
    id,
    total,
    status,
    created_at,
    _clyote_loaded_at as loaded_at
from {{ source('clyote', 'orders') }}
