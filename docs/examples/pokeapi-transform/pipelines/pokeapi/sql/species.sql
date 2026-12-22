-- One row for each species, numbered from the address PokeAPI gives it. The addresses from 10001
-- on are other forms of a species, not species.
SELECT CAST(split_part(url, '/', 7) AS BIGINT) AS id, name
FROM pokemon
WHERE CAST(split_part(url, '/', 7) AS BIGINT) < 10000
