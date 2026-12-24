-- One row of yes/no answers. SQLCheckOperator fails the task if any of them is false.
SELECT
    NOT EXISTS (
        SELECT FROM ref.location_xref AS x
        WHERE x.active
          AND NOT EXISTS (SELECT FROM ref.locations AS l WHERE l.location_id = x.location_id AND l.active)
    ) AS every_code_belongs_to_a_location,
    NOT EXISTS (
        SELECT FROM ref.locations AS l
        WHERE l.active
          AND NOT EXISTS (
              SELECT FROM ref.location_xref AS x
              WHERE x.location_id = l.location_id AND x.code_system = 'TAF' AND x.active
          )
    ) AS every_location_has_a_taf_code,
    NOT EXISTS (
        SELECT FROM ref.locations WHERE active AND kind = 'YARD' AND classification_tracks IS NULL
    ) AS every_yard_knows_its_tracks
