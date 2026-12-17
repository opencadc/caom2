# caom2 schema database structure

The code in the caom2 InitDatabase class can create the complete structure from an empty `caom2`
schema. The version is tracked in the caom2.ModelVersion table and is updated to match the version
of this library when the last structure change was made. The code can only perform a single step
upgrade, but these have been infreqient enough that this is not normally a problem.

## caveats
The normal proceudre is that services and applications that can write to the caom2 database (torkeep
and icewind) check and perform an upgrade on startup. Some updates are not included in the automatic
execution and must be performed manually because they can take some time (delay service startup) and
could make the upgrade transaction too large. This is usually index creation or some kind of backfill
that has to modify many records. Example: caom2.upgrade-indices-manual-2.4.24.sql

## known issues
The `create index` statements in caom2.upgrade-indices-manual-2.4.24.sql do not match those in
caom2.extra_indices.sql (the latter only index non-NULL values) so create from scratch creates a slightly
different index than upgrade. The _upgrade_ is better, but there is no plan to fix this at this time.

