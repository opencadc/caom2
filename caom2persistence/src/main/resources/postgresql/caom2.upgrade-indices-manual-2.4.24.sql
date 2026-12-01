-- to modify this file with a specific <schema>, try:
-- cat caom2.upgrade-indices-manual-2.4.24.sql | sed 's/<schema>/caom2/g' > doit.sql

-- index support for ObsCore query patterns
create index i_plane_dpt
    on <schema>.Plane (dataProductType)
;
analyze <schema>.Plane (dataProductType);

create index i_plane_calib
    on <schema>.Plane (calibrationLevel)
;
analyze <schema>.Plane (calibrationLevel);

-- these are no longer justified; removed from caom2.extra_indices
drop index if exists <schema>.i_collection_instrument;
drop index if exists <schema>.i_telescope_instrument;
drop index if exists <schema>.i_instrument_pattern;
drop index if exists <schema>.i_bandpassName_pattern;
drop index if exists <schema>.i_provenance_runid;
drop index if exists <schema>.Plane_energy_irw;
drop index if exists <schema>.Plane_time_ibw;
