-- Geometry-oriented osm2pgsql comparison for osm-pbf-geometry.
--
-- This deliberately writes one row for every raw object, including untagged
-- objects. It stores ids, tags, and nullable EPSG:4326 geometry. Spatial indexes
-- and clustering are disabled so the measured import is geometry construction
-- plus PostgreSQL ingestion, rather than preparation for map-serving queries.

local table_options = {
    cluster = 'no',
    indexes = {},
}

local nodes = osm2pgsql.define_node_table('bench_nodes', {
    { column = 'tags', type = 'jsonb', not_null = true },
    { column = 'geom', type = 'point', projection = 4326 },
}, table_options)

local ways = osm2pgsql.define_way_table('bench_ways', {
    { column = 'tags', type = 'jsonb', not_null = true },
    { column = 'geom', type = 'geometry', projection = 4326 },
}, table_options)

local relations = osm2pgsql.define_relation_table('bench_relations', {
    { column = 'tags', type = 'jsonb', not_null = true },
    { column = 'geom', type = 'geometry', projection = 4326 },
}, table_options)

local polygon_keys = {
    'aeroway',
    'amenity',
    'building',
    'building:part',
    'golf',
    'harbour',
    'historic',
    'landuse',
    'man_made',
    'military',
    'natural',
    'office',
    'place',
    'power',
    'public_transport',
    'shop',
    'sport',
    'tourism',
    'water',
    'waterway',
    'wetland',
}

local function has_polygon_tags(tags)
    if tags.area == 'no' then
        return false
    end
    if tags.area then
        return true
    end
    if tags.boundary and tags.boundary ~= 'place' then
        return true
    end
    if tags.leisure and tags.leisure ~= 'track' then
        return true
    end
    for _, key in ipairs(polygon_keys) do
        if tags[key] then
            return true
        end
    end
    for key, _ in pairs(tags) do
        if string.sub(key, 1, 5) == 'area:' then
            return true
        end
    end
    return false
end

local function process_node(object)
    nodes:insert({
        tags = object.tags,
        geom = object:as_point(),
    })
end

local function process_way(object)
    local geom
    if object.is_closed and #object.nodes > 3 and has_polygon_tags(object.tags) then
        geom = object:as_polygon()
    else
        geom = object:as_linestring()
    end
    ways:insert({
        tags = object.tags,
        geom = geom,
    })
end

local function process_relation(object)
    local relation_type = object.tags.type
    local geom
    if relation_type == 'boundary' or relation_type == 'multipolygon' then
        geom = object:as_multipolygon()
    end
    relations:insert({
        tags = object.tags,
        geom = geom,
    })
end

osm2pgsql.process_node = process_node
osm2pgsql.process_untagged_node = process_node
osm2pgsql.process_way = process_way
osm2pgsql.process_untagged_way = process_way
osm2pgsql.process_relation = process_relation
osm2pgsql.process_untagged_relation = process_relation
