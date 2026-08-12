//! Conservative Overture Base root-candidate filtering.
//!
//! This module bakes in both the four broad OSM ingest `WHERE` clauses and a
//! rule-anchored tightening from `tf-data-platform` commit
//! `ddb5b13bc6fa870948de886a322db3d756976e84`. These predicates run before
//! geometry construction. A `true` result means "may produce a Base feature",
//! not that the feature is guaranteed to survive classification or geometry
//! building.
//!
//! In the broad audit predicate, `natural=coastline` follows the ordinary land
//! prefilter. The tight predicate drops a bare coastline because no pinned
//! Base rule can match it, while preserving a coastline carrying any
//! independent matching rule anchor. There is deliberately no tag blacklist.

/// The OSM element kind whose root candidacy is being evaluated.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BaseElementKind {
    Node,
    Way,
    Relation,
}

/// Per-theme results from the conservative Base prefilters.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct BaseThemeCandidates {
    pub infrastructure: bool,
    pub land_use: bool,
    pub land: bool,
    pub water: bool,
}

impl BaseThemeCandidates {
    /// No Base theme accepted this element as a possible root.
    pub const NONE: Self = Self {
        infrastructure: false,
        land_use: false,
        land: false,
        water: false,
    };

    /// Whether at least one Base theme accepted this element.
    pub const fn any(self) -> bool {
        self.infrastructure || self.land_use || self.land || self.water
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct TagScan {
    infrastructure_key: bool,
    land_use_key: bool,
    land_positive: bool,
    water_positive: bool,
    infrastructure_rule_anchor: bool,
    land_use_rule_anchor: bool,
    land_rule_anchor: bool,
    water_rule_anchor: bool,
    building_present: bool,
    building_is_no: bool,
    highway_present: bool,
    golf_present: bool,
    leisure_present: bool,
    relation_geometry_type: bool,
}

impl TagScan {
    fn broad_candidates(self) -> BaseThemeCandidates {
        BaseThemeCandidates {
            infrastructure: self.infrastructure_key,
            land_use: (!self.building_present || self.building_is_no) && self.land_use_key,
            land: self.land_positive
                && !self.highway_present
                && !self.building_present
                && !self.golf_present
                && !self.leisure_present,
            water: !self.building_present && self.water_positive,
        }
    }

    fn tight_candidates(self) -> BaseThemeCandidates {
        BaseThemeCandidates {
            infrastructure: self.infrastructure_rule_anchor,
            land_use: (!self.building_present || self.building_is_no) && self.land_use_rule_anchor,
            land: self.land_rule_anchor
                && !self.highway_present
                && !self.building_present
                && !self.golf_present
                && !self.leisure_present,
            water: !self.building_present && self.water_rule_anchor,
        }
    }
}

/// Evaluate the four broad upstream Base `WHERE` clauses without applying an
/// OSM element-kind gate.
///
/// This is useful for auditing exact prefilter parity. The pinned Base profile
/// uses [`tight_base_root_candidates`] instead.
/// Tags are expected to have unique keys, as they do in the OSM data model.
/// The generic iterator accepts `osmpbf` tag iterators directly as well as
/// borrowed or owned string pairs.
pub fn broad_base_theme_candidates<I, K, V>(tags: I) -> BaseThemeCandidates
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: AsRef<str>,
{
    scan_tags::<true, _, _, _>(tags).broad_candidates()
}

/// Apply a rule-anchored tightening to the four broad Base prefilters.
///
/// For every top-level `TagRule`, `NestedTagRule`, and `CompoundRule` in the
/// pinned upstream rule set, this predicate contains a tag condition that is
/// necessary for that rule to match. Geometry clauses and some secondary tag
/// clauses are deliberately relaxed, so this remains a conservative
/// pre-geometry predicate rather than a replacement classifier. The result is
/// always a subset of [`broad_base_theme_candidates`].
///
/// This tightening removes triggers that occur only in an upstream broad key
/// list, such as `route=*`, `protected_area=*`, bare `basin=*`,
/// `waterway=riverbank`, and `natural=coastline` without another matching tag.
pub fn tight_base_theme_candidates<I, K, V>(tags: I) -> BaseThemeCandidates
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: AsRef<str>,
{
    scan_tags::<false, _, _, _>(tags).tight_candidates()
}

/// Evaluate conservative Overture Base root candidacy for an OSM element.
///
/// Ways use the four broad upstream prefilters unchanged. Nodes additionally
/// drop `land_use`, because every current land-use classifier rule requires a
/// non-Point geometry. Relations additionally require `type=boundary` or
/// `type=multipolygon`, matching the current Overture relation-geometry gate.
/// This function does not inspect relation members or way node references.
pub fn base_root_candidates<I, K, V>(kind: BaseElementKind, tags: I) -> BaseThemeCandidates
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: AsRef<str>,
{
    let scan = scan_tags::<true, _, _, _>(tags);
    let mut candidates = scan.broad_candidates();

    match kind {
        BaseElementKind::Node => candidates.land_use = false,
        BaseElementKind::Way => {}
        BaseElementKind::Relation if scan.relation_geometry_type => {}
        BaseElementKind::Relation => return BaseThemeCandidates::NONE,
    }

    candidates
}

/// Rule-anchored counterpart to [`base_root_candidates`].
///
/// It applies the same proven Node and Relation kind gates after the tighter
/// per-theme predicate. It is conservative with respect to the current Base
/// classifiers but intentionally may retain rows whose geometry later fails a
/// type, validity, or area condition.
pub fn tight_base_root_candidates<I, K, V>(kind: BaseElementKind, tags: I) -> BaseThemeCandidates
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: AsRef<str>,
{
    let scan = scan_tags::<false, _, _, _>(tags);
    let mut candidates = scan.tight_candidates();

    match kind {
        BaseElementKind::Node => candidates.land_use = false,
        BaseElementKind::Way => {}
        BaseElementKind::Relation if scan.relation_geometry_type => {}
        BaseElementKind::Relation => return BaseThemeCandidates::NONE,
    }

    candidates
}

/// Convenience form of [`base_root_candidates`] when only the union of Base
/// themes matters.
pub fn is_base_root_candidate<I, K, V>(kind: BaseElementKind, tags: I) -> bool
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: AsRef<str>,
{
    base_root_candidates(kind, tags).any()
}

/// Convenience form of [`tight_base_root_candidates`] when only the union of
/// Base themes matters.
pub fn is_tight_base_root_candidate<I, K, V>(kind: BaseElementKind, tags: I) -> bool
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: AsRef<str>,
{
    tight_base_root_candidates(kind, tags).any()
}

/// Scan tags once, collecting only the flags the requested predicate reads.
///
/// `BROAD` gates the four fields that only [`TagScan::broad_candidates`]
/// consumes. The tight predicate runs on every node and way of the input, so
/// leaving the broad key lists and value matches out of that instantiation
/// removes roughly half the per-tag comparisons from the hot path. There is no
/// early exit: `building`, `highway`, `golf`, and `leisure` are negative gates,
/// so a later tag can still retract a theme.
fn scan_tags<const BROAD: bool, I, K, V>(tags: I) -> TagScan
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: AsRef<str>,
{
    let mut scan = TagScan::default();

    for (key, value) in tags {
        let key = key.as_ref();
        let value = value.as_ref();

        scan.infrastructure_rule_anchor |= is_infrastructure_rule_anchor(key, value);
        scan.land_use_rule_anchor |= is_land_use_rule_anchor(key, value);
        scan.land_rule_anchor |= is_land_rule_anchor(key, value);
        scan.water_rule_anchor |= is_water_rule_anchor(key, value);

        if BROAD {
            scan.infrastructure_key |= is_infrastructure_key(key);
            scan.land_use_key |= is_land_use_key(key);
            scan_broad_positives(&mut scan, key, value);
        }

        match key {
            "building" => {
                scan.building_present = true;
                // OSM keys are unique. OR is conservative for malformed input
                // that repeats the key and keeps normal input branchless.
                scan.building_is_no |= value == "no";
            }
            "highway" => scan.highway_present = true,
            "golf" => scan.golf_present = true,
            "leisure" => scan.leisure_present = true,
            "type" if matches!(value, "boundary" | "multipolygon") => {
                scan.relation_geometry_type = true;
            }
            _ => {}
        }
    }

    scan
}

/// The `land` and `water` value matches that only the broad audit predicate
/// reads. Extracted so the tight instantiation of [`scan_tags`] never emits
/// them.
fn scan_broad_positives(scan: &mut TagScan, key: &str, value: &str) {
    match key {
        // Spark's `IS NOT NULL` checks are key-presence checks for OSM's
        // non-null string values, including an empty string.
        "natural" | "surface" | "landcover" => scan.land_positive = true,
        "landuse" if value == "forest" => scan.land_positive = true,
        "place" if matches!(value, "archipelago" | "island" | "islet") => {
            scan.land_positive = true;
        }
        "geological" if matches!(value, "meteor_crater" | "volcanic_caldera_rim") => {
            scan.land_positive = true;
        }
        _ => {}
    }

    match key {
        "water" | "basin" => scan.water_positive = true,
        "natural"
            if matches!(
                value,
                "bay"
                    | "blowhole"
                    | "cape"
                    | "geyser"
                    | "hot_spring"
                    | "shoal"
                    | "spring"
                    | "strait"
                    | "water"
            ) =>
        {
            scan.water_positive = true;
        }
        "landuse" if matches!(value, "basin" | "reservoir" | "salt_pond") => {
            scan.water_positive = true;
        }
        "leisure" if value == "swimming_pool" => scan.water_positive = true,
        "reservoir_type" if value == "sewage" => scan.water_positive = true,
        "place" if matches!(value, "sea" | "ocean") => scan.water_positive = true,
        "waterway"
            if matches!(
                value,
                "canal"
                    | "ditch"
                    | "dock"
                    | "drain"
                    | "fairway"
                    | "fish_pass"
                    | "river"
                    | "riverbank"
                    | "stream"
                    | "tidal_channel"
                    | "waterfall"
            ) =>
        {
            scan.water_positive = true;
        }
        _ => {}
    }
}

fn is_infrastructure_key(key: &str) -> bool {
    matches!(
        key,
        "aerialway"
            | "aeroway"
            | "amenity"
            | "barrier"
            | "bridge:support"
            | "bridge"
            | "communication:mobile_phone"
            | "communication"
            | "emergency"
            | "footway"
            | "highway"
            | "man_made"
            | "manhole"
            | "power"
            | "public_transport"
            | "railway"
            | "roller_coaster"
            | "route"
            | "street_cabinet"
            | "tourism"
            | "tower:type"
            | "waterway"
    )
}

fn is_land_use_key(key: &str) -> bool {
    matches!(
        key,
        "amenity"
            | "boundary"
            | "golf"
            | "highway"
            | "landuse"
            | "leisure"
            | "man_made"
            | "meadow"
            | "military"
            | "piste:type"
            | "place"
            | "protect_class"
            | "protected_area"
            | "protection_title"
            | "shop"
            | "tourism"
    )
}

fn is_infrastructure_rule_anchor(key: &str, value: &str) -> bool {
    match key {
        // These upstream rules accept every non-null value. OSM tag values are
        // non-null, including the empty string.
        "barrier" | "bridge:support" | "manhole" | "street_cabinet" => true,
        "communication:mobile_phone" => value != "no",
        "railway" => matches!(value, "station" | "halt"),
        "amenity" => matches!(
            value,
            "ferry_terminal"
                | "bus_station"
                | "charging_station"
                | "parking"
                | "parking_entrance"
                | "parking_space"
                | "bicycle_parking"
                | "bicycle_rental"
                | "motorcycle_parking"
                | "atm"
                | "bench"
                | "picnic_table"
                | "post_box"
                | "toilets"
                | "vending_machine"
                | "recycling"
                | "waste_basket"
                | "waste_disposal"
                | "drinking_water"
                | "fountain"
        ),
        "public_transport" => matches!(value, "stop_position" | "platform"),
        "highway" => matches!(
            value,
            "bus_stop"
                | "crossing"
                | "give_way"
                | "stop"
                | "street_lamp"
                | "traffic_signals"
                | "motorway_junction"
                | "milestone"
        ),
        "emergency" => value == "fire_hydrant",
        "aerialway" => matches!(
            value,
            "cable_car"
                | "chair_lift"
                | "drag_lift"
                | "gondola"
                | "j-bar"
                | "magic_carpet"
                | "goods"
                | "mixed_lift"
                | "platter"
                | "rope_tow"
                | "t-bar"
                | "zip_line"
                | "pylon"
                | "station"
        ),
        "aeroway" => matches!(
            value,
            "airstrip"
                | "apron"
                | "helipad"
                | "heliport"
                | "launchpad"
                | "runway"
                | "taxiway"
                | "stopway"
                | "taxilane"
                | "gate"
                | "aerodrome"
        ),
        "bridge" => matches!(
            value,
            "aqueduct"
                | "boardwalk"
                | "cantilever"
                | "covered"
                | "movable"
                | "trestle"
                | "viaduct"
                | "yes"
        ),
        "communication" => matches!(value, "line" | "pole"),
        "tower:type" => matches!(
            value,
            "communication"
                | "bell_tower"
                | "cooling"
                | "defensive"
                | "diving"
                | "hose"
                | "lighting"
                | "lightning_protection"
                | "minaret"
                | "monitoring"
                | "observation"
                | "radar"
                | "siren"
                | "watchtower"
        ),
        "footway" => value == "crossing",
        "tourism" => matches!(value, "artwork" | "information" | "viewpoint" | "camp_site"),
        "power" => matches!(
            value,
            "cable_distribution"
                | "cable"
                | "catenary_mast"
                | "connection"
                | "generator"
                | "heliostat"
                | "insulator"
                | "minor_line"
                | "plant"
                | "portal"
                | "substation"
                | "switch"
                | "terminal"
                | "transformer"
                | "line"
                | "pole"
                | "tower"
        ),
        "roller_coaster" => value == "track",
        "man_made" => matches!(
            value,
            "gasometer"
                | "pipeline"
                | "reservoir_covered"
                | "silo"
                | "storage_tank"
                | "utility_pole"
                | "water_tower"
                | "dam"
                | "breakwater"
                | "pier"
                | "quay"
                | "cutline"
                | "bridge"
        ),
        "waterway" => matches!(value, "dam" | "weir"),
        _ => false,
    }
}

fn is_land_use_rule_anchor(key: &str, value: &str) -> bool {
    match key {
        "piste:type" => matches!(
            value,
            "connection"
                | "downhill"
                | "fatbike"
                | "hike"
                | "ice_skate"
                | "nordic"
                | "playground"
                | "ski_jump"
                | "skitour"
                | "sled"
                | "sleigh"
                | "snow_park"
        ),
        // The generic military CompoundRule accepts any present non-`no`
        // value when its secondary clauses and geometry also match.
        "military" => value != "no",
        "landuse" => matches!(
            value,
            "military"
                | "residential"
                | "static_caravan"
                | "garages"
                | "winter_sports"
                | "allotments"
                | "greenhouse_horticulture"
                | "flowerbed"
                | "plant_nursery"
                | "orchard"
                | "vineyard"
                | "aquaculture"
                | "education"
                | "village_green"
                | "animal_keeping"
                | "farmland"
                | "farmyard"
                | "meadow"
                | "logging"
                | "peat_cutting"
                | "quarry"
                | "salt_pond"
                | "cemetery"
                | "grave_yard"
                | "religious"
                | "recreation_ground"
                | "landfill"
                | "brownfield"
                | "commercial"
                | "industrial"
                | "institutional"
                | "retail"
                | "construction"
                | "greenfield"
                | "grass"
                | "highway"
                | "traffic_island"
                | "railway"
        ),
        "tourism" => matches!(value, "zoo" | "theme_park" | "camp_site"),
        "leisure" => matches!(
            value,
            "water_park"
                | "nature_reserve"
                | "golf_course"
                | "garden"
                | "schoolyard"
                | "dog_park"
                | "park"
                | "beach_resort"
                | "marina"
                | "pitch"
                | "playground"
                | "recreation_ground"
                | "resort"
                | "stadium"
                | "track"
        ),
        "boundary" => matches!(
            value,
            "protected_area" | "national_park" | "aboriginal_lands"
        ),
        "protect_class" => matches!(
            value,
            "1a" | "1b" | "1" | "2" | "3" | "4" | "5" | "6" | "24"
        ),
        "golf" => matches!(
            value,
            "bunker"
                | "driving_range"
                | "fairway"
                | "green"
                | "lateral_water_hazard"
                | "rough"
                | "tee"
                | "water_hazard"
        ),
        "amenity" => matches!(
            value,
            "college"
                | "driving_school"
                | "kindergarten"
                | "music_school"
                | "school"
                | "university"
                | "clinic"
                | "doctors"
                | "hospital"
                | "grave_yard"
        ),
        "place" => value == "square",
        "highway" => value == "pedestrian",
        "meadow" => matches!(value, "agricultural" | "agriculture" | "pasture"),
        "shop" => value == "mall",
        "man_made" => value == "works",
        _ => false,
    }
}

fn is_land_rule_anchor(key: &str, value: &str) -> bool {
    match key {
        "geological" => matches!(value, "meteor_crater" | "volcanic_caldera_rim"),
        "natural" => matches!(
            value,
            "desert"
                | "wetland"
                | "glacier"
                | "bare_rock"
                | "rock"
                | "scree"
                | "shingle"
                | "stone"
                | "beach"
                | "dune"
                | "sand"
                | "fell"
                | "grass"
                | "grassland"
                | "meadow"
                | "tundra"
                | "heath"
                | "shrub"
                | "shrubbery"
                | "scrub"
                | "reef"
                | "forest"
                | "wood"
                | "tree"
                | "tree_row"
                | "cave_entrance"
                | "cliff"
                | "hill"
                | "mountain_range"
                | "peak"
                | "peninsula"
                | "plateau"
                | "ridge"
                | "saddle"
                | "valley"
                | "volcano"
        ),
        "landcover" => matches!(value, "grass" | "scrub" | "trees"),
        "landuse" => value == "forest",
        "place" => matches!(value, "archipelago" | "island" | "islet"),
        "surface" => value == "grass",
        _ => false,
    }
}

fn is_water_rule_anchor(key: &str, value: &str) -> bool {
    match key {
        "waterway" => matches!(
            value,
            "stream"
                | "river"
                | "canal"
                | "ditch"
                | "drain"
                | "tidal_channel"
                | "fairway"
                | "waterfall"
                | "fish_pass"
                | "dock"
        ),
        "water" => matches!(
            value,
            "stream"
                | "river"
                | "canal"
                | "ditch"
                | "moat"
                | "drain"
                | "fishpond"
                | "pond"
                | "lake"
                | "reservoir"
                | "oxbow"
                | "lagoon"
                | "wastewater"
                | "basin"
                | "reflecting_pool"
        ),
        "natural" => matches!(
            value,
            "spring"
                | "hot_spring"
                | "geyser"
                | "blowhole"
                | "bay"
                | "cape"
                | "shoal"
                | "strait"
                | "water"
        ),
        "reservoir_type" => value == "sewage",
        "landuse" => matches!(value, "reservoir" | "basin" | "salt_pond"),
        "leisure" => value == "swimming_pool",
        "place" => matches!(value, "ocean" | "sea"),
        _ => false,
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn the_tight_scan_keeps_every_field_the_tight_predicate_reads() {
        // scan_tags::<false> skips broad-only work. Any shared flag it drops
        // would silently change the pinned Base selection, so compare the two
        // instantiations directly on everything tight_candidates() consumes.
        let cases: [&[(&str, &str)]; 8] = [
            &[("building", "yes"), ("landuse", "forest")],
            &[("building", "no"), ("landuse", "residential")],
            &[("natural", "coastline")],
            &[("natural", "water"), ("highway", "path")],
            &[("waterway", "river"), ("leisure", "park")],
            &[("aeroway", "runway"), ("golf", "fairway")],
            &[("type", "multipolygon"), ("natural", "wood")],
            &[],
        ];

        for tags in cases {
            let broad = scan_tags::<true, _, _, _>(tags.iter().copied());
            let tight = scan_tags::<false, _, _, _>(tags.iter().copied());
            assert_eq!(
                broad.tight_candidates(),
                tight.tight_candidates(),
                "tight verdict diverged for {tags:?}"
            );
            assert_eq!(broad.relation_geometry_type, tight.relation_geometry_type);
            assert_eq!(broad.building_present, tight.building_present);
            assert_eq!(broad.building_is_no, tight.building_is_no);
            assert_eq!(broad.highway_present, tight.highway_present);
            assert_eq!(broad.golf_present, tight.golf_present);
            assert_eq!(broad.leisure_present, tight.leisure_present);
        }
    }
    use super::*;
    use std::collections::HashMap;

    const INFRASTRUCTURE_KEYS: &[&str] = &[
        "aerialway",
        "aeroway",
        "amenity",
        "barrier",
        "bridge:support",
        "bridge",
        "communication:mobile_phone",
        "communication",
        "emergency",
        "footway",
        "highway",
        "man_made",
        "manhole",
        "power",
        "public_transport",
        "railway",
        "roller_coaster",
        "route",
        "street_cabinet",
        "tourism",
        "tower:type",
        "waterway",
    ];

    const LAND_USE_KEYS: &[&str] = &[
        "amenity",
        "boundary",
        "golf",
        "highway",
        "landuse",
        "leisure",
        "man_made",
        "meadow",
        "military",
        "piste:type",
        "place",
        "protect_class",
        "protected_area",
        "protection_title",
        "shop",
        "tourism",
    ];

    fn broad(tags: &[(&str, &str)]) -> BaseThemeCandidates {
        broad_base_theme_candidates(tags.iter().copied())
    }

    fn roots(kind: BaseElementKind, tags: &[(&str, &str)]) -> BaseThemeCandidates {
        base_root_candidates(kind, tags.iter().copied())
    }

    fn tight(tags: &[(&str, &str)]) -> BaseThemeCandidates {
        tight_base_theme_candidates(tags.iter().copied())
    }

    fn tight_roots(kind: BaseElementKind, tags: &[(&str, &str)]) -> BaseThemeCandidates {
        tight_base_root_candidates(kind, tags.iter().copied())
    }

    #[test]
    fn every_infrastructure_key_matches_by_presence_including_empty_values() {
        for &key in INFRASTRUCTURE_KEYS {
            let candidates = broad(&[(key, "")]);
            assert!(
                candidates.infrastructure,
                "missing infrastructure key {key}"
            );
        }

        assert!(!broad(&[("name", "route")]).infrastructure);
    }

    #[test]
    fn every_land_use_key_matches_when_building_is_absent_or_no() {
        for &key in LAND_USE_KEYS {
            assert!(broad(&[(key, "")]).land_use, "missing land-use key {key}");
            assert!(
                broad(&[(key, ""), ("building", "no")]).land_use,
                "building=no should permit land-use key {key}"
            );
            assert!(
                !broad(&[(key, ""), ("building", "yes")]).land_use,
                "building=yes should reject land-use key {key}"
            );
        }
    }

    #[test]
    fn land_positive_branches_match_exact_upstream_values() {
        let cases = [
            ("natural", ""),
            ("surface", ""),
            ("landcover", ""),
            ("landuse", "forest"),
            ("place", "archipelago"),
            ("place", "island"),
            ("place", "islet"),
            ("geological", "meteor_crater"),
            ("geological", "volcanic_caldera_rim"),
        ];

        for &(key, value) in &cases {
            assert!(broad(&[(key, value)]).land, "land rejected {key}={value}");
        }

        assert!(!broad(&[("landuse", "meadow")]).land);
        assert!(!broad(&[("place", "city")]).land);
        assert!(!broad(&[("geological", "crater")]).land);
    }

    #[test]
    fn every_land_exclusion_is_based_on_key_presence_not_value() {
        for key in ["highway", "building", "golf", "leisure"] {
            assert!(
                !broad(&[("natural", "tree"), (key, "no")]).land,
                "land exclusion ignored {key}"
            );
            assert!(
                !broad(&[("natural", "tree"), (key, "")]).land,
                "empty {key} must still count as present"
            );
        }
    }

    #[test]
    fn water_positive_branches_match_exact_upstream_values() {
        let cases = [
            ("water", ""),
            ("basin", ""),
            ("natural", "bay"),
            ("natural", "blowhole"),
            ("natural", "cape"),
            ("natural", "geyser"),
            ("natural", "hot_spring"),
            ("natural", "shoal"),
            ("natural", "spring"),
            ("natural", "strait"),
            ("natural", "water"),
            ("landuse", "basin"),
            ("landuse", "reservoir"),
            ("landuse", "salt_pond"),
            ("leisure", "swimming_pool"),
            ("reservoir_type", "sewage"),
            ("place", "sea"),
            ("place", "ocean"),
            ("waterway", "canal"),
            ("waterway", "ditch"),
            ("waterway", "dock"),
            ("waterway", "drain"),
            ("waterway", "fairway"),
            ("waterway", "fish_pass"),
            ("waterway", "river"),
            ("waterway", "riverbank"),
            ("waterway", "stream"),
            ("waterway", "tidal_channel"),
            ("waterway", "waterfall"),
        ];

        for &(key, value) in &cases {
            assert!(broad(&[(key, value)]).water, "water rejected {key}={value}");
        }

        for &(key, value) in &[
            ("natural", "coastline"),
            ("landuse", "forest"),
            ("leisure", "pool"),
            ("reservoir_type", "water_storage"),
            ("place", "lake"),
            ("waterway", "weir"),
        ] {
            assert!(
                !broad(&[(key, value)]).water,
                "water accepted {key}={value}"
            );
        }
    }

    #[test]
    fn water_requires_building_to_be_absent_even_when_it_is_no_or_empty() {
        assert!(broad(&[("natural", "water")]).water);
        assert!(!broad(&[("natural", "water"), ("building", "no")]).water);
        assert!(!broad(&[("natural", "water"), ("building", "")]).water);
    }

    #[test]
    fn coastline_uses_normal_land_prefilter_without_a_blacklist() {
        let coastline = broad(&[("natural", "coastline")]);
        assert_eq!(
            coastline,
            BaseThemeCandidates {
                infrastructure: false,
                land_use: false,
                land: true,
                water: false,
            }
        );

        // Other tags continue to participate normally on a coastline way.
        let island = roots(
            BaseElementKind::Way,
            &[("natural", "coastline"), ("place", "islet")],
        );
        assert!(island.land);
        assert!(island.land_use); // `place` is in the broad land-use key list.
    }

    #[test]
    fn tight_filter_removes_bare_coastline_but_preserves_other_rule_anchors() {
        assert!(broad(&[("natural", "coastline")]).land);
        assert_eq!(
            tight(&[("natural", "coastline")]),
            BaseThemeCandidates::NONE
        );

        let tagged_islet = tight(&[("natural", "coastline"), ("place", "islet")]);
        assert!(tagged_islet.land);

        let tagged_breakwater = tight(&[("natural", "coastline"), ("man_made", "breakwater")]);
        assert!(tagged_breakwater.infrastructure);
    }

    #[test]
    fn tight_filter_removes_known_broad_only_triggers() {
        let cases = [
            ("route", "ferry"),
            ("amenity", "unknown"),
            ("protected_area", "yes"),
            ("protection_title", "national park"),
            ("landuse", "unknown"),
            ("natural", "coastline"),
            ("natural", "mud"),
            ("landcover", "crops"),
            ("surface", "asphalt"),
            ("water", "unknown"),
            ("basin", "detention"),
            ("waterway", "riverbank"),
        ];

        for &(key, value) in &cases {
            assert!(
                broad(&[(key, value)]).any(),
                "test case is not a broad false-positive trigger: {key}={value}"
            );
            assert_eq!(
                tight(&[(key, value)]),
                BaseThemeCandidates::NONE,
                "tight filter retained broad-only trigger {key}={value}"
            );
        }
    }

    #[test]
    fn tight_filter_covers_all_top_level_compound_rule_anchors() {
        let infrastructure = [
            [("amenity", "ferry_terminal")].as_slice(),
            &[("public_transport", "stop_position"), ("ferry", "yes")],
            &[("footway", "crossing")],
            &[("amenity", "drinking_water")],
        ];
        for tags in infrastructure {
            assert!(
                tight(tags).infrastructure,
                "missed infrastructure CompoundRule {tags:?}"
            );
        }

        let land_use = [
            [("landuse", "military")].as_slice(),
            &[("military", "training_area")],
            &[("boundary", "protected_area")],
            &[("tourism", "camp_site")],
            &[("landuse", "grass")],
        ];
        for tags in land_use {
            assert!(
                tight(tags).land_use,
                "missed land-use CompoundRule {tags:?}"
            );
        }

        for tags in [
            [("geological", "meteor_crater")].as_slice(),
            &[("natural", "volcano")],
        ] {
            assert!(tight(tags).land, "missed land CompoundRule {tags:?}");
        }

        for tags in [
            [("water", "lake")].as_slice(),
            &[("water", "reservoir")],
            &[("leisure", "swimming_pool")],
            &[("waterway", "dock"), ("dock", "wet")],
        ] {
            assert!(tight(tags).water, "missed water CompoundRule {tags:?}");
        }
    }

    #[test]
    fn tight_filter_preserves_not_null_and_not_equals_semantics() {
        for key in ["barrier", "bridge:support", "manhole", "street_cabinet"] {
            assert!(
                tight(&[(key, "")]).infrastructure,
                "missed wildcard rule for {key}"
            );
        }

        assert!(tight(&[("communication:mobile_phone", "")]).infrastructure);
        assert!(tight(&[("communication:mobile_phone", "yes")]).infrastructure);
        assert!(!tight(&[("communication:mobile_phone", "no")]).infrastructure);
        assert!(tight(&[("military", "")]).land_use);
        assert!(!tight(&[("military", "no")]).land_use);
    }

    #[test]
    fn tight_candidates_are_a_subset_of_broad_candidates() {
        let corpus: &[&[(&str, &str)]] = &[
            &[],
            &[("natural", "coastline")],
            &[("natural", "tree")],
            &[("water", "lake")],
            &[("water", "unknown")],
            &[("amenity", "bench")],
            &[("amenity", "unknown")],
            &[("military", "training_area")],
            &[("landuse", "farmland")],
            &[("footway", "crossing")],
            &[("building", "yes"), ("natural", "water")],
            &[("building", "no"), ("landuse", "farmland")],
            &[("highway", "path"), ("natural", "tree")],
            &[("natural", "coastline"), ("place", "islet")],
        ];

        for tags in corpus {
            let broad = broad(tags);
            let tight = tight(tags);
            assert!(!tight.infrastructure || broad.infrastructure, "{tags:?}");
            assert!(!tight.land_use || broad.land_use, "{tags:?}");
            assert!(!tight.land || broad.land, "{tags:?}");
            assert!(!tight.water || broad.water, "{tags:?}");
        }
    }

    #[test]
    fn tight_root_api_applies_the_same_kind_gates() {
        assert_eq!(
            tight_roots(BaseElementKind::Node, &[("landuse", "farmland")]),
            BaseThemeCandidates::NONE
        );
        assert!(tight_roots(BaseElementKind::Way, &[("landuse", "farmland")]).land_use);
        assert_eq!(
            tight_roots(
                BaseElementKind::Relation,
                &[("type", "route"), ("natural", "tree")],
            ),
            BaseThemeCandidates::NONE
        );
        assert!(
            tight_roots(
                BaseElementKind::Relation,
                &[("type", "multipolygon"), ("natural", "tree")],
            )
            .land
        );
        assert!(is_tight_base_root_candidate(
            BaseElementKind::Relation,
            [("type", "boundary"), ("natural", "tree")],
        ));
    }

    #[test]
    fn node_kind_drops_only_the_proven_impossible_land_use_theme() {
        let land_use_only = [("protected_area", "yes")];
        assert!(broad(&land_use_only).land_use);
        assert_eq!(
            roots(BaseElementKind::Node, &land_use_only),
            BaseThemeCandidates::NONE
        );

        let point_themes = roots(
            BaseElementKind::Node,
            &[("amenity", "bench"), ("natural", "water")],
        );
        assert!(point_themes.infrastructure);
        assert!(!point_themes.land_use);
        assert!(point_themes.land);
        assert!(point_themes.water);
    }

    #[test]
    fn ways_keep_the_exact_broad_theme_results() {
        let tags = [
            ("amenity", "school"),
            ("natural", "water"),
            ("landuse", "reservoir"),
        ];
        let expected = BaseThemeCandidates {
            infrastructure: true,
            land_use: true,
            land: true,
            water: true,
        };
        assert_eq!(broad(&tags), expected);
        assert_eq!(roots(BaseElementKind::Way, &tags), expected);
    }

    #[test]
    fn relations_require_an_exact_geometry_type_tag() {
        for relation_type in ["boundary", "multipolygon"] {
            let candidates = roots(
                BaseElementKind::Relation,
                &[("type", relation_type), ("natural", "coastline")],
            );
            assert!(candidates.land);
        }

        for relation_type in ["route", "site", "Boundary", "MULTIPOLYGON", ""] {
            assert_eq!(
                roots(
                    BaseElementKind::Relation,
                    &[("type", relation_type), ("natural", "water")],
                ),
                BaseThemeCandidates::NONE,
                "relation type {relation_type:?} passed the geometry gate"
            );
        }
        assert_eq!(
            roots(BaseElementKind::Relation, &[("natural", "water")]),
            BaseThemeCandidates::NONE
        );
    }

    #[test]
    fn absent_tags_follow_spark_null_comparison_semantics() {
        assert_eq!(broad(&[]), BaseThemeCandidates::NONE);

        // Missing positive keys do not satisfy equality or IN conditions.
        assert!(!broad(&[("name", "forest")]).land);
        assert!(!broad(&[("name", "river")]).water);

        // A missing building key satisfies IS NULL. A present empty value is
        // non-null and neither equals `no` nor permits land/water.
        assert!(broad(&[("protected_area", "")]).land_use);
        assert!(!broad(&[("protected_area", ""), ("building", "")]).land_use);
        assert!(broad(&[("natural", "water")]).water);
        assert!(!broad(&[("natural", "water"), ("building", "")]).water);
    }

    #[test]
    fn matching_is_case_sensitive_like_spark_string_comparisons() {
        assert!(!broad(&[("Natural", "water")]).land);
        assert!(!broad(&[("natural", "Water")]).water);
        assert!(!broad(&[("place", "Island")]).land);
    }

    #[test]
    fn generic_api_accepts_borrowed_hash_map_entries() {
        let tags = HashMap::from([
            ("type".to_string(), "multipolygon".to_string()),
            ("natural".to_string(), "water".to_string()),
        ]);
        let candidates = base_root_candidates(BaseElementKind::Relation, &tags);
        assert!(candidates.land);
        assert!(candidates.water);
        assert!(is_base_root_candidate(BaseElementKind::Relation, &tags));
    }
}
