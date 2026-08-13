//! Count how many nodes a PBF's ways actually reference, per consumer profile.
//!
//! This settles whether pruning the node index to referenced nodes is worth its
//! cost. The index is dominated by the coordinate array at eight bytes per
//! stored node, so pruning saves exactly the fraction of nodes no selected way
//! needs. Pruning only changes the outcome if it makes the index fit in RAM;
//! shaving a few percent off something that already does not fit is worthless.
//!
//! The fraction depends entirely on which ways a consumer selects, so the
//! scenario is an argument rather than a constant:
//!
//! - `complete`    every way, the apples-to-apples transcode lane
//! - `base`        the pinned Overture Base root predicate
//! - `buildings`   `building` / `building:part`
//! - `transport`   `highway` / `railway` / ferry routes
//! - `realistic`   base + buildings + transport, the minimum viable consumer set
//!
//! Counts distinct referenced IDs with a presence bitmap over the ID space --
//! about 1.6 GB at planet ID ranges -- so it needs no sort.
//!
//! Caveat, stated in the output: this selects ways by their own tags only. Ways
//! pulled in as relation members are not counted, so every non-`complete`
//! figure is a lower bound on the true needed set. The building and transport
//! predicates are magnitude estimates, not Overture's production rules.

use std::env;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Instant;

use osm_pbf_parquet::overture_base_filter::{BaseElementKind, is_tight_base_root_candidate};
use osmpbf::{BlobDecode, BlobReader, Element};

#[derive(Clone, Copy, PartialEq)]
enum Scenario {
    Complete,
    Base,
    Buildings,
    Transport,
    Realistic,
}

impl Scenario {
    fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "complete" => Self::Complete,
            "base" => Self::Base,
            "buildings" => Self::Buildings,
            "transport" => Self::Transport,
            "realistic" => Self::Realistic,
            _ => return None,
        })
    }
}

fn is_building<'a, I: Iterator<Item = (&'a str, &'a str)> + Clone>(tags: I) -> bool {
    tags.into_iter()
        .any(|(key, value)| matches!(key, "building" | "building:part") && value != "no")
}

fn is_transport<'a, I: Iterator<Item = (&'a str, &'a str)> + Clone>(tags: I) -> bool {
    tags.into_iter().any(|(key, value)| match key {
        "highway" | "railway" => value != "no",
        "route" => value == "ferry",
        _ => false,
    })
}

fn selects<'a, I>(scenario: Scenario, tags: I) -> bool
where
    I: Iterator<Item = (&'a str, &'a str)> + Clone,
{
    match scenario {
        Scenario::Complete => true,
        Scenario::Base => is_tight_base_root_candidate(BaseElementKind::Way, tags),
        Scenario::Buildings => is_building(tags),
        Scenario::Transport => is_transport(tags),
        Scenario::Realistic => {
            is_tight_base_root_candidate(BaseElementKind::Way, tags.clone())
                || is_building(tags.clone())
                || is_transport(tags)
        }
    }
}

fn main() -> ExitCode {
    let mut args = env::args_os().skip(1);
    let Some(input) = args.next().map(PathBuf::from) else {
        eprintln!("usage: osm-node-demand <input.osm.pbf> [scenario]");
        eprintln!("scenarios: complete base buildings transport realistic");
        return ExitCode::FAILURE;
    };
    let scenario_name = args
        .next()
        .map(|value| value.to_string_lossy().into_owned())
        .unwrap_or_else(|| "complete".to_string());
    let Some(scenario) = Scenario::parse(&scenario_name) else {
        eprintln!("unknown scenario {scenario_name}");
        return ExitCode::FAILURE;
    };

    let started = Instant::now();
    let mut total_nodes: u64 = 0;
    let mut max_node_id: i64 = 0;

    let reader = match BlobReader::from_path(&input) {
        Ok(reader) => reader,
        Err(error) => {
            eprintln!("failed to open {}: {error}", input.display());
            return ExitCode::FAILURE;
        }
    };
    for blob in reader {
        let Ok(blob) = blob else {
            eprintln!("read failed");
            return ExitCode::FAILURE;
        };
        let Ok(BlobDecode::OsmData(block)) = blob.decode() else {
            continue;
        };
        for element in block.elements() {
            match element {
                Element::Node(node) => {
                    total_nodes += 1;
                    max_node_id = max_node_id.max(node.id());
                }
                Element::DenseNode(node) => {
                    total_nodes += 1;
                    max_node_id = max_node_id.max(node.id());
                }
                _ => {}
            }
        }
    }

    let slots = (max_node_id as u64) + 1;
    let mut bitmap = vec![0u64; slots.div_ceil(64) as usize];
    let mut ways: u64 = 0;
    let mut selected_ways: u64 = 0;
    let mut total_refs: u64 = 0;
    let mut selected_refs: u64 = 0;

    let reader = match BlobReader::from_path(&input) {
        Ok(reader) => reader,
        Err(error) => {
            eprintln!("failed to reopen {}: {error}", input.display());
            return ExitCode::FAILURE;
        }
    };
    for blob in reader {
        let Ok(blob) = blob else {
            eprintln!("read failed");
            return ExitCode::FAILURE;
        };
        let Ok(BlobDecode::OsmData(block)) = blob.decode() else {
            continue;
        };
        for element in block.elements() {
            let Element::Way(way) = element else {
                continue;
            };
            ways += 1;
            total_refs += way.refs().len() as u64;
            if !selects(scenario, way.tags()) {
                continue;
            }
            selected_ways += 1;
            for node_id in way.refs() {
                selected_refs += 1;
                if node_id < 0 {
                    continue;
                }
                let id = node_id as u64;
                if id < slots {
                    bitmap[(id / 64) as usize] |= 1u64 << (id % 64);
                }
            }
        }
    }

    let distinct: u64 = bitmap.iter().map(|word| word.count_ones() as u64).sum();
    let share = if total_nodes > 0 {
        distinct as f64 / total_nodes as f64
    } else {
        0.0
    };
    let full_gb = (total_nodes * 8) as f64 / 1e9;
    let pruned_gb = (distinct.min(total_nodes) * 8) as f64 / 1e9;

    println!("input                {}", input.display());
    println!("scenario             {scenario_name}");
    println!("nodes                {total_nodes}");
    println!("ways                 {ways}");
    println!(
        "selected ways        {selected_ways} ({:.2}%)",
        100.0 * selected_ways as f64 / ways.max(1) as f64
    );
    println!("way refs             {total_refs} total, {selected_refs} selected");
    println!("distinct refd nodes  {distinct}");
    println!("referenced share     {:.2}%", share * 100.0);
    println!(
        "coordinate array     {full_gb:.2} GB -> {pruned_gb:.2} GB ({:.1}% saved)",
        100.0 * (1.0 - pruned_gb / full_gb.max(f64::MIN_POSITIVE))
    );
    if scenario != Scenario::Complete {
        println!("note                 way-tag selection only; relation member ways");
        println!("                     are excluded, so this is a lower bound");
    }
    println!(
        "elapsed              {:.1}s",
        started.elapsed().as_secs_f64()
    );
    ExitCode::SUCCESS
}
