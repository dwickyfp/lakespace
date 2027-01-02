//! Relationship paths between datasets.
//!
//! A path only follows relationships towards the side with at most one row
//! per key: `many_to_one` from its `from_dataset`, `one_to_many` from its
//! `to_dataset`, `one_to_one` either way. Those joins never repeat a row of
//! the dataset the path starts from, so a metric aggregated there is counted
//! once. Every such path to a dataset is a candidate, whatever its length:
//! two paths can give different numbers (a customer's region or a store's),
//! so more than one is ambiguous unless the model picks one with a metric's
//! `preferred_relationship_path` or `preferred` relationships.

use std::collections::{BTreeMap, HashMap, VecDeque};

use super::CompileError;
use super::ir::{Model, Relationship};
use super::plan::repr;

/// At most this many relationships on one path, and this many paths explored.
const MAX_DEPTH: usize = 8;
const MAX_PATHS: usize = 256;

pub(super) struct Path<'a> {
    pub(super) relationships: Vec<&'a Relationship>,
    pub(super) ambiguous: bool,
}

pub(super) struct Graph<'a> {
    /// Safe directions only: towards the side with one row per key.
    edges: HashMap<&'a str, Vec<(&'a str, &'a Relationship)>>,
    /// Both directions of every relationship, to explain a refusal.
    undirected: HashMap<&'a str, Vec<(&'a str, &'a Relationship)>>,
}

fn normalise(cardinality: &str) -> String {
    cardinality.replace('-', "_").to_lowercase()
}

fn sort(values: &mut [(&str, &Relationship)]) {
    // Stable: not preferred last, then by name and neighbour.
    values.sort_by(|a, b| {
        (!a.1.preferred, a.1.name.as_str(), a.0).cmp(&(!b.1.preferred, b.1.name.as_str(), b.0))
    });
}

impl<'a> Graph<'a> {
    pub(super) fn new(model: &'a Model) -> Self {
        let mut edges: HashMap<&str, Vec<(&str, &Relationship)>> = HashMap::new();
        let mut undirected: HashMap<&str, Vec<(&str, &Relationship)>> = HashMap::new();
        for r in &model.relationships {
            let (from, to) = (r.from_dataset.as_str(), r.to_dataset.as_str());
            undirected.entry(from).or_default().push((to, r));
            undirected.entry(to).or_default().push((from, r));
            let cardinality = normalise(&r.cardinality);
            let forward = matches!(
                cardinality.as_str(),
                "many_to_one" | "many_to_1" | "n:1" | "one_to_one" | "1_to_1" | "1:1"
            );
            let backward = matches!(
                cardinality.as_str(),
                "one_to_many" | "1_to_many" | "1:n" | "one_to_one" | "1_to_1" | "1:1"
            );
            if forward {
                edges.entry(from).or_default().push((to, r));
            }
            if backward {
                edges.entry(to).or_default().push((from, r));
            }
        }
        for values in edges.values_mut().chain(undirected.values_mut()) {
            sort(values);
        }
        Self { edges, undirected }
    }

    /// Every safe path from `source` to `target`, in discovery order.
    fn safe_paths(&self, source: &'a str, target: &str) -> Vec<Vec<&'a Relationship>> {
        let mut paths = vec![];
        let mut stack: Vec<(&'a str, Vec<&'a Relationship>, Vec<&'a str>)> =
            vec![(source, vec![], vec![source])];
        while let Some((node, path, seen)) = stack.pop() {
            if paths.len() >= MAX_PATHS {
                break;
            }
            for &(neighbour, relationship) in self.edges.get(node).into_iter().flatten().rev() {
                if seen.contains(&neighbour) || path.len() >= MAX_DEPTH {
                    continue;
                }
                let mut next = path.clone();
                next.push(relationship);
                if neighbour == target {
                    paths.push(next);
                    continue;
                }
                let mut visited = seen.clone();
                visited.push(neighbour);
                stack.push((neighbour, next, visited));
            }
        }
        paths
    }

    /// The shortest path ignoring direction, only to explain why no safe
    /// path exists.
    fn any_path(&self, source: &'a str, target: &str) -> Option<Vec<&'a Relationship>> {
        let mut queue: VecDeque<(&str, Vec<&'a Relationship>)> = VecDeque::from([(source, vec![])]);
        let mut seen = vec![source];
        while let Some((node, path)) = queue.pop_front() {
            for &(neighbour, relationship) in self.undirected.get(node).into_iter().flatten() {
                if seen.contains(&neighbour) {
                    continue;
                }
                let mut next = path.clone();
                next.push(relationship);
                if neighbour == target {
                    return Some(next);
                }
                seen.push(neighbour);
                queue.push_back((neighbour, next));
            }
        }
        None
    }

    pub(super) fn path(
        &self,
        source: &'a str,
        target: &str,
        preferred_names: &[String],
    ) -> Result<Path<'a>, CompileError> {
        if source == target {
            return Ok(Path {
                relationships: vec![],
                ambiguous: false,
            });
        }
        let paths = self.safe_paths(source, target);
        if paths.is_empty() {
            if let Some(path) = self.any_path(source, target) {
                super::compile::validate_fanout(source, &path)?;
            }
            return Err(CompileError::plan(format!(
                "No relationship path connects {} to {}.",
                repr(source),
                repr(target)
            )));
        }
        // One candidate per sequence of names, the last one found winning as a dict would keep it.
        let mut by_names: BTreeMap<Vec<&str>, (usize, Vec<&'a Relationship>)> = BTreeMap::new();
        let mut order = 0;
        for path in paths {
            let names: Vec<&str> = path.iter().map(|r| r.name.as_str()).collect();
            match by_names.get_mut(&names) {
                Some(entry) => entry.1 = path,
                None => {
                    by_names.insert(names, (order, path));
                    order += 1;
                }
            }
        }
        let mut candidates: Vec<(usize, Vec<&'a Relationship>)> = by_names.into_values().collect();
        candidates.sort_by_key(|(first_seen, path)| (path.len(), *first_seen));
        let mut candidates: Vec<Vec<&'a Relationship>> =
            candidates.into_iter().map(|(_, p)| p).collect();
        if !preferred_names.is_empty()
            && let Some(found) = candidates.iter().find(|p| {
                p.iter()
                    .map(|r| r.name.as_str())
                    .eq(preferred_names.iter().map(String::as_str))
            })
        {
            return Ok(Path {
                relationships: found.clone(),
                ambiguous: false,
            });
        }
        let rank = |p: &Vec<&Relationship>| p.iter().filter(|r| r.preferred).count();
        candidates.sort_by(|a, b| {
            rank(b)
                .cmp(&rank(a))
                .then_with(|| a.len().cmp(&b.len()))
                .then_with(|| {
                    a.iter()
                        .map(|r| r.name.as_str())
                        .cmp(b.iter().map(|r| r.name.as_str()))
                })
        });
        let best_rank = rank(&candidates[0]);
        let ambiguous = candidates.iter().filter(|p| rank(p) == best_rank).count() > 1;
        Ok(Path {
            relationships: candidates.swap_remove(0),
            ambiguous,
        })
    }
}
