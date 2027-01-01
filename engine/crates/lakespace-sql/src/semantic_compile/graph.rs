//! Relationship paths between datasets: the shortest paths, preferred edges
//! first, and whether more than one path remains equally good.

use std::collections::{BTreeMap, HashMap, VecDeque};

use super::CompileError;
use super::ir::{Model, Relationship};
use super::plan::repr;

pub(super) struct Path<'a> {
    pub(super) relationships: Vec<&'a Relationship>,
    pub(super) ambiguous: bool,
}

pub(super) struct Graph<'a> {
    edges: HashMap<&'a str, Vec<(&'a str, &'a Relationship)>>,
}

impl<'a> Graph<'a> {
    pub(super) fn new(model: &'a Model) -> Self {
        let mut edges: HashMap<&str, Vec<(&str, &Relationship)>> = HashMap::new();
        for r in &model.relationships {
            edges
                .entry(r.from_dataset.as_str())
                .or_default()
                .push((r.to_dataset.as_str(), r));
            edges
                .entry(r.to_dataset.as_str())
                .or_default()
                .push((r.from_dataset.as_str(), r));
        }
        for values in edges.values_mut() {
            // Stable, like the app's sort: not preferred last, then by name and neighbour.
            values.sort_by(|a, b| {
                (!a.1.preferred, a.1.name.as_str(), a.0).cmp(&(
                    !b.1.preferred,
                    b.1.name.as_str(),
                    b.0,
                ))
            });
        }
        Self { edges }
    }

    pub(super) fn path(
        &self,
        source: &str,
        target: &str,
        preferred_names: &[String],
    ) -> Result<Path<'a>, CompileError> {
        if source == target {
            return Ok(Path {
                relationships: vec![],
                ambiguous: false,
            });
        }
        let mut queue: VecDeque<(&str, Vec<&'a Relationship>)> = VecDeque::new();
        queue.push_back((source, vec![]));
        let mut best: Option<usize> = None;
        let mut paths: Vec<Vec<&'a Relationship>> = vec![];
        let mut visited: HashMap<&str, usize> = HashMap::from([(source, 0)]);
        while let Some((node, path)) = queue.pop_front() {
            if best.is_some_and(|b| path.len() >= b) {
                continue;
            }
            for &(neighbour, relationship) in self.edges.get(node).into_iter().flatten() {
                let mut next = path.clone();
                next.push(relationship);
                if neighbour == target {
                    best = Some(next.len());
                    paths.push(next);
                    continue;
                }
                if visited
                    .get(neighbour)
                    .is_none_or(|&prior| next.len() <= prior)
                {
                    visited.insert(neighbour, next.len());
                    queue.push_back((neighbour, next));
                }
            }
        }
        if paths.is_empty() {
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
        candidates.sort_by_key(|(first_seen, _)| *first_seen);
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
            rank(b).cmp(&rank(a)).then_with(|| {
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
