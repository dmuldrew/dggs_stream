//! Rejoin polygon parts cut at the antimeridian before full-containment fills.

use std::collections::BTreeMap;

use geo::algorithm::coordinate_position::CoordPos;
use geo::algorithm::dimensions::Dimensions;
use geo::algorithm::orient::{Direction, Orient};
use geo::algorithm::winding_order::{Winding, WindingOrder};
use geo::{unary_union, Area, BoundingRect, Contains, Intersects, MapCoordsInPlace, Relate};
use geo_types::{Coord, LineString, MultiPolygon, Polygon};
use rustc_hash::FxHashMap;

pub(crate) type LonLatBox = [f64; 4];

pub(crate) struct JoinedSeam {
    first_polygon: usize,
    groups: Vec<SeamGroup>,
}

struct SeamGroup {
    end_polygon: usize,
    source_bounds: Vec<LonLatBox>,
}

impl JoinedSeam {
    pub(crate) fn source_bounds_for(&self, polygon: usize) -> Option<&[LonLatBox]> {
        if polygon < self.first_polygon {
            return None;
        }
        let index = self
            .groups
            .partition_point(|group| group.end_polygon <= polygon);
        self.groups
            .get(index)
            .map(|group| group.source_bounds.as_slice())
    }
}

struct AlignedPart {
    polygon: Polygon<f64>,
    bounds: LonLatBox,
}

/// Rejoin RFC 7946-style cuts before full containment. An exact exterior edge on
/// each copy of the antimeridian identifies the parts that can share that boundary.
pub(crate) fn rejoin_antimeridian(multi: &mut MultiPolygon<f64>) -> Option<JoinedSeam> {
    if multi.0.len() < 2 {
        return None;
    }
    let mut edges = Vec::new();
    let mut sides = vec![None; multi.0.len()];
    for (index, polygon) in multi.0.iter().enumerate() {
        let Some(seam) = antimeridian_side(polygon) else {
            continue;
        };
        sides[index] = Some(seam < 0.0);
        edges.extend(
            polygon
                .exterior()
                .lines()
                .filter(|edge| {
                    edge.start.x == seam && edge.end.x == seam && edge.start.y != edge.end.y
                })
                .map(|edge| SeamEdge {
                    south: edge.start.y.min(edge.end.y),
                    north: edge.start.y.max(edge.end.y),
                    polygon: index,
                }),
        );
    }
    if !sides.contains(&Some(false)) || !sides.contains(&Some(true)) {
        return None;
    }
    let mut parents = group_seam_edges(&mut edges, sides.len());
    if !group_sides(&mut parents, &sides).contains(&3) {
        return None;
    }
    let overlay = merge_same_side_intersections(multi, &sides, &mut parents);
    let group_sides = group_sides(&mut parents, &sides);

    let mut connected: BTreeMap<_, Vec<AlignedPart>> = BTreeMap::new();
    let mut other = Vec::new();
    for (index, polygon) in std::mem::take(&mut multi.0).into_iter().enumerate() {
        let parent = parents[index];
        let Some(east) = sides[index].filter(|_| group_sides[parent] == 3) else {
            other.push(polygon);
            continue;
        };
        let mut polygon = polygon.orient(Direction::Default);
        if east {
            polygon.map_coords_in_place(|Coord { x, y }| Coord { x: x + 360.0, y });
        }
        let Some(bounds) = polygon.exterior().bounding_rect() else {
            other.push(polygon);
            continue;
        };
        let (min, max) = (bounds.min(), bounds.max());
        connected.entry(parent).or_default().push(AlignedPart {
            polygon,
            bounds: [min.x, min.y, max.x, max.y],
        });
    }

    let first_polygon = other.len();
    let mut groups = Vec::new();
    for (parent, parts) in connected {
        let joined = if overlay[parent] {
            None
        } else {
            join_seam_edges(&parts)
        };
        other.extend(
            joined.unwrap_or_else(|| unary_union(parts.iter().map(|part| &part.polygon)).0),
        );
        groups.push(SeamGroup {
            end_polygon: other.len(),
            source_bounds: parts.iter().map(|part| part.bounds).collect(),
        });
    }
    multi.0 = other;
    Some(JoinedSeam {
        first_polygon,
        groups,
    })
}

fn antimeridian_side(polygon: &Polygon<f64>) -> Option<f64> {
    let exterior = polygon.exterior();
    let edge = exterior.lines().find(|edge| {
        edge.start.x.abs() == 180.0 && edge.start.x == edge.end.x && edge.start.y != edge.end.y
    })?;
    let seam = edge.start.x;
    // A part must be on a single side of the cut. Leave out-of-turn or invalid
    // rings for the backend to handle with its existing validation.
    if !std::iter::once(exterior)
        .chain(polygon.interiors())
        .flat_map(|ring| ring.coords())
        .all(|c| (-180.0..=180.0).contains(&c.x) && c.x != -seam && (-90.0..=90.0).contains(&c.y))
    {
        return None;
    }
    Some(seam)
}

struct SeamEdge {
    south: f64,
    north: f64,
    polygon: usize,
}

/// Every earlier edge that overlaps the current interval is already connected
/// to the one reaching farthest north. A polygon with several seam edges can
/// connect otherwise disjoint latitude bands. Touches at a point do not join.
fn group_seam_edges(edges: &mut [SeamEdge], polygon_count: usize) -> Vec<usize> {
    edges.sort_unstable_by(|a, b| a.south.total_cmp(&b.south));
    let mut parents: Vec<_> = (0..polygon_count).collect();
    let mut farthest: Option<&SeamEdge> = None;
    for edge in edges {
        if let Some(previous) = farthest.filter(|previous| edge.south < previous.north) {
            let a = seam_group(&mut parents, previous.polygon);
            let b = seam_group(&mut parents, edge.polygon);
            parents[a.max(b)] = a.min(b);
        }
        if farthest.is_none_or(|previous| edge.north > previous.north) {
            farthest = Some(edge);
        }
    }
    parents
}

fn group_sides(parents: &mut [usize], sides: &[Option<bool>]) -> Vec<u8> {
    let mut group_sides = vec![0; parents.len()];
    for (index, side) in sides.iter().enumerate() {
        if let Some(east) = side {
            let parent = seam_group(parents, index);
            parents[index] = parent;
            group_sides[parent] |= if *east { 2 } else { 1 };
        }
    }
    group_sides
}

fn seam_group(parents: &mut [usize], mut index: usize) -> usize {
    while parents[index] != index {
        parents[index] = parents[parents[index]];
        index = parents[index];
    }
    index
}

/// A seam interval can be disjoint even when the polygons overlap inland.
/// Keep point-only contacts between separate groups to preserve their boundaries.
fn merge_same_side_intersections(
    multi: &MultiPolygon<f64>,
    sides: &[Option<bool>],
    parents: &mut [usize],
) -> Vec<bool> {
    let mut overlay = vec![false; parents.len()];
    for east in [false, true] {
        let mut parts: Vec<_> = multi
            .0
            .iter()
            .enumerate()
            .filter(|(index, _)| sides[*index] == Some(east))
            .filter_map(|(index, polygon)| Some((index, polygon.exterior().bounding_rect()?)))
            .collect();
        parts.sort_unstable_by(|a, b| a.1.min().y.total_cmp(&b.1.min().y));
        for (index, &(a, bounds)) in parts.iter().enumerate() {
            for &(b, _) in parts[index + 1..]
                .iter()
                .take_while(|(_, other)| other.min().y <= bounds.max().y)
                // Bounding boxes must overlap in longitude too before running
                // a polygon predicate.
                .filter(|(_, other)| {
                    other.min().x <= bounds.max().x && bounds.min().x <= other.max().x
                })
            {
                let u = seam_group(parents, a);
                let v = seam_group(parents, b);
                if u == v {
                    if overlay[u] || !multi.0[a].intersects(&multi.0[b]) {
                        continue;
                    }
                } else {
                    // A single relate also rejects disjoint parts: neither
                    // dimension below can be set for them.
                    let intersection = multi.0[a].relate(&multi.0[b]);
                    if intersection.get(CoordPos::Inside, CoordPos::Inside)
                        != Dimensions::TwoDimensional
                        && intersection.get(CoordPos::OnBoundary, CoordPos::OnBoundary)
                            != Dimensions::OneDimensional
                    {
                        continue;
                    }
                    parents[u.max(v)] = u.min(v);
                }
                overlay[u.min(v)] = true;
            }
        }
    }
    overlay
}

// On a common turn, valid cut parts can share boundary intervals on the cut.
// Cancel those intervals and trace the remaining rings using original vertices.
fn join_seam_edges(parts: &[AlignedPart]) -> Option<Vec<Polygon<f64>>> {
    let mut next = FxHashMap::default();
    let mut seam = Vec::new();
    let rings = parts
        .iter()
        .map(|part| &part.polygon)
        .flat_map(|part| std::iter::once(part.exterior()).chain(part.interiors()));
    for edge in rings.flat_map(LineString::lines) {
        if edge.start == edge.end {
            continue;
        }
        if edge.start.x == 180.0 && edge.end.x == 180.0 {
            let direction = if edge.start.y < edge.end.y { 1 } else { -1 };
            seam.push((edge.start.y.min(edge.end.y), direction));
            seam.push((edge.start.y.max(edge.end.y), -direction));
        } else if next.insert(vertex_key(edge.start), edge.end).is_some() {
            // Let the general overlay handle ambiguous junctions.
            return None;
        }
    }
    seam.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    let mut previous = -90.0;
    let mut active = 0;
    for (latitude, change) in seam {
        if previous < latitude && active != 0 {
            let south = Coord {
                x: 180.0,
                y: previous,
            };
            let north = Coord {
                x: 180.0,
                y: latitude,
            };
            let (start, end) = match active {
                1 => (south, north),
                -1 => (north, south),
                _ => return None,
            };
            if next.insert(vertex_key(start), end).is_some() {
                return None;
            }
        }
        active += change;
        previous = latitude;
    }

    let mut exteriors = Vec::new();
    let mut holes = Vec::new();
    let starts: Vec<_> = next.keys().copied().collect();
    for start in starts {
        let Some(mut current) = next.remove(&start) else {
            continue;
        };
        let mut ring = vec![current];
        while vertex_key(current) != start {
            current = next.remove(&vertex_key(current))?;
            ring.push(current);
        }
        let ring = remove_cut_vertices(&ring);
        match ring.winding_order()? {
            WindingOrder::CounterClockwise => exteriors.push(Polygon::new(ring, vec![])),
            WindingOrder::Clockwise => holes.push(ring),
        }
    }
    if !holes.is_empty() {
        let areas: Vec<_> = exteriors.iter().map(Area::unsigned_area).collect();
        for hole in holes {
            // Use the innermost shell for holes in islands. A hole can also
            // touch its shell at a point, so check for a strictly interior vertex.
            let owner = exteriors
                .iter()
                .enumerate()
                .filter(|(_, exterior)| hole.points().any(|point| exterior.contains(&point)))
                .map(|(index, _)| index)
                .min_by(|&a, &b| areas[a].total_cmp(&areas[b]))?;
            exteriors[owner].interiors_push(hole);
        }
    }
    Some(exteriors)
}

fn vertex_key(point: Coord<f64>) -> [u64; 2] {
    [point.x, point.y].map(|v| if v == 0.0 { 0 } else { v.to_bits() })
}

fn remove_cut_vertices(ring: &[Coord<f64>]) -> LineString<f64> {
    let mut result = Vec::with_capacity(ring.len());
    for (i, &point) in ring.iter().enumerate() {
        let previous = ring[(i + ring.len() - 1) % ring.len()];
        let next = ring[(i + 1) % ring.len()];
        if point.x == 180.0
            && (previous.x - 180.0) * (next.x - 180.0) < 0.0
            && (point.x - previous.x) * (next.y - point.y)
                == (point.y - previous.y) * (next.x - point.x)
        {
            // Clipping can introduce a redundant vertex where an edge crosses
            // the cut. Leaving it in would split an A5 great-circle arc.
            continue;
        }
        result.push(point);
    }
    let mut ring = LineString::new(result);
    ring.close();
    ring
}
