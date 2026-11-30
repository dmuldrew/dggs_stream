//! Rejoin polygon parts cut at the antimeridian before full-containment fills.

use geo::algorithm::orient::{Direction, Orient};
use geo::algorithm::winding_order::{Winding, WindingOrder};
use geo::{unary_union, Area, BoundingRect, Contains, MapCoordsInPlace};
use geo_types::{Coord, LineString, MultiPolygon, Polygon};
use rustc_hash::FxHashMap;

pub(crate) type LonLatBox = [f64; 4];

pub(crate) struct JoinedSeam {
    pub(crate) first_polygon: usize,
    pub(crate) source_bounds: Vec<LonLatBox>,
}

/// Rejoin RFC 7946-style cuts before full containment. An exact exterior edge on
/// each copy of the antimeridian identifies the parts that can share that boundary.
pub(crate) fn rejoin_antimeridian(multi: &mut MultiPolygon<f64>) -> Option<JoinedSeam> {
    if multi.0.len() < 2 {
        return None;
    }
    let [mut west, mut east] = [Vec::new(), Vec::new()];
    for (index, polygon) in multi.0.iter().enumerate() {
        let Some(seam) = antimeridian_side(polygon) else {
            continue;
        };
        let edges = if seam > 0.0 { &mut west } else { &mut east };
        edges.extend(
            polygon
                .exterior()
                .lines()
                .filter(|edge| edge.start.x == seam && edge.end.x == seam)
                .map(|edge| SeamEdge {
                    south: edge.start.y.min(edge.end.y),
                    north: edge.start.y.max(edge.end.y),
                    polygon: index,
                })
                .filter(|edge| edge.south < edge.north),
        );
    }
    if west.is_empty() || east.is_empty() {
        return None;
    }
    let mut turns = vec![None; multi.0.len()];
    mark_shared_edges(&mut west, &mut east, 0.0, &mut turns);
    mark_shared_edges(&mut east, &mut west, 360.0, &mut turns);
    if turns.iter().all(Option::is_none) {
        return None;
    }

    let mut seam = Vec::new();
    let mut other = Vec::new();
    let mut source_bounds = Vec::new();
    for (polygon, turn) in std::mem::take(&mut multi.0).into_iter().zip(turns) {
        if let Some(turn) = turn {
            // Unary union treats holes by winding. Polygon inputs can arrive with
            // either winding, including different windings across parts.
            let mut polygon = polygon.orient(Direction::Default);
            polygon.map_coords_in_place(|Coord { x, y }| Coord { x: x + turn, y });
            if let Some(bounds) = polygon.exterior().bounding_rect() {
                let (min, max) = (bounds.min(), bounds.max());
                source_bounds.push([min.x, min.y, max.x, max.y]);
            }
            seam.push(polygon);
        } else {
            other.push(polygon);
        }
    }
    let first_polygon = other.len();
    other.extend(join_seam_edges(&seam).unwrap_or_else(|| unary_union(&seam).0));
    multi.0 = other;
    Some(JoinedSeam {
        first_polygon,
        source_bounds,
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

/// Mark parts only where opposite seam edges have a positive latitude overlap.
/// The sweep keeps the farthest end of all opposite edges starting below this
/// edge's north end. Sorting avoids comparing every pair of edges.
fn mark_shared_edges(
    edges: &mut [SeamEdge],
    opposite: &mut [SeamEdge],
    turn: f64,
    turns: &mut [Option<f64>],
) {
    edges.sort_unstable_by(|a, b| a.north.total_cmp(&b.north));
    opposite.sort_unstable_by(|a, b| a.south.total_cmp(&b.south));
    let mut opposite = opposite.iter().peekable();
    let mut north = f64::NEG_INFINITY;
    for edge in edges {
        while let Some(other) = opposite.next_if(|other| other.south < edge.north) {
            north = north.max(other.north);
        }
        if north > edge.south {
            turns[edge.polygon] = Some(turn);
        }
    }
}

// On a common turn, valid cut parts can share boundary intervals on the cut.
// Cancel those intervals and trace the remaining rings using original vertices.
fn join_seam_edges(parts: &[Polygon<f64>]) -> Option<Vec<Polygon<f64>>> {
    let mut next = FxHashMap::default();
    let mut seam = Vec::new();
    let rings = parts
        .iter()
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
