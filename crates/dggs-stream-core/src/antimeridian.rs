//! Rejoin polygon parts cut at the antimeridian before full-containment fills.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use geo::algorithm::coordinate_position::CoordPos;
use geo::algorithm::dimensions::Dimensions;
use geo::algorithm::kernels::{Kernel, Orientation, RobustKernel};
use geo::algorithm::line_intersection::{line_intersection, LineIntersection};
use geo::algorithm::orient::{Direction, Orient};
use geo::algorithm::winding_order::{Winding, WindingOrder};
use geo::{unary_union, Area, BoundingRect, Contains, Intersects, MapCoordsInPlace, Relate};
use geo_types::{Coord, Line, LineString, MultiPolygon, Point, Polygon, Rect};
use rustc_hash::{FxHashMap, FxHashSet};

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
    // geo's `relate` (0.34) panics with a topology conflict when two parts
    // share an edge at -0.0 and 0.0; adding 0.0 turns -0.0 into 0.0.
    multi.map_coords_in_place(|c| Coord {
        x: c.x + 0.0,
        y: c.y + 0.0,
    });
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
        other.extend(joined.unwrap_or_else(|| union_parts(&parts)));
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
/// Any same-side intersection inside a final group marks that group for overlay.
fn merge_same_side_intersections(
    multi: &MultiPolygon<f64>,
    sides: &[Option<bool>],
    parents: &mut [usize],
) -> Vec<bool> {
    let mut overlay = vec![false; parents.len()];
    let mut process = |a: usize, b: usize, boundaries_touch: bool| {
        let u = seam_group(parents, a);
        let v = seam_group(parents, b);
        if u == v && overlay[u] {
            return;
        }
        if !boundaries_touch && !multi.0[a].intersects(&multi.0[b]) {
            return;
        }
        if u == v {
            overlay[u] = true;
            return;
        }
        let intersection = multi.0[a].relate(&multi.0[b]);
        if intersection.get(CoordPos::Inside, CoordPos::Inside) == Dimensions::TwoDimensional
            || intersection.get(CoordPos::OnBoundary, CoordPos::OnBoundary)
                == Dimensions::OneDimensional
        {
            parents[u.max(v)] = u.min(v);
            // Any merge between same-side groups itself requires overlay,
            // including when it brings earlier point contacts into the group.
            overlay[u.min(v)] = true;
        }
    };
    for east in [false, true] {
        let mut parts: Vec<_> = multi
            .0
            .iter()
            .enumerate()
            .filter(|(index, _)| sides[*index] == Some(east))
            .filter_map(|(index, polygon)| Some((index, polygon.exterior().bounding_rect()?)))
            .collect();
        let sweep_complete = boundary_contacts(multi, &parts, |a, b| process(a, b, true)).is_some();
        // When the sweep completes, the remaining candidates are nested
        // polygons. On a crossing or overlap, check every pair of boxes.
        parts.sort_unstable_by(|a, b| a.1.min().y.total_cmp(&b.1.min().y));
        for (a, b) in box_pairs(&parts, sweep_complete) {
            process(a, b, false);
        }
    }
    overlay
}

/// Stream overlapping pairs from parts sorted by minimum latitude.
fn box_pairs(
    parts: &[(usize, Rect<f64>)],
    nested_only: bool,
) -> impl Iterator<Item = (usize, usize)> + '_ {
    parts
        .iter()
        .enumerate()
        .flat_map(move |(index, &(a, first))| {
            parts[index + 1..]
                .iter()
                .take_while(move |(_, other)| other.min().y <= first.max().y)
                .filter(move |(_, second)| {
                    second.min().x <= first.max().x
                        && first.min().x <= second.max().x
                        && (!nested_only
                            || rect_within(&first, second)
                            || rect_within(second, &first))
                })
                .map(move |&(b, _)| (a.min(b), a.max(b)))
        })
}

fn rect_within(inner: &Rect<f64>, outer: &Rect<f64>) -> bool {
    outer.min().x <= inner.min().x
        && outer.min().y <= inner.min().y
        && inner.max().x <= outer.max().x
        && inner.max().y <= outer.max().y
}

#[derive(Clone, Copy)]
struct SweepSegment {
    lower: Coord<f64>,
    upper: Coord<f64>,
    part: usize,
}

fn lex_cmp(a: Coord<f64>, b: Coord<f64>) -> Ordering {
    // Inputs have finite coordinates. Use geometric equality for event order,
    // so signed zero cannot separate two endpoints on the same sweep line.
    a.y.partial_cmp(&b.y)
        .unwrap()
        .then_with(|| a.x.partial_cmp(&b.x).unwrap())
}

/// Pairs of parts whose boundaries touch, found with a Shamos-Hoey sweep. Only
/// segments that are adjacent along the sweep line are tested, so long parallel
/// parts with overlapping boxes cost O(n log n). Returns `None` as soon as the
/// boundaries of two parts cross or share a segment, because the sweep order is
/// no longer valid past a crossing.
fn boundary_contacts(
    multi: &MultiPolygon<f64>,
    parts: &[(usize, Rect<f64>)],
    mut contact: impl FnMut(usize, usize),
) -> Option<()> {
    let mut segments = Vec::new();
    for &(part, _) in parts {
        let polygon = &multi.0[part];
        let rings = std::iter::once(polygon.exterior()).chain(polygon.interiors());
        for edge in rings.flat_map(LineString::lines) {
            let (lower, upper) = match lex_cmp(edge.start, edge.end) {
                Ordering::Less => (edge.start, edge.end),
                Ordering::Greater => (edge.end, edge.start),
                Ordering::Equal => continue,
            };
            segments.push(SweepSegment { lower, upper, part });
        }
    }
    let mut events: Vec<_> = (0..segments.len())
        .flat_map(|index| {
            [
                (segments[index].lower, Some(index)),
                (segments[index].upper, None),
            ]
        })
        .collect();
    events.sort_unstable_by(|a, b| lex_cmp(a.0, b.0));

    let mut test = |a: usize, b: usize| -> Option<()> {
        let (a, b) = (&segments[a], &segments[b]);
        if a.part == b.part {
            return Some(());
        }
        match line_intersection(Line::new(a.lower, a.upper), Line::new(b.lower, b.upper)) {
            None => {}
            Some(LineIntersection::SinglePoint {
                is_proper: true, ..
            }) => return None,
            Some(LineIntersection::Collinear { intersection })
                if intersection.start != intersection.end =>
            {
                return None
            }
            Some(_) => contact(a.part.min(b.part), a.part.max(b.part)),
        }
        Some(())
    };
    let mut active: Vec<usize> = Vec::new();
    let mut run = Vec::new();
    let mut event = 0;
    while event < events.len() {
        let point = events[event].0;
        // Every active segment through `point` forms one contiguous run.
        let start = active.partition_point(|&s| {
            RobustKernel::orient2d(segments[s].lower, segments[s].upper, point)
                == Orientation::Clockwise
        });
        let mut end = start;
        while end < active.len()
            && RobustKernel::orient2d(
                segments[active[end]].lower,
                segments[active[end]].upper,
                point,
            ) == Orientation::Collinear
        {
            end += 1;
        }
        run.clear();
        run.extend_from_slice(&active[start..end]);
        while events.get(event).is_some_and(|e| e.0 == point) {
            run.extend(events[event].1);
            event += 1;
        }
        // All of these meet at `point`, so test them against each other once.
        for i in 0..run.len() {
            for j in i + 1..run.len() {
                test(run[i], run[j])?;
            }
        }
        run.retain(|&s| segments[s].upper != point);
        // Order the segments leaving `point` from left to right.
        run.sort_by(|&a, &b| {
            match RobustKernel::orient2d(point, segments[a].upper, segments[b].upper) {
                Orientation::Clockwise => Ordering::Less,
                Orientation::CounterClockwise => Ordering::Greater,
                Orientation::Collinear => Ordering::Equal,
            }
        });
        active.splice(start..end, run.iter().copied());
        let last = start + run.len();
        if start > 0 && start < active.len() {
            test(active[start - 1], active[start])?;
        }
        if !run.is_empty() && last < active.len() {
            test(active[last - 1], active[last])?;
        }
    }
    Some(())
}

/// A planar union of the parts that keeps every original vertex left on its
/// boundary and every hole the other parts do not reach. The overlay snaps to an
/// integer grid and drops collinear vertices: that could erase a tiny hole or
/// replace two A5 great-circle arcs with one.
fn union_parts(parts: &[AlignedPart]) -> Vec<Polygon<f64>> {
    let mut kept_holes = Vec::new();
    let stripped: Vec<_> = parts
        .iter()
        .enumerate()
        .map(|(index, part)| {
            let (exterior, interiors) = part.polygon.clone().into_inner();
            let mut touched = Vec::new();
            for hole in interiors {
                let area = Polygon::new(hole, vec![]);
                let isolated = area.bounding_rect().is_some_and(|bounds| {
                    parts.iter().enumerate().all(|(other, part)| {
                        other == index
                            || !box_overlaps_rect(&part.bounds, &bounds)
                            || !part.polygon.intersects(&area)
                    })
                });
                let (hole, _) = area.into_inner();
                if isolated {
                    kept_holes.push(hole);
                } else {
                    touched.push(hole);
                }
            }
            Polygon::new(exterior, touched)
        })
        .collect();
    let union = unary_union(stripped.iter());
    restore_union(parts, &stripped, union, kept_holes)
        .unwrap_or_else(|| unary_union(parts.iter().map(|part| &part.polygon)).0)
}

fn box_overlaps_rect(bounds: &LonLatBox, rect: &Rect<f64>) -> bool {
    bounds[0] <= rect.max().x
        && rect.min().x <= bounds[2]
        && bounds[1] <= rect.max().y
        && rect.min().y <= bounds[3]
}

fn restore_union(
    parts: &[AlignedPart],
    stripped: &[Polygon<f64>],
    union: MultiPolygon<f64>,
    kept_holes: Vec<LineString<f64>>,
) -> Option<Vec<Polygon<f64>>> {
    let [west, south, east, north] = parts.iter().map(|part| part.bounds).reduce(|a, b| {
        [
            a[0].min(b[0]),
            a[1].min(b[1]),
            a[2].max(b[2]),
            a[3].max(b[3]),
        ]
    })?;
    // The overlay grid step is at most 2^-30 of the larger extent.
    let tolerance = (east - west).max(north - south) * f64::powi(2.0, -24);
    let mut vertices = Vec::new();
    let mut vertex_sources = FxHashSet::default();
    for (source, polygon) in stripped.iter().enumerate() {
        for ring in std::iter::once(polygon.exterior()).chain(polygon.interiors()) {
            vertices.extend(ring.0.iter().copied());
            vertex_sources.extend(ring.0.iter().map(|&vertex| (vertex_key(vertex), source)));
        }
    }
    vertices.sort_unstable_by(|a, b| a.x.total_cmp(&b.x).then(a.y.total_cmp(&b.y)));
    vertices.dedup();
    let near = |west: f64, east: f64| {
        let start = vertices.partition_point(|v| v.x < west - tolerance);
        let end = vertices.partition_point(|v| v.x <= east + tolerance);
        &vertices[start..end]
    };
    let mut exposure = FxHashMap::default();
    let mut is_exposed = |vertex: Coord<f64>| {
        // A vertex strictly inside another part is inside the union too. Skip
        // its source rings, where its boundary position is already known.
        let key = vertex_key(vertex);
        *exposure.entry(key).or_insert_with(|| {
            !parts.iter().enumerate().any(|(source, part)| {
                let [west, south, east, north] = part.bounds;
                west < vertex.x
                    && vertex.x < east
                    && south < vertex.y
                    && vertex.y < north
                    && !vertex_sources.contains(&(key, source))
                    && part.polygon.contains(&Point::from(vertex))
            })
        })
    };
    let mut restore = |ring: &LineString<f64>| -> Option<LineString<f64>> {
        let coords = &ring.0[..ring.0.len().saturating_sub(1)];
        let snapped: Vec<_> = coords
            .iter()
            .map(|&c| {
                near(c.x, c.x)
                    .iter()
                    .map(|&v| (v, (v.x - c.x).hypot(v.y - c.y)))
                    .filter(|&(v, distance)| distance <= tolerance && is_exposed(v))
                    .min_by(|a, b| a.1.total_cmp(&b.1))
                    .map_or(c, |(v, _)| v)
            })
            .collect();
        let mut restored = Vec::with_capacity(snapped.len());
        let mut between = Vec::new();
        for (i, &a) in snapped.iter().enumerate() {
            let b = snapped[(i + 1) % snapped.len()];
            if restored.last() != Some(&a) {
                restored.push(a);
            }
            let (dx, dy) = (b.x - a.x, b.y - a.y);
            let length = dx.hypot(dy);
            if length == 0.0 {
                continue;
            }
            between.clear();
            between.extend(
                near(a.x.min(b.x), a.x.max(b.x))
                    .iter()
                    .filter(|v| {
                        **v != a
                            && **v != b
                            && v.y >= a.y.min(b.y) - tolerance
                            && v.y <= a.y.max(b.y) + tolerance
                    })
                    .filter_map(|&v| {
                        let t = ((v.x - a.x) * dx + (v.y - a.y) * dy) / (length * length);
                        let offset = (dx * (v.y - a.y) - dy * (v.x - a.x)).abs() / length;
                        (t > 0.0 && t < 1.0 && offset <= tolerance && is_exposed(v))
                            .then_some((t, v))
                    }),
            );
            between.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
            for &(_, v) in &between {
                if restored.last() != Some(&v) {
                    restored.push(v);
                }
            }
        }
        while restored.len() > 1 && restored.first() == restored.last() {
            restored.pop();
        }
        (restored.len() >= 3).then(|| remove_cut_vertices(&restored))
    };
    let mut polygons = Vec::with_capacity(union.0.len());
    for polygon in &union.0 {
        let exterior = restore(polygon.exterior())?;
        let interiors = polygon
            .interiors()
            .iter()
            .filter_map(&mut restore)
            .collect();
        polygons.push(Polygon::new(exterior, interiors));
    }
    attach_holes(&mut polygons, kept_holes)?;
    Some(polygons)
}

/// Give each hole to the innermost shell that contains it. A hole can also
/// touch its shell at a point, so check for a strictly interior vertex.
fn attach_holes(polygons: &mut [Polygon<f64>], holes: Vec<LineString<f64>>) -> Option<()> {
    if holes.is_empty() {
        return Some(());
    }
    let shells: Vec<_> = polygons
        .iter()
        .map(|polygon| Polygon::new(polygon.exterior().clone(), vec![]))
        .collect();
    let areas: Vec<_> = shells.iter().map(Area::unsigned_area).collect();
    for hole in holes {
        let owner = shells
            .iter()
            .enumerate()
            .filter(|(_, shell)| hole.points().any(|point| shell.contains(&point)))
            .map(|(index, _)| index)
            .min_by(|&a, &b| areas[a].total_cmp(&areas[b]))?;
        polygons[owner].interiors_push(hole);
    }
    Some(())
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
    attach_holes(&mut exteriors, holes)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use geo::Validation;

    fn brute_force(multi: &MultiPolygon<f64>) -> (bool, FxHashSet<(usize, usize)>) {
        let segments: Vec<_> = multi
            .0
            .iter()
            .enumerate()
            .flat_map(|(part, polygon)| polygon.exterior().lines().map(move |line| (part, line)))
            .collect();
        let mut invalid = false;
        let mut contacts = FxHashSet::default();
        for (i, &(a, first)) in segments.iter().enumerate() {
            for &(b, second) in &segments[i + 1..] {
                if a == b {
                    continue;
                }
                match line_intersection(first, second) {
                    None => {}
                    Some(LineIntersection::SinglePoint {
                        is_proper: true, ..
                    }) => invalid = true,
                    Some(LineIntersection::Collinear { intersection })
                        if intersection.start != intersection.end =>
                    {
                        invalid = true
                    }
                    Some(_) => {
                        contacts.insert((a.min(b), a.max(b)));
                    }
                }
            }
        }
        (invalid, contacts)
    }

    #[test]
    fn sweep_finds_every_boundary_contact() {
        // Small integer coordinates produce many shared vertices, vertices on
        // edges, crossings and collinear overlaps.
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        let mut next = move |range: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % range) as f64
        };
        let (mut valid_with_contacts, mut invalid) = (0, 0);
        for _ in 0..3000 {
            let count = 2 + next(5) as usize;
            let polygons: Vec<_> = (0..count)
                .filter_map(|_| {
                    let points: Vec<_> = (0..3)
                        .map(|_| Coord {
                            x: next(7),
                            y: next(7),
                        })
                        .collect();
                    let polygon = Polygon::new(LineString::new(points), vec![]);
                    (polygon.unsigned_area() > 0.0).then_some(polygon)
                })
                .collect();
            let multi = MultiPolygon::new(polygons);
            let parts: Vec<_> = multi
                .0
                .iter()
                .enumerate()
                .map(|(index, polygon)| (index, polygon.bounding_rect().unwrap()))
                .collect();
            let (crossing, expected) = brute_force(&multi);
            let mut contacts = FxHashSet::default();
            let sweep = boundary_contacts(&multi, &parts, |a, b| {
                contacts.insert((a, b));
            });
            match sweep {
                Some(()) => {
                    assert!(!crossing, "missed a crossing in {multi:?}");
                    assert_eq!(contacts, expected, "{multi:?}");
                    valid_with_contacts += usize::from(!contacts.is_empty());
                }
                None => {
                    assert!(crossing, "false crossing in {multi:?}");
                    invalid += 1;
                }
            }
        }
        assert!(valid_with_contacts > 100 && invalid > 100);
    }

    /// A part with counterclockwise exterior, already shifted next to x = 180.
    fn part(exterior: &[(f64, f64)]) -> AlignedPart {
        let polygon = Polygon::new(LineString::from(exterior.to_vec()), vec![]);
        let rect = polygon.bounding_rect().unwrap();
        AlignedPart {
            polygon,
            bounds: [rect.min().x, rect.min().y, rect.max().x, rect.max().y],
        }
    }

    fn rectangle(west: f64, south: f64, east: f64, north: f64) -> AlignedPart {
        part(&[(west, south), (east, south), (east, north), (west, north)])
    }

    /// The vertices of a closed ring, sorted because the start vertex can vary.
    fn sorted_vertices(ring: &LineString<f64>) -> Vec<(f64, f64)> {
        assert!(ring.is_closed());
        let mut vertices: Vec<_> = ring.0[1..].iter().map(|c| (c.x, c.y)).collect();
        vertices.sort_by(|a, b| a.partial_cmp(b).unwrap());
        vertices
    }

    // `rejoin_antimeridian` falls back to `union_parts` when `join_seam_edges`
    // returns `None`, so only direct calls show that the fast path succeeds.
    #[test]
    fn join_seam_edges_rejoins_a_split_rectangle() {
        let parts = [
            rectangle(175.0, 10.0, 180.0, 15.0),
            rectangle(180.0, 10.0, 185.0, 15.0),
        ];
        let joined = join_seam_edges(&parts).expect("should rejoin split rectangle");
        assert_eq!(joined.len(), 1);
        assert!(joined[0].is_valid());
        assert_eq!(joined[0].unsigned_area(), 50.0);
        assert!(joined[0].interiors().is_empty());
        // The collinear vertices on the cut are gone.
        assert_eq!(
            sorted_vertices(joined[0].exterior()),
            [(175.0, 10.0), (175.0, 15.0), (185.0, 10.0), (185.0, 15.0)]
        );
    }

    #[test]
    fn join_seam_edges_rejoins_notches_into_a_hole() {
        let west = part(&[
            (170.0, 0.0),
            (180.0, 0.0),
            (180.0, 10.0),
            (175.0, 10.0),
            (175.0, 15.0),
            (180.0, 15.0),
            (180.0, 25.0),
            (170.0, 25.0),
        ]);
        let east = part(&[
            (180.0, 0.0),
            (190.0, 0.0),
            (190.0, 25.0),
            (180.0, 25.0),
            (180.0, 15.0),
            (185.0, 15.0),
            (185.0, 10.0),
            (180.0, 10.0),
        ]);
        let joined = join_seam_edges(&[west, east]).expect("should rejoin notched parts");
        assert_eq!(joined.len(), 1);
        assert!(joined[0].is_valid());
        assert_eq!(joined[0].unsigned_area(), 450.0);
        assert_eq!(
            sorted_vertices(joined[0].exterior()),
            [(170.0, 0.0), (170.0, 25.0), (190.0, 0.0), (190.0, 25.0)]
        );
        assert_eq!(joined[0].interiors().len(), 1);
        assert_eq!(
            sorted_vertices(&joined[0].interiors()[0]),
            [(175.0, 10.0), (175.0, 15.0), (185.0, 10.0), (185.0, 15.0)]
        );
    }

    #[test]
    fn join_seam_edges_rejects_a_shared_vertex_off_the_seam() {
        // Both triangles have an edge starting at (175, 10).
        let parts = [
            part(&[(175.0, 10.0), (180.0, 10.0), (175.0, 15.0)]),
            part(&[(175.0, 10.0), (176.0, 10.0), (175.0, 15.0)]),
        ];
        assert!(join_seam_edges(&parts).is_none());
    }

    #[test]
    fn join_seam_edges_rejects_overlapping_parts_on_one_side() {
        // Staggered latitudes keep every vertex distinct, so the duplicate
        // vertex check passes and the seam winding reaches 2 at latitude 11.
        let parts = [
            rectangle(175.0, 10.0, 180.0, 15.0),
            rectangle(174.0, 11.0, 180.0, 16.0),
            rectangle(173.0, 12.0, 180.0, 17.0),
        ];
        assert!(join_seam_edges(&parts).is_none());
    }

    #[test]
    fn rejoin_antimeridian_reports_source_bounds_for_each_group() {
        // Two split rectangles at separate latitudes around an inland polygon.
        let inland = rectangle(0.0, 0.0, 5.0, 5.0).polygon;
        let mut multi = MultiPolygon::new(vec![
            rectangle(175.0, 10.0, 180.0, 15.0).polygon,
            inland.clone(),
            rectangle(-180.0, 10.0, -175.0, 15.0).polygon,
            rectangle(170.0, 30.0, 180.0, 35.0).polygon,
            rectangle(-180.0, 30.0, -170.0, 35.0).polygon,
        ]);
        let seam = rejoin_antimeridian(&mut multi).expect("split rectangles should be rejoined");

        // Polygons away from the seam come first and have no source bounds.
        assert_eq!(multi.0.len(), 3);
        assert_eq!(multi.0[0], inland);
        assert!(seam.source_bounds_for(0).is_none());

        // Eastern parts are shifted by +360 to sit next to the western ones.
        assert_eq!(
            sorted_vertices(multi.0[1].exterior()),
            [(175.0, 10.0), (175.0, 15.0), (185.0, 10.0), (185.0, 15.0)]
        );
        assert_eq!(
            seam.source_bounds_for(1).unwrap(),
            [[175.0, 10.0, 180.0, 15.0], [180.0, 10.0, 185.0, 15.0]]
        );
        assert_eq!(
            sorted_vertices(multi.0[2].exterior()),
            [(170.0, 30.0), (170.0, 35.0), (190.0, 30.0), (190.0, 35.0)]
        );
        assert_eq!(
            seam.source_bounds_for(2).unwrap(),
            [[170.0, 30.0, 180.0, 35.0], [180.0, 30.0, 190.0, 35.0]]
        );
        assert!(seam.source_bounds_for(3).is_none());
    }

    #[test]
    fn rejoin_antimeridian_leaves_unconnected_parts_untouched() {
        let inland = [
            rectangle(10.0, 10.0, 20.0, 20.0),
            rectangle(30.0, 10.0, 40.0, 20.0),
        ];
        // Both sides reach the seam, but at latitudes that do not overlap.
        let disjoint = [
            rectangle(175.0, 10.0, 180.0, 15.0),
            rectangle(-180.0, 20.0, -175.0, 25.0),
        ];
        for parts in [inland, disjoint] {
            let original = MultiPolygon::new(parts.map(|part| part.polygon).to_vec());
            let mut multi = original.clone();
            assert!(rejoin_antimeridian(&mut multi).is_none());
            assert_eq!(multi, original);
        }
    }

    // ── antimeridian_side ──────────────────────────────────────────────────

    /// A polygon whose exterior has an edge exactly at x = 180 returns the seam.
    #[test]
    fn antimeridian_side_detects_positive_seam() {
        let poly = Polygon::new(
            LineString::new(vec![
                Coord { x: 175.0, y: 10.0 },
                Coord { x: 180.0, y: 10.0 },
                Coord { x: 180.0, y: 20.0 },
                Coord { x: 175.0, y: 20.0 },
            ]),
            vec![],
        );
        assert_eq!(antimeridian_side(&poly), Some(180.0));
    }

    /// A polygon whose exterior has an edge exactly at x = -180 returns the seam.
    #[test]
    fn antimeridian_side_detects_negative_seam() {
        let poly = Polygon::new(
            LineString::new(vec![
                Coord { x: -180.0, y: 10.0 },
                Coord { x: -175.0, y: 10.0 },
                Coord { x: -175.0, y: 20.0 },
                Coord { x: -180.0, y: 20.0 },
            ]),
            vec![],
        );
        assert_eq!(antimeridian_side(&poly), Some(-180.0));
    }

    /// A polygon with no edge on the antimeridian returns None.
    #[test]
    fn antimeridian_side_returns_none_for_interior_polygon() {
        let poly = Polygon::new(
            LineString::new(vec![
                Coord { x: 10.0, y: 10.0 },
                Coord { x: 20.0, y: 10.0 },
                Coord { x: 20.0, y: 20.0 },
                Coord { x: 10.0, y: 20.0 },
            ]),
            vec![],
        );
        assert_eq!(antimeridian_side(&poly), None);
    }

    /// A polygon with a vertex on the antimeridian but no full vertical edge
    /// should return None (the edge must be vertical, i.e., start.x == end.x).
    #[test]
    fn antimeridian_side_requires_full_vertical_edge() {
        let poly = Polygon::new(
            LineString::new(vec![
                Coord { x: 175.0, y: 10.0 },
                Coord { x: 180.0, y: 15.0 },
                Coord { x: 175.0, y: 20.0 },
                Coord { x: 170.0, y: 15.0 },
            ]),
            vec![],
        );
        assert_eq!(antimeridian_side(&poly), None);
    }

    /// A polygon with a hole that extends to the opposite side of the cut is rejected.
    #[test]
    fn antimeridian_side_rejects_hole_on_opposite_side() {
        let poly = Polygon::new(
            LineString::new(vec![
                Coord { x: 175.0, y: 10.0 },
                Coord { x: 180.0, y: 10.0 },
                Coord { x: 180.0, y: 20.0 },
                Coord { x: 175.0, y: 20.0 },
            ]),
            vec![LineString::new(vec![
                Coord { x: -180.0, y: 12.0 },
                Coord { x: -175.0, y: 12.0 },
                Coord { x: -175.0, y: 18.0 },
                Coord { x: -180.0, y: 18.0 },
            ])],
        );
        assert_eq!(antimeridian_side(&poly), None);
    }

    /// A polygon entirely within valid latitude bounds passes validation.
    #[test]
    fn antimeridian_side_accepts_valid_range() {
        let poly = Polygon::new(
            LineString::new(vec![
                Coord { x: 0.0, y: 0.0 },
                Coord { x: 180.0, y: 0.0 },
                Coord { x: 180.0, y: 90.0 },
                Coord { x: 0.0, y: 90.0 },
            ]),
            vec![],
        );
        assert_eq!(antimeridian_side(&poly), Some(180.0));
    }

    /// A polygon with a vertex outside [-90, 90] latitude is rejected.
    #[test]
    fn antimeridian_side_rejects_out_of_range_latitude() {
        let poly = Polygon::new(
            LineString::new(vec![
                Coord { x: 175.0, y: 91.0 },
                Coord { x: 180.0, y: 91.0 },
                Coord { x: 180.0, y: 20.0 },
                Coord { x: 175.0, y: 20.0 },
            ]),
            vec![],
        );
        assert_eq!(antimeridian_side(&poly), None);
    }

    // ── group_seam_edges ───────────────────────────────────────────────────

    /// Two edges from different polygons that overlap in latitude are merged.
    #[test]
    fn group_seam_edges_merges_overlapping_intervals() {
        let mut edges = vec![
            SeamEdge {
                south: 10.0,
                north: 20.0,
                polygon: 0,
            },
            SeamEdge {
                south: 15.0,
                north: 25.0,
                polygon: 1,
            },
        ];
        let parents = group_seam_edges(&mut edges, 2);
        // Both polygons should be in the same parent group after merging.
        assert_eq!(parents[0], parents[1], "overlapping intervals should merge");
    }

    /// Two edges that only touch at a single point are NOT merged.
    #[test]
    fn group_seam_edges_does_not_merge_point_touch() {
        let mut edges = vec![
            SeamEdge {
                south: 10.0,
                north: 20.0,
                polygon: 0,
            },
            SeamEdge {
                south: 20.0,
                north: 30.0,
                polygon: 1,
            },
        ];
        let parents = group_seam_edges(&mut edges, 2);
        assert_eq!(parents[0], 0);
        assert_eq!(parents[1], 1);
    }

    /// Disjoint intervals remain in separate groups.
    #[test]
    fn group_seam_edges_keeps_disjoint_intervals_apart() {
        let mut edges = vec![
            SeamEdge {
                south: 10.0,
                north: 15.0,
                polygon: 0,
            },
            SeamEdge {
                south: 20.0,
                north: 30.0,
                polygon: 1,
            },
        ];
        let parents = group_seam_edges(&mut edges, 2);
        assert_eq!(parents[0], 0);
        assert_eq!(parents[1], 1);
    }

    /// Transitive merging: A overlaps B, B overlaps C, so all three merge.
    #[test]
    fn group_seam_edges_transitive_merge() {
        let mut edges = vec![
            SeamEdge {
                south: 10.0,
                north: 20.0,
                polygon: 0,
            },
            SeamEdge {
                south: 15.0,
                north: 30.0,
                polygon: 1,
            },
            SeamEdge {
                south: 25.0,
                north: 40.0,
                polygon: 2,
            },
        ];
        let parents = group_seam_edges(&mut edges, 3);
        assert_eq!(parents[0], parents[1], "A-B overlap should merge");
        assert_eq!(parents[1], parents[2], "B-C overlap should merge");
    }

    /// Polygons 1 and 2 are far apart, but polygon 0 has a seam edge along each.
    #[test]
    fn group_seam_edges_connects_groups_through_a_polygon_with_two_edges() {
        let mut edges = vec![
            SeamEdge {
                south: 10.0,
                north: 15.0,
                polygon: 1,
            },
            SeamEdge {
                south: 12.0,
                north: 17.0,
                polygon: 0,
            },
            SeamEdge {
                south: 30.0,
                north: 35.0,
                polygon: 2,
            },
            SeamEdge {
                south: 32.0,
                north: 37.0,
                polygon: 0,
            },
        ];
        assert_eq!(group_seam_edges(&mut edges, 3), [0, 0, 0]);
    }

    /// The third edge overlaps only the first, not the shorter one in between.
    #[test]
    fn group_seam_edges_compares_with_the_edge_reaching_farthest_north() {
        let mut edges = vec![
            SeamEdge {
                south: 10.0,
                north: 40.0,
                polygon: 0,
            },
            SeamEdge {
                south: 15.0,
                north: 20.0,
                polygon: 1,
            },
            SeamEdge {
                south: 25.0,
                north: 30.0,
                polygon: 2,
            },
        ];
        assert_eq!(group_seam_edges(&mut edges, 3), [0, 0, 0]);
    }

    /// Edges arrive in polygon order, so a northern one can come first.
    #[test]
    fn group_seam_edges_sorts_its_input() {
        let mut edges = vec![
            SeamEdge {
                south: 20.0,
                north: 30.0,
                polygon: 0,
            },
            SeamEdge {
                south: 10.0,
                north: 15.0,
                polygon: 1,
            },
        ];
        assert_eq!(group_seam_edges(&mut edges, 2), [0, 1]);
    }
}
