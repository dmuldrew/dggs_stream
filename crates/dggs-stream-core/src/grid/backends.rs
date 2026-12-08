//! Static grid indexing backends used by the scanline walker.

use super::*;

#[derive(Clone, Copy)]
struct CachedSpanPoly {
    cell: u64,
    n: u8,
    min_lon: f64,
    max_lon: f64,
    min_lat: f64,
    max_lat: f64,
    verts: [(f64, f64); 6],
    edge_dx: [f64; 6],
    edge_dy: [f64; 6],
    edge_rhs: [f64; 6],
}

impl CachedSpanPoly {
    /// Build a strictly convex CCW polygon with inward-shrunken half-plane offsets
    /// `edge_rhs[i] = margin * len` so any point `(lon, lat)` satisfying every half-plane
    /// is safely inside `cell`'s true spherical/projected boundary.
    fn from_ring(
        cell: u64,
        ring: &[(f64, f64)],
        rel_margin: f64,
        quad_margin: f64,
        abs_margin: f64,
    ) -> Option<Self> {
        let n = ring.len();
        if n != 5 && n != 6 {
            return None;
        }
        let mut verts = [(0.0, 0.0); 6];
        let (mut min_lon, mut max_lon) = (f64::INFINITY, f64::NEG_INFINITY);
        let (mut min_lat, mut max_lat) = (f64::INFINITY, f64::NEG_INFINITY);
        for (i, &(lon, lat)) in ring.iter().enumerate() {
            if !lon.is_finite() || !lat.is_finite() {
                return None;
            }
            verts[i] = (lon, lat);
            min_lon = min_lon.min(lon);
            max_lon = max_lon.max(lon);
            min_lat = min_lat.min(lat);
            max_lat = max_lat.max(lat);
        }
        if min_lon <= -179.0 || max_lon >= 179.0 || max_lon - min_lon > 30.0 {
            return None;
        }
        if min_lat <= -80.5 || max_lat >= 80.5 {
            return None;
        }

        let mut area2 = 0.0;
        for i in 0..n {
            let (x1, y1) = verts[i];
            let (x2, y2) = verts[(i + 1) % n];
            area2 += x1 * y2 - x2 * y1;
        }
        if !area2.is_finite() || area2.abs() < 1e-18 {
            return None;
        }
        if area2 < 0.0 {
            verts[..n].reverse();
        }

        // Verify strict CCW convexity before precomputing inward half-planes.
        for i in 0..n {
            let p0 = verts[i];
            let p1 = verts[(i + 1) % n];
            let p2 = verts[(i + 2) % n];
            let cross = (p1.0 - p0.0) * (p2.1 - p1.1) - (p1.1 - p0.1) * (p2.0 - p1.0);
            if !cross.is_finite() || cross <= 0.0 {
                return None;
            }
        }

        let mut edge_dx = [0.0; 6];
        let mut edge_dy = [0.0; 6];
        let mut edge_rhs = [0.0; 6];
        for i in 0..n {
            let p = verts[i];
            let q = verts[(i + 1) % n];
            let dx = q.0 - p.0;
            let dy = q.1 - p.1;
            let len = dx.hypot(dy);
            if !len.is_finite() || len <= 0.0 {
                return None;
            }
            let margin = rel_margin * len + quad_margin * len * len + abs_margin;
            let rhs = margin * len;
            if !rhs.is_finite() {
                return None;
            }
            edge_dx[i] = dx;
            edge_dy[i] = dy;
            edge_rhs[i] = rhs;
        }

        Some(Self {
            cell,
            n: n as u8,
            min_lon,
            max_lon,
            min_lat,
            max_lat,
            verts,
            edge_dx,
            edge_dy,
            edge_rhs,
        })
    }

    /// Return the horizontal longitude interval `[lon_lo, lon_hi]` along `lat` guaranteed
    /// to lie strictly inside the polygon by each edge's inward margin.
    #[inline]
    fn horizontal_span(&self, lat: f64) -> Option<(f64, f64)> {
        if lat < self.min_lat || lat > self.max_lat {
            return None;
        }
        let mut lon_lo = self.min_lon;
        let mut lon_hi = self.max_lon;
        for i in 0..self.n as usize {
            let dy = self.edge_dy[i];
            let p = self.verts[i];
            let c = self.edge_dx[i] * (lat - p.1) - self.edge_rhs[i];
            if dy == 0.0 {
                if c < 0.0 {
                    return None;
                }
            } else if dy > 0.0 {
                lon_hi = lon_hi.min(p.0 + c / dy);
            } else {
                lon_lo = lon_lo.max(p.0 + c / dy);
            }
        }
        (lon_lo <= lon_hi).then_some((lon_lo, lon_hi))
    }
}

/// Two-row scanline cache of convex cell polygons for exact interior run skipping.
struct PolygonSpanCache {
    res: u8,
    prev_row: Vec<CachedSpanPoly>,
    curr_row: Vec<CachedSpanPoly>,
    prev_cursor: usize,
    active: Option<(u64, f64, f64)>,
    last_uncacheable: u64,
}

thread_local! {
    /// One span cache per thread, recycled across indexers: a walk builds a fresh
    /// indexer for every chunk, and one-row chunks would otherwise allocate both row
    /// buffers per chunk.
    static SPAN_CACHE_POOL: std::cell::Cell<Option<PolygonSpanCache>> =
        const { std::cell::Cell::new(None) };
}

impl PolygonSpanCache {
    /// A cleared cache for `res`, reusing this thread's pooled buffers when available.
    fn pooled(res: u8) -> Self {
        match SPAN_CACHE_POOL.take() {
            Some(mut cache) => {
                cache.prev_row.clear();
                cache.curr_row.clear();
                cache.res = res;
                cache.prev_cursor = 0;
                cache.active = None;
                cache.last_uncacheable = 0;
                cache
            }
            None => Self::new(res),
        }
    }

    /// Hand the buffers back for the next indexer on this thread.
    fn recycle(self) {
        SPAN_CACHE_POOL.set(Some(self));
    }

    fn new(res: u8) -> Self {
        Self {
            res,
            prev_row: Vec::with_capacity(64),
            curr_row: Vec::with_capacity(64),
            prev_cursor: 0,
            active: None,
            last_uncacheable: 0,
        }
    }

    fn begin_row(&mut self, max_res: u8) {
        if self.res != max_res {
            self.prev_row.clear();
            self.curr_row.clear();
            self.res = max_res;
        } else if !self.curr_row.is_empty() {
            std::mem::swap(&mut self.prev_row, &mut self.curr_row);
            self.curr_row.clear();
        }
        self.prev_cursor = 0;
        self.active = None;
        self.last_uncacheable = 0;
    }

    #[inline]
    fn push_curr(&mut self, poly: CachedSpanPoly) {
        if self.curr_row.last().map(|p| p.cell) != Some(poly.cell) && self.curr_row.len() < 256 {
            self.curr_row.push(poly);
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[inline]
    fn index_batch(
        &mut self,
        lat_deg: f64,
        lon_col0: f64,
        dlon: f64,
        start_col: usize,
        out: &mut [u64],
        mut fallback: impl FnMut(usize) -> u64,
        mut build_poly: impl FnMut(u64) -> Option<CachedSpanPoly>,
    ) {
        let mut k = 0;
        while k < out.len() {
            let col = start_col + k;
            let lon = lon_col0 + col as f64 * dlon;
            if let Some((cell, span_lo, span_hi)) = self.active {
                if lon >= span_lo && lon <= span_hi {
                    let remaining_steps = ((span_hi - lon) / dlon).floor().max(0.0);
                    let max_rem = out.len() - k;
                    let step_count = if remaining_steps < max_rem as f64 {
                        (remaining_steps as usize) + 1
                    } else {
                        max_rem
                    };
                    let mut end_k = (k + step_count).min(out.len());
                    while end_k > k + 1
                        && lon_col0 + (start_col + end_k - 1) as f64 * dlon > span_hi
                    {
                        end_k -= 1;
                    }
                    out[k..end_k].fill(cell);
                    k = end_k;
                    continue;
                }
                if lon > span_hi {
                    self.active = None;
                }
            }

            if !(-179.0..=179.0).contains(&lon) {
                out[k] = fallback(col);
                k += 1;
                continue;
            }

            while self.prev_cursor < self.prev_row.len()
                && self.prev_row[self.prev_cursor].max_lon < lon
            {
                self.prev_cursor += 1;
            }
            let probe_end = (self.prev_cursor + 4).min(self.prev_row.len());
            let mut matched_prev = None;
            for poly in &self.prev_row[self.prev_cursor..probe_end] {
                if lon >= poly.min_lon && lon <= poly.max_lon {
                    if let Some((span_lo, span_hi)) = poly.horizontal_span(lat_deg) {
                        if lon >= span_lo && lon <= span_hi {
                            matched_prev = Some((*poly, span_lo, span_hi));
                            break;
                        }
                    }
                }
            }
            if let Some((poly, span_lo, span_hi)) = matched_prev {
                self.push_curr(poly);
                self.active = Some((poly.cell, span_lo, span_hi));
                let remaining_steps = ((span_hi - lon) / dlon).floor().max(0.0);
                let max_rem = out.len() - k;
                let step_count = if remaining_steps < max_rem as f64 {
                    (remaining_steps as usize) + 1
                } else {
                    max_rem
                };
                let mut end_k = (k + step_count).min(out.len());
                while end_k > k + 1 && lon_col0 + (start_col + end_k - 1) as f64 * dlon > span_hi {
                    end_k -= 1;
                }
                out[k..end_k].fill(poly.cell);
                k = end_k;
                continue;
            }

            let cell = fallback(col);
            out[k] = cell;
            k += 1;
            if cell == 0 || cell == self.last_uncacheable {
                continue;
            }

            let poly = if let Some(&last) = self.curr_row.last().filter(|p| p.cell == cell) {
                Some(last)
            } else if let Some(&prev) = self.prev_row[self.prev_cursor..probe_end]
                .iter()
                .find(|p| p.cell == cell)
            {
                self.push_curr(prev);
                Some(prev)
            } else if let Some(built) = build_poly(cell) {
                self.push_curr(built);
                Some(built)
            } else {
                self.last_uncacheable = cell;
                None
            };
            if let Some(poly) = poly {
                if let Some((span_lo, span_hi)) = poly.horizontal_span(lat_deg) {
                    if lon <= span_hi {
                        self.active = Some((cell, span_lo, span_hi));
                    }
                }
            }
        }
    }
}

/// Per-window indexer state for [`H3Backend`].
pub struct H3Indexer {
    lat_lng: LatLngIndexer,
    resolutions: Vec<Resolution>,
    span_cache: Option<PolygonSpanCache>,
}

impl Drop for H3Indexer {
    fn drop(&mut self) {
        if let Some(cache) = self.span_cache.take() {
            cache.recycle();
        }
    }
}

/// Precomputed row constants for [`H3Backend`] polygon-span batch indexing.
#[derive(Clone, Copy)]
pub(crate) struct H3RowState {
    lat_deg: f64,
    lon_col0: f64,
    dlon: f64,
    exact: ExactLon,
    res: Resolution,
}

/// Static [`GridBackend`] implementation for Uber H3 (`h3o`).
#[derive(Clone, Copy, Debug, Default)]
pub struct H3Backend;

impl GridBackend for H3Backend {
    type Point = LatLng;
    type Indexer = H3Indexer;

    #[inline]
    fn new_indexer(resolutions: &[u8]) -> Self::Indexer {
        let h3_res = resolutions
            .iter()
            .map(|&r| Resolution::try_from(r).expect("validated H3 resolution"))
            .collect();
        H3Indexer {
            lat_lng: LatLngIndexer::default(),
            resolutions: h3_res,
            span_cache: None,
        }
    }

    #[inline(always)]
    fn make_point(lon: f64, lat: f64) -> Option<Self::Point> {
        LatLng::new(lat, lon).ok()
    }

    #[inline(always)]
    fn index_all(
        indexer: &mut Self::Indexer,
        point: Self::Point,
        _resolutions: &[u8],
        out: &mut [u64],
    ) {
        crate::aggregator::multi_horizon::profile::index_all(
            &mut indexer.lat_lng,
            point,
            &indexer.resolutions,
            out,
        );
    }
}

impl RowBatchBackend for H3Backend {
    type RowState = H3RowState;
    const SUPPORTS_ROW_BATCH: bool = true;
    const SUPPORTS_MULTI_RES_ROW_BATCH: bool = false;

    #[inline]
    fn prepare_row(
        indexer: &mut Self::Indexer,
        lat_deg: f64,
        lon_col0_deg: f64,
        dlon_deg: f64,
        exact: ExactLon,
        max_res: u8,
    ) -> Option<Self::RowState> {
        if !lat_deg.is_finite()
            || !lon_col0_deg.is_finite()
            || !dlon_deg.is_finite()
            || dlon_deg <= 0.0
            || lat_deg.abs() > 80.0
            || !(4..=15).contains(&max_res)
        {
            return None;
        }
        let res = Resolution::try_from(max_res).ok()?;
        let cell_width_deg = (2.0 * res.edge_length_km() / 111.32) / lat_deg.to_radians().cos();
        if !cell_width_deg.is_finite() || cell_width_deg < 3.5 * dlon_deg {
            return None;
        }
        let cache = indexer
            .span_cache
            .get_or_insert_with(|| PolygonSpanCache::pooled(max_res));
        cache.begin_row(max_res);
        Some(H3RowState {
            lat_deg,
            lon_col0: lon_col0_deg,
            dlon: dlon_deg,
            exact,
            res,
        })
    }

    #[inline(always)]
    fn index_row_batch(
        indexer: &mut Self::Indexer,
        state: &Self::RowState,
        start_col: usize,
        out: &mut [u64],
    ) {
        let lat_lng = &mut indexer.lat_lng;
        let cache = indexer
            .span_cache
            .get_or_insert_with(|| PolygonSpanCache::pooled(u8::from(state.res)));
        let res = state.res;
        let lat_deg = state.lat_deg;
        let exact = state.exact;
        cache.index_batch(
            lat_deg,
            state.lon_col0,
            state.dlon,
            start_col,
            out,
            |col| {
                let lon = exact.at(col);
                LatLng::new(lat_deg, lon)
                    .ok()
                    .and_then(|ll| lat_lng.to_cells(ll, std::iter::once(res)).next())
                    .map(u64::from)
                    .unwrap_or(0)
            },
            |cell| {
                let idx = CellIndex::try_from(cell).ok()?;
                if idx.is_pentagon() {
                    return None;
                }
                let boundary = idx.boundary();
                if boundary.len() != 6 {
                    return None;
                }
                let mut ring = [(0.0, 0.0); 6];
                for (dst, v) in ring.iter_mut().zip(boundary.iter()) {
                    *dst = (v.lng(), v.lat());
                }
                CachedSpanPoly::from_ring(cell, &ring, 0.005, 0.05, 1e-6)
            },
        );
    }

    #[inline(always)]
    fn parents_from_finest(finest_cell: u64, _max_res: u8, resolutions: &[u8], out: &mut [u64]) {
        debug_assert_eq!(resolutions.len(), 1);
        out[0] = finest_cell;
    }
}

/// Per-window indexer state for [`A5Backend`].
pub struct A5Indexer {
    span_cache: Option<PolygonSpanCache>,
}

impl Drop for A5Indexer {
    fn drop(&mut self) {
        if let Some(cache) = self.span_cache.take() {
            cache.recycle();
        }
    }
}

/// Precomputed row constants for [`A5Backend`] polygon-span batch indexing.
#[derive(Clone, Copy)]
pub(crate) struct A5RowState {
    lat_deg: f64,
    lon_col0: f64,
    dlon: f64,
    exact: ExactLon,
    max_res: u8,
}

/// Static [`GridBackend`] implementation for A5 pentagons (`a5`).
#[derive(Clone, Copy, Debug, Default)]
pub struct A5Backend;

impl GridBackend for A5Backend {
    /// The point on the sphere, and whether it is within [`A5_POLE_GUARD_DEG`] of a pole.
    type Point = (a5::coordinate_systems::Spherical, bool);
    type Indexer = A5Indexer;

    #[inline]
    fn new_indexer(_resolutions: &[u8]) -> Self::Indexer {
        A5Indexer { span_cache: None }
    }

    #[inline(always)]
    fn make_point(lon: f64, lat: f64) -> Option<Self::Point> {
        if !lon.is_finite() || !(-90.0..=90.0).contains(&lat) {
            return None;
        }
        let norm_lon = wrap_lon_180(lon);
        Some((
            a5::core::coordinate_transforms::from_lon_lat(a5::LonLat::new(norm_lon, lat)),
            a5_near_pole(lat),
        ))
    }

    #[inline(always)]
    fn index_all(
        _indexer: &mut Self::Indexer,
        point: Self::Point,
        resolutions: &[u8],
        out: &mut [u64],
    ) {
        let (spherical, near_pole) = point;
        if near_pole {
            // Rare: one sample row at most in a raster that reaches a pole.
            for (cell, &res) in out.iter_mut().zip(resolutions) {
                crate::aggregator::multi_horizon::profile::a5_forget_last_cell(spherical, res);
                *cell = crate::aggregator::multi_horizon::profile::index_a5(spherical, res)
                    .unwrap_or(0);
            }
            return;
        }
        crate::aggregator::multi_horizon::profile::index_all_a5(spherical, resolutions, out);
    }
}

impl RowBatchBackend for A5Backend {
    type RowState = A5RowState;
    const SUPPORTS_ROW_BATCH: bool = true;
    const SUPPORTS_MULTI_RES_ROW_BATCH: bool = false;

    #[inline]
    fn prepare_row(
        indexer: &mut Self::Indexer,
        lat_deg: f64,
        lon_col0_deg: f64,
        dlon_deg: f64,
        exact: ExactLon,
        max_res: u8,
    ) -> Option<Self::RowState> {
        if !lat_deg.is_finite()
            || !lon_col0_deg.is_finite()
            || !dlon_deg.is_finite()
            || dlon_deg <= 0.0
            || lat_deg.abs() > 80.0
            || !(5..=25).contains(&max_res)
        {
            return None;
        }
        let cell_width_deg =
            (GridKind::A5.area_m2(max_res).sqrt() / 111_320.0) / lat_deg.to_radians().cos();
        if !cell_width_deg.is_finite() || cell_width_deg < 3.5 * dlon_deg {
            return None;
        }
        let cache = indexer
            .span_cache
            .get_or_insert_with(|| PolygonSpanCache::pooled(max_res));
        cache.begin_row(max_res);
        Some(A5RowState {
            lat_deg,
            lon_col0: lon_col0_deg,
            dlon: dlon_deg,
            exact,
            max_res,
        })
    }

    #[inline(always)]
    fn index_row_batch(
        indexer: &mut Self::Indexer,
        state: &Self::RowState,
        start_col: usize,
        out: &mut [u64],
    ) {
        let cache = indexer
            .span_cache
            .get_or_insert_with(|| PolygonSpanCache::pooled(state.max_res));
        let max_res = state.max_res;
        let lat_deg = state.lat_deg;
        let exact = state.exact;
        cache.index_batch(
            lat_deg,
            state.lon_col0,
            state.dlon,
            start_col,
            out,
            |col| {
                let lon = wrap_lon_180(exact.at(col));
                let spherical =
                    a5::core::coordinate_transforms::from_lon_lat(a5::LonLat::new(lon, lat_deg));
                crate::aggregator::multi_horizon::profile::index_a5(spherical, max_res).unwrap_or(0)
            },
            |cell| {
                let id = a5::core::serialization::deserialize(cell).ok()?;
                if id.resolution < 5 {
                    return None;
                }
                let pentagon = a5::core::cell::get_pentagon(&id).ok()?;
                let verts = pentagon.get_vertices();
                if verts.len() != 5 {
                    return None;
                }
                let proj =
                    a5::projections::dodecahedron::DodecahedronProjection::get_thread_local();
                let mut ring = [(0.0, 0.0); 5];
                for (dst, &face) in ring.iter_mut().zip(verts[..5].iter().rev()) {
                    let spherical = proj.inverse(face, id.origin_id).ok()?;
                    let ll = a5::core::coordinate_transforms::to_lon_lat(spherical);
                    *dst = (wrap_lon_180(ll.longitude()), ll.latitude());
                }
                CachedSpanPoly::from_ring(cell, &ring, 0.015, 0.10, 1e-6)
            },
        );
    }

    #[inline(always)]
    fn parents_from_finest(finest_cell: u64, _max_res: u8, resolutions: &[u8], out: &mut [u64]) {
        debug_assert_eq!(resolutions.len(), 1);
        out[0] = finest_cell;
    }
}

/// 4-bit S2 Hilbert lookup table mapping `(i_nib << 6) | (j_nib << 2) | orientation`
/// to `(pos_bits << 2) | next_orientation`.
fn s2_lookup_pos() -> &'static [u16; 1024] {
    static LOOKUP_POS: OnceLock<[u16; 1024]> = OnceLock::new();
    LOOKUP_POS.get_or_init(|| {
        const SWAP_MASK: usize = 1;
        const INVERT_MASK: usize = 2;
        const POS_TO_IJ: [[usize; 4]; 4] = [[0, 1, 3, 2], [0, 2, 3, 1], [3, 2, 0, 1], [3, 1, 0, 2]];
        const POS_TO_ORIENTATION: [usize; 4] = [SWAP_MASK, 0, 0, INVERT_MASK | SWAP_MASK];

        fn init_lookup_cell(
            level: u8,
            i: usize,
            j: usize,
            orig_orientation: usize,
            pos: usize,
            orientation: usize,
            table: &mut [u16; 1024],
        ) {
            if level == 4 {
                let ij = (i << 4) + j;
                table[(ij << 2) + orig_orientation] = ((pos << 2) + orientation) as u16;
            } else {
                let next_level = level + 1;
                let i = i << 1;
                let j = j << 1;
                let pos = pos << 2;
                let r = &POS_TO_IJ[orientation];
                for (k, &ij_bits) in r.iter().enumerate() {
                    init_lookup_cell(
                        next_level,
                        i + (ij_bits >> 1),
                        j + (ij_bits & 1),
                        orig_orientation,
                        pos + k,
                        orientation ^ POS_TO_ORIENTATION[k],
                        table,
                    );
                }
            }
        }

        let mut table = [0u16; 1024];
        init_lookup_cell(0, 0, 0, 0, 0, 0, &mut table);
        init_lookup_cell(0, 0, 0, SWAP_MASK, 0, SWAP_MASK, &mut table);
        init_lookup_cell(0, 0, 0, INVERT_MASK, 0, INVERT_MASK, &mut table);
        init_lookup_cell(
            0,
            0,
            0,
            SWAP_MASK | INVERT_MASK,
            0,
            SWAP_MASK | INVERT_MASK,
            &mut table,
        );
        table
    })
}

/// Encode `(face, i, j)` at S2 `level` (`0..=30`) where `0 <= i, j < (1 << level)`.
#[inline(always)]
fn s2_face_ij_to_cell_at_level(lookup: &[u16; 1024], face: u64, i: u32, j: u32, level: u8) -> u64 {
    if level == 0 {
        return (face << 61) | (1u64 << 60);
    }
    let shift = 30 - level;
    let i30 = i << shift;
    let j30 = j << shift;
    let mut bits = (face & 1) as usize;
    let mut pos: u64 = 0;
    let min_k = (30 - level) / 4;
    for k in (min_k..=7).rev() {
        let r = k * 4;
        bits += (((i30 >> r) & 0xF) as usize) << 6;
        bits += (((j30 >> r) & 0xF) as usize) << 2;
        let v = lookup[bits];
        pos |= u64::from(v >> 2) << (2 * r);
        bits = usize::from(v & 3);
    }
    let raw = (face << 61) | (pos << 1);
    let lsb = 1u64 << (60 - 2 * level);
    let mask = !(lsb.wrapping_sub(1) | lsb);
    (raw & mask) | lsb
}

#[derive(Clone, Copy)]
pub(crate) struct S2RowState {
    lat_deg: f64,
    exact: ExactLon,
    theta_col0: f64,
    dtheta: f64,
    cos_phi: f64,
    sin_phi: f64,
    step_cos: [f64; 16],
    step_sin: [f64; 16],
    lookup: &'static [u16; 1024],
    max_res: u8,
    n_side: f64,
    eps: f64,
}

impl S2RowState {
    #[cold]
    #[inline(never)]
    fn fallback(&self, col: usize) -> u64 {
        let lon_deg = self.exact.at(col);
        S2CellId::from(s2::latlng::LatLng::from_degrees(
            self.lat_deg,
            wrap_lon_180(lon_deg),
        ))
        .parent(u64::from(self.max_res))
        .0
    }
}

/// Static [`GridBackend`] implementation for Google S2 (`s2`).
///
/// A sample is indexed once at the leaf level; every coarser level is a bit mask away.
#[derive(Clone, Copy, Debug, Default)]
pub struct S2Backend;

impl GridBackend for S2Backend {
    type Point = S2CellId;
    type Indexer = ();

    #[inline]
    fn new_indexer(_resolutions: &[u8]) -> Self::Indexer {}

    #[inline(always)]
    fn make_point(lon: f64, lat: f64) -> Option<Self::Point> {
        if !lon.is_finite() || !(-90.0..=90.0).contains(&lat) {
            return None;
        }
        Some(S2CellId::from(s2::latlng::LatLng::from_degrees(
            lat,
            wrap_lon_180(lon),
        )))
    }

    #[inline(always)]
    fn index_all(
        _indexer: &mut Self::Indexer,
        point: Self::Point,
        resolutions: &[u8],
        out: &mut [u64],
    ) {
        for (cell, &res) in out.iter_mut().zip(resolutions) {
            *cell = point.parent(u64::from(res)).0;
        }
    }
}

impl RowBatchBackend for S2Backend {
    type RowState = S2RowState;
    const SUPPORTS_ROW_BATCH: bool = true;

    #[inline]
    fn prepare_row(
        _indexer: &mut Self::Indexer,
        lat_deg: f64,
        lon_col0_deg: f64,
        dlon_deg: f64,
        exact: ExactLon,
        max_res: u8,
    ) -> Option<Self::RowState> {
        if !lat_deg.is_finite()
            || !lon_col0_deg.is_finite()
            || !dlon_deg.is_finite()
            || lat_deg.abs() > 89.9999
            || max_res > 30
        {
            return None;
        }
        let phi = lat_deg.to_radians();
        let (sin_phi, cos_phi) = phi.sin_cos();
        let theta_col0 = lon_col0_deg.to_radians();
        let dtheta = dlon_deg.to_radians();
        let mut step_cos = [0.0f64; 16];
        let mut step_sin = [0.0f64; 16];
        for k in 0..16 {
            let (s, c) = (k as f64 * dtheta).sin_cos();
            step_cos[k] = c;
            step_sin[k] = s;
        }
        let n_side = (1u64 << max_res) as f64;
        let eps = (1e-9 * n_side).max(1e-7);
        Some(S2RowState {
            exact,
            lat_deg,
            theta_col0,
            dtheta,
            cos_phi,
            sin_phi,
            step_cos,
            step_sin,
            lookup: s2_lookup_pos(),
            max_res,
            n_side,
            eps,
        })
    }

    #[inline(always)]
    fn index_row_batch(
        _indexer: &mut Self::Indexer,
        state: &Self::RowState,
        start_col: usize,
        out: &mut [u64],
    ) {
        let z = state.sin_phi;
        let az = z.abs();
        let mut off = 0usize;
        while off < out.len() {
            let len = (out.len() - off).min(16);
            let theta0 = state.theta_col0 + (start_col + off) as f64 * state.dtheta;
            let (base_sin, base_cos) = theta0.sin_cos();
            let bx = state.cos_phi * base_cos;
            let by = state.cos_phi * base_sin;
            let mut xs = [0.0f64; 16];
            let mut ys = [0.0f64; 16];
            for k in 0..len {
                xs[k] = bx * state.step_cos[k] - by * state.step_sin[k];
                ys[k] = by * state.step_cos[k] + bx * state.step_sin[k];
            }
            for k in 0..len {
                let x = xs[k];
                let y = ys[k];
                let ax = x.abs();
                let ay = y.abs();
                let (face, u, v, edge_gap) = if ax >= ay && ax >= az {
                    let gap = ax - ay.max(az);
                    if x >= 0.0 {
                        (0u64, y / x, z / x, gap)
                    } else {
                        (3u64, z / x, y / x, gap)
                    }
                } else if ay >= az {
                    let gap = ay - ax.max(az);
                    if y >= 0.0 {
                        (1u64, -x / y, z / y, gap)
                    } else {
                        (4u64, z / y, -x / y, gap)
                    }
                } else {
                    let gap = az - ax.max(ay);
                    if z >= 0.0 {
                        (2u64, -x / z, -y / z, gap)
                    } else {
                        (5u64, -y / z, -x / z, gap)
                    }
                };
                if edge_gap < 1e-9 {
                    out[off + k] = state.fallback(start_col + off + k);
                    continue;
                }
                let s = if u >= 0.0 {
                    0.5 * (1.0 + 3.0 * u).sqrt()
                } else {
                    1.0 - 0.5 * (1.0 - 3.0 * u).sqrt()
                };
                let t = if v >= 0.0 {
                    0.5 * (1.0 + 3.0 * v).sqrt()
                } else {
                    1.0 - 0.5 * (1.0 - 3.0 * v).sqrt()
                };
                let si = s * state.n_side;
                let ti = t * state.n_side;
                let sf = si - si.floor();
                let tf = ti - ti.floor();
                if si <= state.eps
                    || si >= state.n_side - state.eps
                    || ti <= state.eps
                    || ti >= state.n_side - state.eps
                    || sf < state.eps
                    || sf > 1.0 - state.eps
                    || tf < state.eps
                    || tf > 1.0 - state.eps
                {
                    out[off + k] = state.fallback(start_col + off + k);
                    continue;
                }
                out[off + k] = s2_face_ij_to_cell_at_level(
                    state.lookup,
                    face,
                    si as u32,
                    ti as u32,
                    state.max_res,
                );
            }
            off += len;
        }
    }

    #[inline(always)]
    fn parents_from_finest(finest_cell: u64, _max_res: u8, resolutions: &[u8], out: &mut [u64]) {
        for (cell, &res) in out.iter_mut().zip(resolutions) {
            let lsb = 1u64 << (60 - 2 * res);
            *cell = (finest_cell & !(lsb.wrapping_sub(1) | lsb)) | lsb;
        }
    }
}

#[derive(Clone, Copy)]
enum HealpixRowRegion {
    Equatorial { y: f64 },
    NorthPolar { sigma: f64 },
    SouthPolar { sigma: f64 },
}

#[derive(Clone, Copy)]
pub(crate) struct HealpixRowState {
    lat_deg: f64,
    exact: ExactLon,
    x_col0: f64,
    dx_step: f64,
    region: HealpixRowRegion,
    max_res: u8,
    nside: f64,
    shift_to_base: u32,
    nuniq_offset: u64,
    eps: f64,
}

impl HealpixRowState {
    #[cold]
    #[inline(never)]
    fn fallback(&self, col: usize) -> u64 {
        let lon_deg = self.exact.at(col);
        let deep = healpix::get(HEALPIX_MAX_DEPTH).hash([
            lon_deg.rem_euclid(360.0).to_radians(),
            self.lat_deg.to_radians(),
        ]);
        healpix_encode(
            self.max_res,
            deep >> (2 * (HEALPIX_MAX_DEPTH - self.max_res)),
        )
    }
}

/// SWAR Morton bit interleave of `(i, j)` (`0 <= i, j < 2^29`), placing `i` in
/// even bits (`0, 2, 4, ...`) and `j` in odd bits (`1, 3, 5, ...`).
#[inline(always)]
fn morton_interleave_ij(i: u64, j: u64) -> u64 {
    #[inline(always)]
    fn part1by1(mut x: u64) -> u64 {
        x &= 0x0000_0000_FFFF_FFFF;
        x = (x | (x << 16)) & 0x0000_FFFF_0000_FFFF;
        x = (x | (x << 8)) & 0x00FF_00FF_00FF_00FF;
        x = (x | (x << 4)) & 0x0F0F_0F0F_0F0F_0F0F;
        x = (x | (x << 2)) & 0x3333_3333_3333_3333;
        (x | (x << 1)) & 0x5555_5555_5555_5555
    }
    part1by1(i) | (part1by1(j) << 1)
}

/// Static [`GridBackend`] implementation for HEALPix (`healpix`, nested scheme).
///
/// A sample is hashed once at the deepest depth; every coarser depth is a shift away.
#[derive(Clone, Copy, Debug, Default)]
pub struct HealpixBackend;

impl GridBackend for HealpixBackend {
    /// Nested pixel at the maximum HEALPix depth.
    type Point = u64;
    type Indexer = ();

    #[inline]
    fn new_indexer(_resolutions: &[u8]) -> Self::Indexer {}

    #[inline(always)]
    fn make_point(lon: f64, lat: f64) -> Option<Self::Point> {
        if !lon.is_finite() || !(-90.0..=90.0).contains(&lat) {
            return None;
        }
        Some(
            healpix::get(HEALPIX_MAX_DEPTH)
                .hash([lon.rem_euclid(360.0).to_radians(), lat.to_radians()]),
        )
    }

    #[inline(always)]
    fn index_all(
        _indexer: &mut Self::Indexer,
        point: Self::Point,
        resolutions: &[u8],
        out: &mut [u64],
    ) {
        for (cell, &res) in out.iter_mut().zip(resolutions) {
            *cell = healpix_encode(res, point >> (2 * (HEALPIX_MAX_DEPTH - res)));
        }
    }
}

impl RowBatchBackend for HealpixBackend {
    type RowState = HealpixRowState;
    const SUPPORTS_ROW_BATCH: bool = true;

    #[inline]
    fn prepare_row(
        _indexer: &mut Self::Indexer,
        lat_deg: f64,
        lon_col0_deg: f64,
        dlon_deg: f64,
        exact: ExactLon,
        max_res: u8,
    ) -> Option<Self::RowState> {
        if !lat_deg.is_finite()
            || !lon_col0_deg.is_finite()
            || !dlon_deg.is_finite()
            || lat_deg.abs() > 89.9999
            || max_res > HEALPIX_MAX_DEPTH
        {
            return None;
        }
        let lat_rad = lat_deg.to_radians();
        let z = lat_rad.sin();
        let abs_z = z.abs();
        if (abs_z - 2.0 / 3.0).abs() < 1e-6 {
            return None;
        }
        let region = if abs_z <= 2.0 / 3.0 {
            HealpixRowRegion::Equatorial { y: 0.75 * z }
        } else {
            let cos_lat = lat_rad.cos();
            let one_minus_abs_z = (cos_lat * cos_lat) / (1.0 + abs_z);
            let sigma = (3.0 * one_minus_abs_z).sqrt();
            if z > 0.0 {
                HealpixRowRegion::NorthPolar { sigma }
            } else {
                HealpixRowRegion::SouthPolar { sigma }
            }
        };
        let nside = (1u64 << max_res) as f64;
        Some(HealpixRowState {
            exact,
            lat_deg,
            x_col0: lon_col0_deg / 90.0,
            dx_step: dlon_deg / 90.0,
            region,
            max_res,
            nside,
            shift_to_base: 2 * u32::from(max_res),
            nuniq_offset: 4u64 << (2 * max_res),
            eps: (1e-9 * nside).max(1e-7),
        })
    }

    #[inline(always)]
    fn index_row_batch(
        _indexer: &mut Self::Indexer,
        state: &Self::RowState,
        start_col: usize,
        out: &mut [u64],
    ) {
        for (k, slot) in out.iter_mut().enumerate() {
            let col = start_col + k;
            let x_raw = state.x_col0 + col as f64 * state.dx_step;
            let x = x_raw - 4.0 * (x_raw * 0.25).floor();
            let q_f = x.floor();
            let dx = x - q_f;
            if !(1e-9..=1.0 - 1e-9).contains(&dx) {
                *slot = state.fallback(col);
                continue;
            }
            let q = (q_f as u64) & 3;
            let (d0h, u_ne, v_nw) = match state.region {
                HealpixRowRegion::Equatorial { y } => {
                    let p1 = dx + y;
                    let p2 = dx - y;
                    if (p1 - 0.5).abs() < 1e-9 || (p2 - 0.5).abs() < 1e-9 {
                        *slot = state.fallback(col);
                        continue;
                    }
                    if p1 >= 0.5 && p2 <= 0.5 {
                        (q, p1 - 0.5, 0.5 - p2)
                    } else if p1 < 0.5 && p2 > 0.5 {
                        (8 + q, p1 + 0.5, 1.5 - p2)
                    } else if p1 < 0.5 && p2 <= 0.5 {
                        (4 + q, p1 + 0.5, 0.5 - p2)
                    } else {
                        (4 + ((q + 1) & 3), p1 - 0.5, 1.5 - p2)
                    }
                }
                HealpixRowRegion::NorthPolar { sigma } => {
                    (q, 1.0 - (1.0 - dx) * sigma, 1.0 - dx * sigma)
                }
                HealpixRowRegion::SouthPolar { sigma } => (8 + q, dx * sigma, (1.0 - dx) * sigma),
            };
            let us = u_ne * state.nside;
            let vs = v_nw * state.nside;
            let uf = us - us.floor();
            let vf = vs - vs.floor();
            if us <= state.eps
                || us >= state.nside - state.eps
                || vs <= state.eps
                || vs >= state.nside - state.eps
                || uf < state.eps
                || uf > 1.0 - state.eps
                || vf < state.eps
                || vf > 1.0 - state.eps
            {
                *slot = state.fallback(col);
                continue;
            }
            let interleaved = morton_interleave_ij(us as u64, vs as u64);
            *slot = state.nuniq_offset + ((d0h << state.shift_to_base) | interleaved);
        }
    }

    #[inline(always)]
    fn parents_from_finest(finest_cell: u64, max_res: u8, resolutions: &[u8], out: &mut [u64]) {
        let pixel = finest_cell - (4u64 << (2 * max_res));
        for (cell, &res) in out.iter_mut().zip(resolutions) {
            *cell = healpix_encode(res, pixel >> (2 * (max_res - res)));
        }
    }
}
