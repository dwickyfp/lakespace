//! `GEOGRAPHY` functions (grammar/query.md §3.5, FEAT-25).
//!
//! **What.** A `GEOGRAPHY` value is a point, line, polygon or collection of
//! them on the earth, in longitude and latitude (WGS 84, SRID 4326). It is
//! stored as Well-Known Binary (WKB), so a table keeps it as a binary
//! column and any engine that reads WKB reads it.
//!
//! **How.**
//! - The functions decode WKB with `wkb` and compute with `geo` (GeoRust,
//!   pure Rust); they run in the engine like any other scalar function, on
//!   one node or distributed.
//! - Distances, lengths and areas are measured on the WGS 84 ellipsoid
//!   (Karney's geodesic algorithms), in metres and square metres. Between a
//!   point and a line or polygon the nearest point is found along edges
//!   drawn straight in longitude and latitude, then measured on the
//!   ellipsoid.
//! - The predicates (`ST_INTERSECTS`, `ST_CONTAINS`, `ST_WITHIN`,
//!   `ST_DISJOINT`) treat edges as straight in longitude and latitude.
//! - A value that is not valid WKB, or text that is neither WKT nor
//!   GeoJSON, is `LAKESPACE_INVALID_CAST` (`TRY_TO_GEOGRAPHY` gives `NULL`);
//!   a coordinate outside longitude −180..180 or latitude −90..90 is
//!   `LAKESPACE_NUMERIC_OUT_OF_RANGE`. `NULL` in gives `NULL` out.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryViewBuilder, BooleanBuilder, Float64Builder, Int64Builder,
    StringViewBuilder,
};
use arrow::datatypes::DataType;
use datafusion::common::Result as DfResult;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use geo::{
    Area, BoundingRect, Centroid, Closest, ClosestPoint, Contains, CoordsIter, Distance, Geodesic,
    GeodesicArea, Geometry, Intersects, Length, Point, Within,
};

use crate::error::{ErrorCode, LakeSpaceError};

use super::semantics::lakespace;

fn fail(code: ErrorCode, message: impl Into<String>) -> datafusion::error::DataFusionError {
    lakespace(LakeSpaceError::new(code, message))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Op {
    ToGeography,
    TryToGeography,
    MakePoint,
    AsWkt,
    AsWkb,
    AsGeoJson,
    X,
    Y,
    NPoints,
    Dimension,
    Distance,
    DWithin,
    Area,
    Length,
    Perimeter,
    Intersects,
    Contains,
    Within,
    Disjoint,
    Centroid,
    Envelope,
}

impl Op {
    const ALL: [Op; 21] = [
        Op::ToGeography,
        Op::TryToGeography,
        Op::MakePoint,
        Op::AsWkt,
        Op::AsWkb,
        Op::AsGeoJson,
        Op::X,
        Op::Y,
        Op::NPoints,
        Op::Dimension,
        Op::Distance,
        Op::DWithin,
        Op::Area,
        Op::Length,
        Op::Perimeter,
        Op::Intersects,
        Op::Contains,
        Op::Within,
        Op::Disjoint,
        Op::Centroid,
        Op::Envelope,
    ];

    /// The name users write, as the function registry spells it.
    fn canonical(self) -> &'static str {
        match self {
            Op::ToGeography => "TO_GEOGRAPHY",
            Op::TryToGeography => "TRY_TO_GEOGRAPHY",
            Op::MakePoint => "ST_MAKEPOINT",
            Op::AsWkt => "ST_ASWKT",
            Op::AsWkb => "ST_ASWKB",
            Op::AsGeoJson => "ST_ASGEOJSON",
            Op::X => "ST_X",
            Op::Y => "ST_Y",
            Op::NPoints => "ST_NPOINTS",
            Op::Dimension => "ST_DIMENSION",
            Op::Distance => "ST_DISTANCE",
            Op::DWithin => "ST_DWITHIN",
            Op::Area => "ST_AREA",
            Op::Length => "ST_LENGTH",
            Op::Perimeter => "ST_PERIMETER",
            Op::Intersects => "ST_INTERSECTS",
            Op::Contains => "ST_CONTAINS",
            Op::Within => "ST_WITHIN",
            Op::Disjoint => "ST_DISJOINT",
            Op::Centroid => "ST_CENTROID",
            Op::Envelope => "ST_ENVELOPE",
        }
    }

    fn name(self) -> &'static str {
        match self {
            Op::ToGeography => "lakespace$to_geography",
            Op::TryToGeography => "lakespace$try_to_geography",
            Op::MakePoint => "lakespace$st_makepoint",
            Op::AsWkt => "lakespace$st_aswkt",
            Op::AsWkb => "lakespace$st_aswkb",
            Op::AsGeoJson => "lakespace$st_asgeojson",
            Op::X => "lakespace$st_x",
            Op::Y => "lakespace$st_y",
            Op::NPoints => "lakespace$st_npoints",
            Op::Dimension => "lakespace$st_dimension",
            Op::Distance => "lakespace$st_distance",
            Op::DWithin => "lakespace$st_dwithin",
            Op::Area => "lakespace$st_area",
            Op::Length => "lakespace$st_length",
            Op::Perimeter => "lakespace$st_perimeter",
            Op::Intersects => "lakespace$st_intersects",
            Op::Contains => "lakespace$st_contains",
            Op::Within => "lakespace$st_within",
            Op::Disjoint => "lakespace$st_disjoint",
            Op::Centroid => "lakespace$st_centroid",
            Op::Envelope => "lakespace$st_envelope",
        }
    }

    fn arity(self) -> usize {
        match self {
            Op::MakePoint
            | Op::Distance
            | Op::Intersects
            | Op::Contains
            | Op::Within
            | Op::Disjoint => 2,
            Op::DWithin => 3,
            _ => 1,
        }
    }

    fn returns(self) -> DataType {
        match self {
            Op::ToGeography
            | Op::TryToGeography
            | Op::MakePoint
            | Op::AsWkb
            | Op::Centroid
            | Op::Envelope => DataType::BinaryView,
            Op::AsWkt | Op::AsGeoJson => DataType::Utf8View,
            Op::X | Op::Y | Op::Distance | Op::Area | Op::Length | Op::Perimeter => {
                DataType::Float64
            }
            Op::NPoints | Op::Dimension => DataType::Int64,
            Op::DWithin | Op::Intersects | Op::Contains | Op::Within | Op::Disjoint => {
                DataType::Boolean
            }
        }
    }
}

/// The internal name a `GEOGRAPHY` function is registered under.
pub(crate) fn internal_name(canonical: &str) -> Option<&'static str> {
    Op::ALL
        .into_iter()
        .find(|op| op.canonical() == canonical)
        .map(Op::name)
}

/// The scalar functions this module registers on a LakeSpace session.
pub(crate) fn udfs() -> Vec<ScalarUDF> {
    Op::ALL
        .into_iter()
        .map(|op| {
            ScalarUDF::new_from_impl(GeoFn {
                op,
                name: op.name(),
                signature: Signature::variadic_any(Volatility::Immutable),
            })
        })
        .collect()
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct GeoFn {
    op: Op,
    name: &'static str,
    signature: Signature,
}

impl ScalarUDFImpl for GeoFn {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> DfResult<DataType> {
        if args.len() != self.op.arity() {
            return Err(fail(
                ErrorCode::SyntaxError,
                format!(
                    "{} takes {} argument(s)",
                    self.op.canonical().to_lowercase(),
                    self.op.arity()
                ),
            ));
        }
        Ok(self.op.returns())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let out = evaluate(self.op, &arrays, rows)?;
        Ok(ColumnarValue::Array(out))
    }
}

/// The bytes of row `i` of a binary array, or `None` for `NULL`.
fn bytes(a: &dyn Array, i: usize) -> DfResult<Option<&[u8]>> {
    if a.is_null(i) || a.data_type() == &DataType::Null {
        return Ok(None);
    }
    Ok(Some(match a.data_type() {
        DataType::Binary => a.as_binary::<i32>().value(i),
        DataType::LargeBinary => a.as_binary::<i64>().value(i),
        DataType::BinaryView => a.as_binary_view().value(i),
        DataType::FixedSizeBinary(_) => a.as_fixed_size_binary().value(i),
        other => {
            return Err(fail(
                ErrorCode::TypeMismatch,
                format!("expected a GEOGRAPHY, found {other}"),
            ));
        }
    }))
}

/// The text of row `i` of a string array, or `None` for `NULL`.
fn text(a: &dyn Array, i: usize) -> Option<&str> {
    if a.is_null(i) {
        return None;
    }
    match a.data_type() {
        DataType::Utf8 => Some(a.as_string::<i32>().value(i)),
        DataType::LargeUtf8 => Some(a.as_string::<i64>().value(i)),
        DataType::Utf8View => Some(a.as_string_view().value(i)),
        _ => None,
    }
}

fn is_text(a: &dyn Array) -> bool {
    matches!(
        a.data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn invalid() -> datafusion::error::DataFusionError {
    fail(ErrorCode::InvalidCast, "the value is not a valid GEOGRAPHY")
}

/// Checks every coordinate is a longitude and latitude.
fn in_range(g: &Geometry<f64>) -> DfResult<()> {
    if g.coords_iter().all(|c| {
        c.x.is_finite()
            && c.y.is_finite()
            && (-180.0..=180.0).contains(&c.x)
            && (-90.0..=90.0).contains(&c.y)
    }) {
        Ok(())
    } else {
        Err(fail(
            ErrorCode::NumericOutOfRange,
            "a GEOGRAPHY coordinate is outside longitude -180..180 or latitude -90..90",
        ))
    }
}

/// The geography WKB `b` holds.
fn decode(b: &[u8]) -> DfResult<Geometry<f64>> {
    let wkb = wkb::reader::read_wkb(b).map_err(|_| invalid())?;
    let g = geo_traits::to_geo::ToGeoGeometry::try_to_geometry(&wkb).ok_or_else(invalid)?;
    in_range(&g)?;
    Ok(g)
}

fn encode(g: &Geometry<f64>) -> DfResult<Vec<u8>> {
    let mut out = Vec::new();
    wkb::writer::write_geometry(&mut out, g, &Default::default()).map_err(|_| invalid())?;
    Ok(out)
}

/// A geography from WKT or GeoJSON text.
fn parse_text(s: &str) -> DfResult<Geometry<f64>> {
    let s = s.trim();
    let g: Geometry<f64> = if s.starts_with('{') {
        let json: geojson::GeoJson = s.parse().map_err(|_| invalid())?;
        let geometry = match json {
            geojson::GeoJson::Geometry(g) => g,
            geojson::GeoJson::Feature(f) => f.geometry.ok_or_else(invalid)?,
            geojson::GeoJson::FeatureCollection(_) => return Err(invalid()),
        };
        geometry.try_into().map_err(|_| invalid())?
    } else {
        use wkt::TryFromWkt;
        Geometry::try_from_wkt_str(s).map_err(|_| invalid())?
    };
    in_range(&g)?;
    Ok(g)
}

/// The geography at row `i` of argument `a`.
fn geography(a: &dyn Array, i: usize) -> DfResult<Option<Geometry<f64>>> {
    bytes(a, i)?.map(decode).transpose()
}

fn number(a: &dyn Array, i: usize) -> DfResult<Option<f64>> {
    if a.is_null(i) || a.data_type() == &DataType::Null {
        return Ok(None);
    }
    let a = arrow::compute::cast(&a.slice(i, 1), &DataType::Float64)
        .map_err(|_| fail(ErrorCode::TypeMismatch, "expected a number"))?;
    let a = a.as_primitive::<arrow::datatypes::Float64Type>();
    Ok((!a.is_null(0)).then(|| a.value(0)))
}

fn point_of(g: &Geometry<f64>, f: &str) -> DfResult<Point<f64>> {
    match g {
        Geometry::Point(p) => Ok(*p),
        _ => Err(fail(ErrorCode::TypeMismatch, format!("{f} takes a point"))),
    }
}

/// The geodesic distance from `p` to the nearest point of `g`.
fn point_distance(p: Point<f64>, g: &Geometry<f64>) -> f64 {
    if let Geometry::Point(q) = g {
        return Geodesic.distance(p, *q);
    }
    if g.intersects(&p) {
        return 0.0;
    }
    match g.closest_point(&p) {
        Closest::Intersection(_) => 0.0,
        Closest::SinglePoint(q) => Geodesic.distance(p, q),
        Closest::Indeterminate => f64::NAN,
    }
}

/// The geodesic distance between two geographies, in metres.
fn distance(a: &Geometry<f64>, b: &Geometry<f64>) -> f64 {
    if let (Geometry::Point(p), Geometry::Point(q)) = (a, b) {
        return Geodesic.distance(*p, *q);
    }
    if a.intersects(b) {
        return 0.0;
    }
    let from_a = a.coords_iter().map(|c| point_distance(Point::from(c), b));
    let from_b = b.coords_iter().map(|c| point_distance(Point::from(c), a));
    from_a.chain(from_b).fold(f64::INFINITY, f64::min)
}

fn length(g: &Geometry<f64>) -> f64 {
    match g {
        Geometry::Line(l) => Geodesic.length(l),
        Geometry::LineString(l) => Geodesic.length(l),
        Geometry::MultiLineString(l) => Geodesic.length(l),
        Geometry::GeometryCollection(c) => c.iter().map(length).sum(),
        _ => 0.0,
    }
}

fn perimeter(g: &Geometry<f64>) -> f64 {
    match g {
        Geometry::Polygon(p) => g_perimeter(p),
        Geometry::MultiPolygon(m) => m.iter().map(g_perimeter).sum(),
        Geometry::Rect(r) => g_perimeter(&r.to_polygon()),
        Geometry::Triangle(t) => g_perimeter(&t.to_polygon()),
        Geometry::GeometryCollection(c) => c.iter().map(perimeter).sum(),
        _ => 0.0,
    }
}

fn g_perimeter(p: &geo::Polygon<f64>) -> f64 {
    std::iter::once(p.exterior())
        .chain(p.interiors())
        .map(|ring| Geodesic.length(ring))
        .sum()
}

fn area(g: &Geometry<f64>) -> f64 {
    // Lines and points have no area; a planar zero check keeps them 0.
    if g.unsigned_area() == 0.0 {
        return 0.0;
    }
    g.geodesic_area_unsigned()
}

fn dimension(g: &Geometry<f64>) -> i64 {
    match g {
        Geometry::Point(_) | Geometry::MultiPoint(_) => 0,
        Geometry::Line(_) | Geometry::LineString(_) | Geometry::MultiLineString(_) => 1,
        Geometry::Polygon(_)
        | Geometry::MultiPolygon(_)
        | Geometry::Rect(_)
        | Geometry::Triangle(_) => 2,
        Geometry::GeometryCollection(c) => c.iter().map(dimension).max().unwrap_or(0),
    }
}

fn geojson_text(g: &Geometry<f64>) -> String {
    geojson::Geometry::from(g).to_string()
}

fn evaluate(op: Op, args: &[ArrayRef], rows: usize) -> DfResult<ArrayRef> {
    let a = args[0].as_ref();
    match op {
        Op::ToGeography | Op::TryToGeography | Op::MakePoint | Op::Centroid | Op::Envelope => {
            let mut out = BinaryViewBuilder::with_capacity(rows);
            for i in 0..rows {
                let value: DfResult<Option<Geometry<f64>>> = match op {
                    Op::ToGeography | Op::TryToGeography => {
                        if is_text(a) {
                            text(a, i).map(parse_text).transpose()
                        } else {
                            geography(a, i)
                        }
                    }
                    Op::MakePoint => match (number(a, i)?, number(args[1].as_ref(), i)?) {
                        (Some(x), Some(y)) => {
                            let g = Geometry::Point(Point::new(x, y));
                            in_range(&g).map(|()| Some(g))
                        }
                        _ => Ok(None),
                    },
                    Op::Centroid => {
                        geography(a, i).map(|g| g.and_then(|g| g.centroid()).map(Geometry::Point))
                    }
                    _ => geography(a, i).map(|g| {
                        g.and_then(|g| g.bounding_rect())
                            .map(|r| Geometry::Polygon(r.to_polygon()))
                    }),
                };
                match value {
                    Ok(Some(g)) => out.append_value(encode(&g)?),
                    Ok(None) => out.append_null(),
                    Err(_) if op == Op::TryToGeography => out.append_null(),
                    Err(e) => return Err(e),
                }
            }
            Ok(Arc::new(out.finish()))
        }
        Op::AsWkt | Op::AsGeoJson => {
            let mut out = StringViewBuilder::with_capacity(rows);
            for i in 0..rows {
                match geography(a, i)? {
                    Some(g) if op == Op::AsWkt => {
                        use wkt::ToWkt;
                        out.append_value(g.wkt_string())
                    }
                    Some(g) => out.append_value(geojson_text(&g)),
                    None => out.append_null(),
                }
            }
            Ok(Arc::new(out.finish()))
        }
        Op::AsWkb => {
            let mut out = BinaryViewBuilder::with_capacity(rows);
            for i in 0..rows {
                match geography(a, i)? {
                    Some(g) => out.append_value(encode(&g)?),
                    None => out.append_null(),
                }
            }
            Ok(Arc::new(out.finish()))
        }
        Op::X | Op::Y | Op::Area | Op::Length | Op::Perimeter | Op::Distance => {
            let mut out = Float64Builder::with_capacity(rows);
            for i in 0..rows {
                let value = match op {
                    Op::Distance => match (geography(a, i)?, geography(args[1].as_ref(), i)?) {
                        (Some(x), Some(y)) => Some(distance(&x, &y)),
                        _ => None,
                    },
                    _ => match geography(a, i)? {
                        None => None,
                        Some(g) => Some(match op {
                            Op::X => point_of(&g, "st_x")?.x(),
                            Op::Y => point_of(&g, "st_y")?.y(),
                            Op::Area => area(&g),
                            Op::Length => length(&g),
                            _ => perimeter(&g),
                        }),
                    },
                };
                out.append_option(value);
            }
            Ok(Arc::new(out.finish()))
        }
        Op::NPoints | Op::Dimension => {
            let mut out = Int64Builder::with_capacity(rows);
            for i in 0..rows {
                out.append_option(geography(a, i)?.map(|g| {
                    if op == Op::NPoints {
                        g.coords_count() as i64
                    } else {
                        dimension(&g)
                    }
                }));
            }
            Ok(Arc::new(out.finish()))
        }
        Op::DWithin | Op::Intersects | Op::Contains | Op::Within | Op::Disjoint => {
            let mut out = BooleanBuilder::with_capacity(rows);
            let b = args[1].as_ref();
            for i in 0..rows {
                let (x, y) = (geography(a, i)?, geography(b, i)?);
                let value = match (x, y) {
                    (Some(x), Some(y)) => match op {
                        Op::DWithin => number(args[2].as_ref(), i)?.map(|d| distance(&x, &y) <= d),
                        Op::Intersects => Some(x.intersects(&y)),
                        Op::Disjoint => Some(!x.intersects(&y)),
                        Op::Contains => Some(x.contains(&y)),
                        _ => Some(y.contains(&x) || x.is_within(&y)),
                    },
                    _ => None,
                };
                out.append_option(value);
            }
            Ok(Arc::new(out.finish()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn g(wkt: &str) -> Geometry<f64> {
        parse_text(wkt).unwrap()
    }

    #[test]
    fn distances_are_geodesic_metres() {
        // Jakarta to Bandung, about 118 km.
        let d = distance(&g("POINT(106.8456 -6.2088)"), &g("POINT(107.6191 -6.9175)"));
        assert!((115_000.0..122_000.0).contains(&d), "{d}");
        assert_eq!(distance(&g("POINT(0 0)"), &g("POINT(0 0)")), 0.0);
        // A point inside a polygon is at distance 0 from it.
        let square = g("POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))");
        assert_eq!(distance(&g("POINT(0.5 0.5)"), &square), 0.0);
        // One degree of longitude at the equator, about 111.3 km.
        let d = distance(&g("POINT(2 0.5)"), &square);
        assert!((110_000.0..112_500.0).contains(&d), "{d}");
    }

    #[test]
    fn areas_and_lengths() {
        let a = area(&g("POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))"));
        // About 12,300 km² near the equator.
        assert!((1.22e10..1.24e10).contains(&a), "{a}");
        assert_eq!(area(&g("LINESTRING(0 0, 1 0)")), 0.0);
        let l = length(&g("LINESTRING(0 0, 1 0)"));
        assert!((111_000.0..111_500.0).contains(&l), "{l}");
        assert_eq!(length(&g("POINT(0 0)")), 0.0);
    }

    #[test]
    fn text_forms_and_round_trips() {
        let p = g(r#"{"type":"Point","coordinates":[106.8,-6.2]}"#);
        assert_eq!(p, g("POINT(106.8 -6.2)"));
        let bytes = encode(&p).unwrap();
        assert_eq!(decode(&bytes).unwrap(), p);
        assert!(parse_text("POINT(200 0)").is_err());
        assert!(parse_text("not a shape").is_err());
        assert!(decode(b"\x01\x02").is_err());
        assert_eq!(dimension(&g("MULTIPOINT((0 0),(1 1))")), 0);
        assert_eq!(dimension(&g("POLYGON((0 0, 1 0, 1 1, 0 0))")), 2);
    }
}
