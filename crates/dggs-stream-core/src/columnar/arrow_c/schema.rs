//! Arrow C Data Interface schema representation and ownership.
//!
//! This module owns `ArrowSchema` construction, parsing, release callbacks, and the
//! histogram list-layout inspection shared by schema import and export.

use std::ffi::{c_char, c_void, CStr, CString};
use std::ptr;

use crate::columnar::{ArrowDataType, ColumnField, ColumnSchema};
use crate::error::{DggsStreamError, Result};

/// Arrow C Data Interface flag indicating the field is nullable (`ARROW_FLAG_NULLABLE = 2`).
pub const ARROW_FLAG_NULLABLE: i64 = 2;

/// Official Apache Arrow C Data Interface `ArrowSchema` struct (`#[repr(C)]`).
#[repr(C)]
pub struct ArrowSchema {
    pub format: *const c_char,
    pub name: *const c_char,
    pub metadata: *const c_char,
    pub flags: i64,
    pub n_children: i64,
    pub children: *mut *mut ArrowSchema,
    pub dictionary: *mut ArrowSchema,
    pub release: Option<unsafe extern "C" fn(schema: *mut ArrowSchema)>,
    pub private_data: *mut c_void,
}

// SAFETY: every pointer in an `ArrowSchema` we produce points into its own
// heap-allocated `SchemaPrivateData` (or boxed children), none of which is
// thread-affine, and the Arrow C Data Interface lets consumers move a schema to
// another thread and call `release` there.
unsafe impl Send for ArrowSchema {}

struct SchemaPrivateData {
    _format: CString,
    _name: CString,
    children_vec: Vec<*mut ArrowSchema>,
}

/// # Safety
/// `schema` must be null or point to a live `ArrowSchema` built by
/// [`ArrowSchema::from_field`] / [`ArrowSchema::from_column_schema`].
pub(super) unsafe extern "C" fn release_arrow_schema(schema: *mut ArrowSchema) {
    if schema.is_null() {
        return;
    }
    // SAFETY: non-null and, per this callback's contract, a live `ArrowSchema`
    // that nobody else is accessing while it is being released.
    let s = unsafe { &mut *schema };
    if s.release.is_none() {
        return;
    }
    if !s.private_data.is_null() {
        // SAFETY: `release` is still set, so `private_data` is the pointer we
        // produced with `Box::into_raw(Box<SchemaPrivateData>)` and has not been
        // freed yet; it is nulled below so it can't be freed twice.
        let mut priv_data = unsafe { Box::from_raw(s.private_data as *mut SchemaPrivateData) };
        for child_ptr in priv_data.children_vec.drain(..) {
            if !child_ptr.is_null() {
                // SAFETY: each child came from `Box::into_raw(Box<ArrowSchema>)` in
                // `from_column_schema` and is owned solely by this parent, so it is
                // live here and is freed exactly once by the `Box::from_raw` below.
                unsafe {
                    if let Some(rel) = (*child_ptr).release {
                        rel(child_ptr);
                    }
                    drop(Box::from_raw(child_ptr));
                }
            }
        }
        s.private_data = ptr::null_mut();
    }
    s.release = None;
}

impl ArrowSchema {
    /// Create an empty/released `ArrowSchema`.
    pub const fn empty() -> Self {
        Self {
            format: ptr::null(),
            name: ptr::null(),
            metadata: ptr::null(),
            flags: 0,
            n_children: 0,
            children: ptr::null_mut(),
            dictionary: ptr::null_mut(),
            release: None,
            private_data: ptr::null_mut(),
        }
    }

    /// Construct a leaf `ArrowSchema` for a single [`ColumnField`].
    pub fn from_field(field: &ColumnField) -> Self {
        if field.data_type.is_histogram() {
            // List<item: Struct<...>>, with non-null items and entries.
            let leaf =
                |name: &str, data_type| Self::from_field(&ColumnField::new(name, data_type, false));
            let entries = if field.data_type == ArrowDataType::BinHistogram {
                vec![
                    leaf("lower", ArrowDataType::Float64),
                    leaf("upper", ArrowDataType::Float64),
                    leaf("weight", ArrowDataType::Float64),
                ]
            } else {
                vec![
                    leaf("class", ArrowDataType::Int64),
                    leaf("weight", ArrowDataType::Float64),
                ]
            };
            let item = Self::nested("+s", "item", 0, entries);
            return Self::nested("+l", &field.name, 0, vec![item]);
        }
        let format_c = CString::new(field.data_type.arrow_format_str()).unwrap_or_default();
        let name_c = CString::new(field.name.as_str()).unwrap_or_default();
        let flags = if field.nullable {
            ARROW_FLAG_NULLABLE
        } else {
            0
        };
        let priv_box = Box::new(SchemaPrivateData {
            _format: format_c,
            _name: name_c,
            children_vec: Vec::new(),
        });
        let format_ptr = priv_box._format.as_ptr();
        let name_ptr = priv_box._name.as_ptr();
        Self {
            format: format_ptr,
            name: name_ptr,
            metadata: ptr::null(),
            flags,
            n_children: 0,
            children: ptr::null_mut(),
            dictionary: ptr::null_mut(),
            release: Some(release_arrow_schema),
            private_data: Box::into_raw(priv_box) as *mut c_void,
        }
    }

    /// Construct a top-level struct `ArrowSchema` (`"+s"`) representing a [`ColumnSchema`].
    pub fn from_column_schema(schema: &ColumnSchema) -> Self {
        Self::nested(
            "+s",
            "",
            0,
            schema.fields.iter().map(Self::from_field).collect(),
        )
    }

    /// A schema node with children (a struct or a list), which it owns.
    fn nested(format: &str, name: &str, flags: i64, children: Vec<ArrowSchema>) -> Self {
        let format_c = CString::new(format).unwrap_or_default();
        let name_c = CString::new(name).unwrap_or_default();
        let mut children_vec: Vec<*mut ArrowSchema> = children
            .into_iter()
            .map(|child| Box::into_raw(Box::new(child)))
            .collect();
        let n_children = children_vec.len() as i64;
        let children_ptr = if children_vec.is_empty() {
            ptr::null_mut()
        } else {
            children_vec.as_mut_ptr()
        };
        let priv_box = Box::new(SchemaPrivateData {
            _format: format_c,
            _name: name_c,
            children_vec,
        });
        let format_ptr = priv_box._format.as_ptr();
        let name_ptr = priv_box._name.as_ptr();
        Self {
            format: format_ptr,
            name: name_ptr,
            metadata: ptr::null(),
            flags,
            n_children,
            children: children_ptr,
            dictionary: ptr::null_mut(),
            release: Some(release_arrow_schema),
            private_data: Box::into_raw(priv_box) as *mut c_void,
        }
    }

    /// Parse a top-level struct `ArrowSchema` back into a [`ColumnSchema`].
    ///
    /// # Safety
    /// `self` must be a valid, unreleased `ArrowSchema` struct.
    pub unsafe fn to_column_schema(&self) -> Result<ColumnSchema> {
        if self.release.is_none() || self.format.is_null() {
            return Err(DggsStreamError::InvalidParameter(
                "ArrowSchema is released or null".into(),
            ));
        }
        // SAFETY: `format` was checked non-null above and, for a valid unreleased
        // schema (caller contract), is a NUL-terminated string owned by the schema.
        let fmt = unsafe { CStr::from_ptr(self.format) }.to_string_lossy();
        if fmt != "+s" {
            return Err(DggsStreamError::InvalidParameter(format!(
                "Expected top-level struct format '+s', got '{}'",
                fmt
            )));
        }
        let mut fields = Vec::with_capacity(self.n_children.max(0) as usize);
        if self.n_children > 0 && self.children.is_null() {
            return Err(DggsStreamError::InvalidParameter(
                "ArrowSchema has children but a null children array".into(),
            ));
        }
        for i in 0..(self.n_children.max(0) as usize) {
            // SAFETY: `children` is non-null (checked above) and, for a valid
            // schema, points to `n_children` child pointers; `i < n_children`.
            let child_ptr = unsafe { *self.children.add(i) };
            if child_ptr.is_null() {
                return Err(DggsStreamError::InvalidParameter(
                    "Null child pointer in ArrowSchema".into(),
                ));
            }
            // SAFETY: non-null child of a valid schema, owned by (and outliving the
            // borrow of) `self`.
            let child = unsafe { &*child_ptr };
            let name = if child.name.is_null() {
                String::new()
            } else {
                // SAFETY: non-null `name` of a valid schema is NUL-terminated.
                unsafe { CStr::from_ptr(child.name) }
                    .to_string_lossy()
                    .into_owned()
            };
            if child.format.is_null() {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "Null format string for ArrowSchema child '{name}'"
                )));
            }
            // SAFETY: checked non-null just above; a valid schema's format is a
            // NUL-terminated string.
            let c_fmt = unsafe { CStr::from_ptr(child.format) }.to_string_lossy();
            let dt = match c_fmt.as_ref() {
                "L" => ArrowDataType::UInt64,
                "l" => ArrowDataType::Int64,
                "C" => ArrowDataType::UInt8,
                "g" => ArrowDataType::Float64,
                "b" => ArrowDataType::Boolean,
                "u" => ArrowDataType::Utf8,
                "z" => ArrowDataType::Binary,
                // SAFETY: `child` is a live schema node of a valid schema.
                "+l" => match unsafe { histogram_type(child) } {
                    Some(data_type) => data_type,
                    None => {
                        return Err(DggsStreamError::InvalidParameter(format!(
                            "Unsupported Arrow list layout for column '{name}'"
                        )))
                    }
                },
                other => {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "Unsupported Arrow format '{}' for column '{}'",
                        other, name
                    )))
                }
            };
            let nullable = (child.flags & ARROW_FLAG_NULLABLE) != 0;
            fields.push(ColumnField::new(name, dt, nullable));
        }
        Ok(ColumnSchema::new(fields))
    }
}

impl Drop for ArrowSchema {
    fn drop(&mut self) {
        if let Some(rel) = self.release {
            // SAFETY: a set `release` means `self` is a live, unreleased schema and
            // `rel` is the producer's callback for it; we own it, so this is the
            // single release the C Data Interface requires.
            unsafe { rel(self) };
        }
    }
}

/// The histogram type of a list schema node, if it is the list of structs this crate
/// exports: entries named `class, weight` or `lower, upper, weight`.
///
/// # Safety
/// `list` must be a live node of a valid `ArrowSchema`.
unsafe fn histogram_type(list: &ArrowSchema) -> Option<ArrowDataType> {
    if list.n_children != 1 || list.children.is_null() {
        return None;
    }
    // SAFETY: a valid node's `children` holds `n_children` (here 1) live pointers.
    let item = unsafe { (*list.children).as_ref() }?;
    if item.format.is_null() || item.children.is_null() {
        return None;
    }
    // SAFETY: a valid node's non-null `format` is NUL-terminated.
    if unsafe { CStr::from_ptr(item.format) }.to_bytes() != b"+s" {
        return None;
    }
    let mut fields = Vec::new();
    for i in 0..item.n_children.max(0) as usize {
        // SAFETY: `children` holds `n_children` live pointers; `i < n_children`.
        let field = unsafe { (*item.children.add(i)).as_ref() }?;
        if field.name.is_null() || field.format.is_null() {
            return None;
        }
        // SAFETY: non-null `name` and `format` of a valid node are NUL-terminated.
        let (name, format) = unsafe { (CStr::from_ptr(field.name), CStr::from_ptr(field.format)) };
        fields.push((name.to_bytes().to_vec(), format.to_bytes().to_vec()));
    }
    let is = |expected: &[(&str, &str)]| {
        fields.len() == expected.len()
            && fields
                .iter()
                .zip(expected)
                .all(|((n, f), (en, ef))| n == en.as_bytes() && f == ef.as_bytes())
    };
    if is(&[("class", "l"), ("weight", "g")]) {
        Some(ArrowDataType::ValueHistogram)
    } else if is(&[("lower", "g"), ("upper", "g"), ("weight", "g")]) {
        Some(ArrowDataType::BinHistogram)
    } else {
        None
    }
}
