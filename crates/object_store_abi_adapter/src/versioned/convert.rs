// Conversions between `object_store` types and ABI types.

const STORE_NAME: &str = "ForeignStore";

fn generic(message: impl Into<String>) -> object_store::Error {
    object_store::Error::Generic { store: STORE_NAME, source: message.into().into() }
}

impl From<object_store::Error> for AbiError {
    fn from(e: object_store::Error) -> Self {
        use object_store::Error as E;
        let status = match &e {
            E::NotFound { .. } => OsiStatus::NOT_FOUND,
            E::InvalidPath { .. } => OsiStatus::INVALID_PATH,
            E::NotSupported { .. } => OsiStatus::NOT_SUPPORTED,
            E::AlreadyExists { .. } => OsiStatus::ALREADY_EXISTS,
            E::Precondition { .. } => OsiStatus::PRECONDITION,
            E::NotModified { .. } => OsiStatus::NOT_MODIFIED,
            E::NotImplemented { .. } => OsiStatus::NOT_IMPLEMENTED,
            E::PermissionDenied { .. } => OsiStatus::PERMISSION_DENIED,
            E::Unauthenticated { .. } => OsiStatus::UNAUTHENTICATED,
            E::UnknownConfigurationKey { .. } => OsiStatus::UNKNOWN_CONFIG_KEY,
            _ => OsiStatus::GENERIC,
        };
        // Variants that `error_from_abi` rebuilds with a path only need their source.
        let message = match (status, &e) {
            (_, E::NotImplemented { operation, .. }) => operation.clone(),
            (OsiStatus::GENERIC | OsiStatus::UNKNOWN_CONFIG_KEY, _) => e.to_string(),
            _ => std::error::Error::source(&e).map_or_else(|| e.to_string(), |s| s.to_string()),
        };
        AbiError::new(status, message)
    }
}

/// Rebuilds the matching variant: commit protocols match on `AlreadyExists`,
/// `Precondition`, ... so flattening to a string would break them.
fn error_from_abi(e: &OsiError, path: &str) -> object_store::Error {
    use object_store::Error as E;
    let (path, source) = (path.to_string(), unsafe { e.message.as_str() }.to_string().into());
    match e.status {
        OsiStatus::NOT_FOUND => E::NotFound { path, source },
        OsiStatus::ALREADY_EXISTS => E::AlreadyExists { path, source },
        OsiStatus::PRECONDITION => E::Precondition { path, source },
        OsiStatus::NOT_MODIFIED => E::NotModified { path, source },
        OsiStatus::PERMISSION_DENIED => E::PermissionDenied { path, source },
        OsiStatus::UNAUTHENTICATED => E::Unauthenticated { path, source },
        OsiStatus::NOT_SUPPORTED => E::NotSupported { source },
        OsiStatus::NOT_IMPLEMENTED => E::NotImplemented { operation: source.to_string(), implementer: STORE_NAME.into() },
        _ => E::Generic { store: STORE_NAME, source },
    }
}

fn ts_to_abi(t: Option<DateTime<Utc>>) -> OsiTimestamp {
    t.map_or_else(Default::default, |t| OsiTimestamp {
        secs: t.timestamp(),
        nanos: t.timestamp_subsec_nanos(),
        present: true,
    })
}

fn ts_from_abi(t: OsiTimestamp) -> Option<DateTime<Utc>> {
    t.present.then(|| DateTime::from_timestamp(t.secs, t.nanos)).flatten()
}

fn path_from_abi(s: OsiStr) -> std::result::Result<Path, AbiError> {
    Path::parse(unsafe { s.as_str() }).map_err(|e| AbiError::new(OsiStatus::INVALID_PATH, e.to_string()))
}

fn opt_path_from_abi(s: OsiStr) -> std::result::Result<Option<Path>, AbiError> {
    (!s.ptr.is_null()).then(|| path_from_abi(s)).transpose()
}

/// Paths coming back from a producer are already valid object store paths.
fn path_lossy(s: &str) -> Path {
    Path::parse(s).unwrap_or_else(|_| Path::from(s))
}

fn meta_to_abi(arena: &mut Arena, m: ObjectMeta) -> OsiObjectMeta {
    OsiObjectMeta {
        location: arena.str(String::from(m.location)),
        last_modified: ts_to_abi(Some(m.last_modified)),
        size: m.size,
        e_tag: arena.opt(m.e_tag),
        version: arena.opt(m.version),
    }
}

unsafe fn meta_from_abi(m: &OsiObjectMeta) -> ObjectMeta {
    unsafe {
        ObjectMeta {
            location: path_lossy(m.location.as_str()),
            last_modified: ts_from_abi(m.last_modified).unwrap_or_default(),
            size: m.size,
            e_tag: m.e_tag.as_opt_str().map(String::from),
            version: m.version.as_opt_str().map(String::from),
        }
    }
}

// Attributes travel as key/value pairs; user metadata as `metadata:<name>`.
const ATTRIBUTE_KEYS: [(Attribute, &str); 6] = [
    (Attribute::ContentDisposition, "content-disposition"),
    (Attribute::ContentEncoding, "content-encoding"),
    (Attribute::ContentLanguage, "content-language"),
    (Attribute::ContentType, "content-type"),
    (Attribute::CacheControl, "cache-control"),
    (Attribute::StorageClass, "storage-class"),
];

fn attributes_to_pairs(attributes: &Attributes) -> Vec<(String, String)> {
    let key = |a: &Attribute| match a {
        Attribute::Metadata(k) => Some(format!("metadata:{k}")),
        a => ATTRIBUTE_KEYS.iter().find(|(x, _)| x == a).map(|(_, k)| k.to_string()),
    };
    attributes.iter().filter_map(|(a, v)| Some((key(a)?, v.to_string()))).collect()
}

fn attributes_from_abi(kvs: &[OsiKeyValue]) -> Attributes {
    let attribute = |k: &str| match k.strip_prefix("metadata:") {
        Some(name) => Some(Attribute::Metadata(name.to_string().into())),
        None => ATTRIBUTE_KEYS.iter().find(|(_, n)| *n == k).map(|(a, _)| a.clone()),
    };
    let pairs = unsafe { pairs_from_abi(kvs.as_ptr(), kvs.len()) };
    pairs.into_iter().filter_map(|(k, v)| Some((attribute(&k)?, AttributeValue::from(v)))).collect()
}

fn range_to_abi(r: Option<&GetRange>) -> OsiGetRange {
    match r {
        None => OsiGetRange::default(),
        Some(GetRange::Bounded(r)) => OsiGetRange { kind: OsiGetRangeKind::BOUNDED, a: r.start, b: r.end },
        Some(GetRange::Offset(o)) => OsiGetRange { kind: OsiGetRangeKind::OFFSET, a: *o, b: 0 },
        Some(GetRange::Suffix(n)) => OsiGetRange { kind: OsiGetRangeKind::SUFFIX, a: *n, b: 0 },
    }
}

fn range_from_abi(r: OsiGetRange) -> Option<GetRange> {
    match r.kind {
        OsiGetRangeKind::BOUNDED => Some(GetRange::Bounded(r.a..r.b)),
        OsiGetRangeKind::OFFSET => Some(GetRange::Offset(r.a)),
        OsiGetRangeKind::SUFFIX => Some(GetRange::Suffix(r.a)),
        _ => None,
    }
}

/// Borrows from `o`.
fn get_options_to_abi(o: &GetOptions) -> OsiGetOptions {
    OsiGetOptions {
        struct_size: size_of::<OsiGetOptions>(),
        if_match: OsiStr::opt(o.if_match.as_deref()),
        if_none_match: OsiStr::opt(o.if_none_match.as_deref()),
        if_modified_since: ts_to_abi(o.if_modified_since),
        if_unmodified_since: ts_to_abi(o.if_unmodified_since),
        range: range_to_abi(o.range.as_ref()),
        version: OsiStr::opt(o.version.as_deref()),
        head: o.head,
    }
}

unsafe fn get_options_from_abi(p: *const OsiGetOptions) -> GetOptions {
    let o = unsafe { read_sized(p) };
    let s = |s: OsiStr| unsafe { s.as_opt_str() }.map(String::from);
    GetOptions {
        if_match: s(o.if_match),
        if_none_match: s(o.if_none_match),
        if_modified_since: ts_from_abi(o.if_modified_since),
        if_unmodified_since: ts_from_abi(o.if_unmodified_since),
        range: range_from_abi(o.range),
        version: s(o.version),
        head: o.head,
        ..Default::default()
    }
}

/// Borrows from `mode` and `attributes`. (Object tags are not transported.)
fn put_options_to_abi(mode: &PutMode, attributes: &[OsiKeyValue]) -> OsiPutOptions {
    let (mode, expected) = match mode {
        PutMode::Overwrite => (OsiPutMode::OVERWRITE, None),
        PutMode::Create => (OsiPutMode::CREATE, None),
        PutMode::Update(v) => (OsiPutMode::UPDATE, Some(v)),
    };
    OsiPutOptions {
        struct_size: size_of::<OsiPutOptions>(),
        mode,
        expected_e_tag: OsiStr::opt(expected.and_then(|v| v.e_tag.as_deref())),
        expected_version: OsiStr::opt(expected.and_then(|v| v.version.as_deref())),
        attributes: attributes.as_ptr(),
        n_attributes: attributes.len(),
    }
}

unsafe fn put_options_from_abi(p: *const OsiPutOptions) -> (PutMode, Attributes) {
    let o = unsafe { read_sized(p) };
    let s = |s: OsiStr| unsafe { s.as_opt_str() }.map(String::from);
    let mode = match o.mode {
        OsiPutMode::CREATE => PutMode::Create,
        OsiPutMode::UPDATE => {
            PutMode::Update(UpdateVersion { e_tag: s(o.expected_e_tag), version: s(o.expected_version) })
        }
        _ => PutMode::Overwrite,
    };
    (mode, attributes_from_abi(unsafe { slice(o.attributes, o.n_attributes) }))
}

fn put_result_to_abi(r: PutResult) -> OsiPutResult {
    let mut arena = Arena::default();
    let (e_tag, version) = (arena.opt(r.e_tag), arena.opt(r.version));
    let (owner, release) = arena.finish();
    OsiPutResult { struct_size: size_of::<OsiPutResult>(), e_tag, version, owner, release }
}

unsafe fn put_result_from_abi(r: &OsiPutResult) -> PutResult {
    unsafe { make_put_result(r.e_tag.as_opt_str().map(String::from), r.version.as_opt_str().map(String::from)) }
}
