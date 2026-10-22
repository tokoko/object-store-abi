/* An object store implemented in C, used from Rust as `dyn ObjectStore`
 * (tests/interop) through the adapter's ForeignStore.
 *
 * This is the shape sketched in arrow-rs-object-store#286: the foreign side
 * implements only what it needs (reads, including ranges, of a fixed set of
 * objects) with plain callbacks. Everything else completes with
 * OSI_NOT_IMPLEMENTED. Each completion fires before the call returns, so there
 * are no threads, no runtime and nothing to cancel. */
#include <stdlib.h>
#include <string.h>
#include "object_store_abi.h" /* spec/, via -I */

typedef struct Object { const char *path; const char *body; } Object;
static const Object OBJECTS[] = { { "hello.txt", "hello from C" } };

static const OsiOpHandle DONE = { 0 }; /* already completed, nothing to cancel */
static OsiStr S(const char *s) { OsiStr r = { (const uint8_t *)s, strlen(s) }; return r; }

/* The error is static (release == NULL); the receiver copies it out. */
#define FAIL(done, status, message) do { \
    OsiError e = { status, S(message), NULL, NULL }; (done).complete((done).ctx, &e, NULL); return DONE; \
  } while (0)
/* The message of OSI_NOT_IMPLEMENTED names the operation. */
#define NOT_IMPLEMENTED(done, op) FAIL(done, OSI_NOT_IMPLEMENTED, op)

static const Object *find(OsiStr path) {
  for (size_t i = 0; i < sizeof OBJECTS / sizeof OBJECTS[0]; i++)
    if (strlen(OBJECTS[i].path) == path.len && memcmp(OBJECTS[i].path, path.ptr, path.len) == 0)
      return &OBJECTS[i];
  return NULL;
}

static OsiOpHandle get(const OsiStore *self, OsiStr path, const OsiGetOptions *options, OsiGetCompletion done) {
  OsiGetOptions o = { 0 }; /* fields beyond the caller's struct_size stay zero */
  memcpy(&o, options, options->struct_size < sizeof o ? options->struct_size : sizeof o);
  if (o.if_match.ptr || o.if_none_match.ptr || o.if_modified_since.present || o.if_unmodified_since.present || o.version.ptr)
    NOT_IMPLEMENTED(done, "conditional get");
  const Object *obj = find(path);
  if (!obj) FAIL(done, OSI_NOT_FOUND, "no such object");

  uint64_t size = strlen(obj->body), start = 0, end = size;
  switch (o.range.kind) {
    case OSI_RANGE_BOUNDED: start = o.range.a; end = o.range.b < size ? o.range.b : size; break;
    case OSI_RANGE_OFFSET: start = o.range.a; break;
    case OSI_RANGE_SUFFIX: start = o.range.a < size ? size - o.range.a : 0; break;
  }
  if (start > end) FAIL(done, OSI_GENERIC, "range out of bounds");

  OsiGetResult r = { .struct_size = sizeof r, .range_start = start, .range_end = end, .prefetched_is_complete = true };
  r.meta.location = S(obj->path);
  r.meta.size = size;
  if (!o.head) { /* the whole body rides along with the result; the receiver may write to the list */
    OsiBuf *buf = malloc(sizeof *buf);
    *buf = (OsiBuf){ (const uint8_t *)obj->body + start, end - start, NULL, NULL };
    r.prefetched = (OsiBufList){ buf, 1, buf, free };
  }
  done.complete(done.ctx, NULL, &r);
  return DONE;
}

static OsiOpHandle put(const OsiStore *self, OsiStr path, OsiBuf *bufs, size_t n_bufs, const OsiPutOptions *options, OsiPutCompletion done) {
  for (size_t i = 0; i < n_bufs; i++) /* put owns the buffers, even when it fails */
    if (bufs[i].release) bufs[i].release(bufs[i].owner);
  NOT_IMPLEMENTED(done, "put");
}
static OsiOpHandle put_multipart(const OsiStore *self, OsiStr path, const OsiPutOptions *options, OsiUploadCompletion done) {
  NOT_IMPLEMENTED(done, "put_multipart");
}
static OsiOpHandle delete_(const OsiStore *self, OsiStr path, OsiUnitCompletion done) { NOT_IMPLEMENTED(done, "delete"); }
static OsiOpHandle list_next(void *private_data, OsiListPageCompletion done) { NOT_IMPLEMENTED(done, "list"); }
static void list(const OsiStore *self, OsiStr prefix, OsiStr offset, bool delimiter, OsiListStream *out) {
  *out = (OsiListStream){ NULL, list_next, NULL };
}
static OsiOpHandle copy(const OsiStore *self, OsiStr from, OsiStr to, OsiCopyMode mode, OsiUnitCompletion done) {
  NOT_IMPLEMENTED(done, "copy");
}
static OsiOpHandle rename_(const OsiStore *self, OsiStr from, OsiStr to, OsiCopyMode mode, OsiUnitCompletion done) {
  NOT_IMPLEMENTED(done, "rename");
}

/* The store is stateless and static: clone copies it, release does nothing. */
static OsiCapabilities capabilities(const OsiStore *self) { return 0; }
static void store_clone(const OsiStore *self, OsiStore *out) { *out = *self; }
static void store_release(OsiStore *self) {}
static void describe(const OsiStore *self, OsiBuf *out) {
  OsiStr name = S("CStaticStore");
  *out = (OsiBuf){ name.ptr, name.len, NULL, NULL };
}

static const OsiStoreVTable STORE_VTABLE = {
  .struct_size = sizeof(OsiStoreVTable), .abi_major = OSI_ABI_MAJOR, .abi_minor = OSI_ABI_MINOR,
  .capabilities = capabilities, .clone = store_clone, .release = store_release, .describe = describe,
  .get = get, .put = put, .put_multipart = put_multipart, .delete_ = delete_, .list = list,
  .copy = copy, .rename = rename_,
};

static void factory_clone(const OsiStoreFactory *self, OsiStoreFactory *out) { *out = *self; }
static void factory_release(OsiStoreFactory *self) {}
static OsiStr schemes(const OsiStoreFactory *self) { return S("cstatic"); }
static OsiOpHandle new_store(const OsiStoreFactory *self, OsiStr url, const OsiKeyValue *options, size_t n_options, OsiStoreCompletion done) {
  OsiStore store = { &STORE_VTABLE, NULL };
  done.complete(done.ctx, NULL, &store);
  return DONE;
}
static bool cache_key(const OsiStoreFactory *self, OsiStr url, const OsiKeyValue *options, size_t n_options, OsiBuf *out) {
  return false; /* the host's default key */
}

static const OsiStoreFactoryVTable FACTORY_VTABLE = {
  .struct_size = sizeof(OsiStoreFactoryVTable), .abi_major = OSI_ABI_MAJOR, .abi_minor = OSI_ABI_MINOR,
  .clone = factory_clone, .release = factory_release, .schemes = schemes, .new_store = new_store,
  .cache_key = cache_key,
};

OsiStatus osi_get_store_factory_v1(OsiStoreFactory *out) {
  *out = (OsiStoreFactory){ &FACTORY_VTABLE, NULL };
  return OSI_OK;
}
