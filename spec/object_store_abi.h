/*
 * Object Store Interface (OSI) v1.0: a C ABI for exchanging object stores
 * between independently compiled binaries. Copy this header; link nothing.
 *
 *  - Strings: UTF-8, ptr+len, not NUL terminated; ptr == NULL means absent.
 *  - Inputs are borrowed for the duration of a call.
 *  - Outputs are owned: call `release(owner)` exactly once, from any thread.
 *    Results have one owner for every string inside them.
 *  - Growable structs start with `struct_size`. Readers treat bytes beyond it
 *    as zero, and zero always means "default".
 *  - Async ops take an OsiCompletion and return an OsiOpHandle. The completion
 *    fires exactly once, from any thread, possibly before the call returns.
 *  - Vtables are append-only; `struct_size` says which functions exist.
 */
#ifndef OBJECT_STORE_ABI_H
#define OBJECT_STORE_ABI_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define OSI_ABI_MAJOR 1
#define OSI_ABI_MINOR 0
#define OSI_FACTORY_SYMBOL "osi_get_store_factory_v1"
#define OSI_STORE_CAPSULE_NAME "osi_object_store"
#define OSI_FACTORY_CAPSULE_NAME "osi_object_store_factory"

typedef void (*OsiReleaseFn)(void *owner);

typedef struct OsiStr { const uint8_t *ptr; size_t len; } OsiStr;
typedef struct OsiBuf { const uint8_t *ptr; size_t len; void *owner; OsiReleaseFn release; } OsiBuf;
/* release frees the list and every element whose release is still set. */
typedef struct OsiBufList { OsiBuf *bufs; size_t n_bufs; void *owner; OsiReleaseFn release; } OsiBufList;
typedef struct OsiKeyValue { OsiStr key; OsiStr value; } OsiKeyValue;
typedef struct OsiTimestamp { int64_t secs; uint32_t nanos; bool present; } OsiTimestamp;

/* Any function may fail with OSI_NOT_IMPLEMENTED; its message names the operation ("put"). */
typedef uint32_t OsiStatus;
enum {
  OSI_OK = 0, OSI_GENERIC = 1, OSI_NOT_FOUND = 2, OSI_INVALID_PATH = 3,
  OSI_NOT_SUPPORTED = 4, OSI_ALREADY_EXISTS = 5, OSI_PRECONDITION = 6,
  OSI_NOT_MODIFIED = 7, OSI_NOT_IMPLEMENTED = 8, OSI_PERMISSION_DENIED = 9,
  OSI_UNAUTHENTICATED = 10, OSI_UNKNOWN_CONFIG_KEY = 11, OSI_CANCELLED = 12,
  OSI_INCOMPATIBLE = 13,
};
typedef uint32_t OsiGetRangeKind;
enum { OSI_RANGE_NONE = 0, OSI_RANGE_BOUNDED = 1, OSI_RANGE_OFFSET = 2, OSI_RANGE_SUFFIX = 3 };
typedef uint32_t OsiPutMode;
enum { OSI_PUT_OVERWRITE = 0, OSI_PUT_CREATE = 1, OSI_PUT_UPDATE = 2 };
typedef uint32_t OsiCopyMode;
enum { OSI_COPY_OVERWRITE = 0, OSI_COPY_CREATE = 1 };

typedef uint64_t OsiCapabilities;
#define OSI_CAP_PUT_CREATE       (1ull << 0)
#define OSI_CAP_PUT_UPDATE       (1ull << 1)
#define OSI_CAP_COPY_CREATE      (1ull << 2)
#define OSI_CAP_ATOMIC_RENAME    (1ull << 3)
#define OSI_CAP_READ_AFTER_WRITE (1ull << 4)
#define OSI_CAP_LIST_SORTED      (1ull << 5)

typedef struct OsiError { OsiStatus status; OsiStr message; void *owner; OsiReleaseFn release; } OsiError;

/* Exactly one of error/value is non-NULL; the receiver moves the pointee out. */
#define OSI_COMPLETION(T) struct { void *ctx; void (*complete)(void *ctx, OsiError *error, T *value); }

typedef struct OsiOpHandle { void *ptr; void (*cancel)(void *ptr); void (*release)(void *ptr); } OsiOpHandle;
typedef struct OsiUnit { uint8_t _reserved; } OsiUnit;
typedef OSI_COMPLETION(OsiUnit) OsiUnitCompletion;

/* Pull-based stream of pages; at most one `next` outstanding. */
#define OSI_STREAM(T, Completion) struct { \
  void *private_data; OsiOpHandle (*next)(void *private_data, Completion done); void (*release)(void *private_data); }

typedef struct OsiObjectMeta {
  OsiStr location; OsiTimestamp last_modified; uint64_t size; OsiStr e_tag; OsiStr version;
} OsiObjectMeta;

typedef struct OsiGetRange { OsiGetRangeKind kind; uint64_t a; uint64_t b; } OsiGetRange;

typedef struct OsiGetOptions {
  size_t struct_size;
  OsiStr if_match; OsiStr if_none_match;
  OsiTimestamp if_modified_since; OsiTimestamp if_unmodified_since;
  OsiGetRange range; OsiStr version; bool head;
} OsiGetOptions;

typedef struct OsiStreamChunk { bool eof; OsiBufList data; } OsiStreamChunk;
typedef OSI_COMPLETION(OsiStreamChunk) OsiChunkCompletion;
typedef OSI_STREAM(OsiStreamChunk, OsiChunkCompletion) OsiByteStream;

typedef struct OsiGetResult {
  size_t struct_size;
  OsiObjectMeta meta; uint64_t range_start; uint64_t range_end;
  const OsiKeyValue *attributes; size_t n_attributes;
  OsiBufList prefetched; bool prefetched_is_complete; /* owned separately */
  OsiByteStream stream;  /* owned separately; all NULL when prefetched_is_complete */
  void *owner; OsiReleaseFn release;
} OsiGetResult;
typedef OSI_COMPLETION(OsiGetResult) OsiGetCompletion;

typedef struct OsiPutOptions {
  size_t struct_size; OsiPutMode mode;
  OsiStr expected_e_tag; OsiStr expected_version;
  const OsiKeyValue *attributes; size_t n_attributes;
} OsiPutOptions;

typedef struct OsiPutResult { size_t struct_size; OsiStr e_tag; OsiStr version; void *owner; OsiReleaseFn release; } OsiPutResult;
typedef OSI_COMPLETION(OsiPutResult) OsiPutCompletion;

typedef struct OsiListPage {
  size_t struct_size;
  const OsiObjectMeta *objects; size_t n_objects;
  const OsiStr *common_prefixes; size_t n_common_prefixes;
  bool eof; void *owner; OsiReleaseFn release;
} OsiListPage;
typedef OSI_COMPLETION(OsiListPage) OsiListPageCompletion;
typedef OSI_STREAM(OsiListPage, OsiListPageCompletion) OsiListStream;

typedef struct OsiUpload {
  void *private_data;
  OsiOpHandle (*put_part)(void *p, OsiBuf *bufs, size_t n_bufs, OsiUnitCompletion done);
  OsiOpHandle (*complete)(void *p, OsiPutCompletion done);
  OsiOpHandle (*abort)(void *p, OsiUnitCompletion done);
  void (*release)(void *p);
} OsiUpload;
typedef OSI_COMPLETION(OsiUpload) OsiUploadCompletion;

typedef struct OsiStoreVTable OsiStoreVTable;
typedef struct OsiStore { const OsiStoreVTable *vtable; void *private_data; } OsiStore;
typedef OSI_COMPLETION(OsiStore) OsiStoreCompletion;

struct OsiStoreVTable {
  size_t struct_size; uint32_t abi_major; uint32_t abi_minor;
  OsiCapabilities (*capabilities)(const OsiStore *self);
  void (*clone)(const OsiStore *self, OsiStore *out);
  void (*release)(OsiStore *self);
  void (*describe)(const OsiStore *self, OsiBuf *out);
  OsiOpHandle (*get)(const OsiStore *self, OsiStr path, const OsiGetOptions *options, OsiGetCompletion done);
  /* takes ownership of the elements of bufs (the array is borrowed) */
  OsiOpHandle (*put)(const OsiStore *self, OsiStr path, OsiBuf *bufs, size_t n_bufs, const OsiPutOptions *options, OsiPutCompletion done);
  OsiOpHandle (*put_multipart)(const OsiStore *self, OsiStr path, const OsiPutOptions *options, OsiUploadCompletion done);
  OsiOpHandle (*delete_)(const OsiStore *self, OsiStr path, OsiUnitCompletion done);
  /* keys > offset recursively, or with delimiter one level incl. common_prefixes */
  void (*list)(const OsiStore *self, OsiStr prefix, OsiStr offset, bool delimiter, OsiListStream *out);
  OsiOpHandle (*copy)(const OsiStore *self, OsiStr from, OsiStr to, OsiCopyMode mode, OsiUnitCompletion done);
  OsiOpHandle (*rename)(const OsiStore *self, OsiStr from, OsiStr to, OsiCopyMode mode, OsiUnitCompletion done);
};

typedef struct OsiStoreFactoryVTable OsiStoreFactoryVTable;
typedef struct OsiStoreFactory { const OsiStoreFactoryVTable *vtable; void *private_data; } OsiStoreFactory;

struct OsiStoreFactoryVTable {
  size_t struct_size; uint32_t abi_major; uint32_t abi_minor;
  void (*clone)(const OsiStoreFactory *self, OsiStoreFactory *out);
  void (*release)(OsiStoreFactory *self);
  OsiStr (*schemes)(const OsiStoreFactory *self); /* "hdfs,viewfs" */
  OsiOpHandle (*new_store)(const OsiStoreFactory *self, OsiStr url, const OsiKeyValue *options, size_t n_options, OsiStoreCompletion done);
  bool (*cache_key)(const OsiStoreFactory *self, OsiStr url, const OsiKeyValue *options, size_t n_options, OsiBuf *out);
};

typedef OsiStatus (*OsiGetFactoryFn)(OsiStoreFactory *out);

#ifdef __cplusplus
}
#endif
#endif /* OBJECT_STORE_ABI_H */
