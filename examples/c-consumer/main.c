/* A C consumer of the Rust plugin: no Rust, no tokio, just the header. */
#include <dlfcn.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "object_store_abi.h" /* spec/, via -I */

/* A tiny blocking "future": completion fills it and signals. */
typedef struct Waiter {
  pthread_mutex_t mu; pthread_cond_t cv; int done;
  OsiError error; int failed;
  union { OsiStore store; OsiPutResult put; OsiGetResult get; OsiStreamChunk chunk; OsiUnit unit; } v;
} Waiter;

static void waiter_init(Waiter *w) { memset(w, 0, sizeof *w); pthread_mutex_init(&w->mu, NULL); pthread_cond_init(&w->cv, NULL); }
static void signal_done(Waiter *w, OsiError *e) {
  pthread_mutex_lock(&w->mu);
  if (e) { w->error = *e; w->failed = 1; }
  w->done = 1; pthread_cond_signal(&w->cv); pthread_mutex_unlock(&w->mu);
}
#define DEFINE_CB(name, T, field) \
  static void name(void *ctx, OsiError *e, T *v) { Waiter *w = ctx; if (v) w->v.field = *v; signal_done(w, e); }
DEFINE_CB(on_store, OsiStore, store)
DEFINE_CB(on_put, OsiPutResult, put)
DEFINE_CB(on_get, OsiGetResult, get)

static void wait_op(Waiter *w, OsiOpHandle h) {
  pthread_mutex_lock(&w->mu);
  while (!w->done) pthread_cond_wait(&w->cv, &w->mu);
  pthread_mutex_unlock(&w->mu);
  if (h.release) h.release(h.ptr);
}
static OsiStr S(const char *s) { OsiStr r = { (const uint8_t *)s, strlen(s) }; return r; }

int main(int argc, char **argv) {
  if (argc < 2) return 2;
  void *lib = dlopen(argv[1], RTLD_NOW | RTLD_LOCAL);
  if (!lib) { fprintf(stderr, "%s\n", dlerror()); return 1; }
  OsiGetFactoryFn get_factory = (OsiGetFactoryFn)dlsym(lib, OSI_FACTORY_SYMBOL);
  OsiStoreFactory f; get_factory(&f);
  if (f.vtable->abi_major != OSI_ABI_MAJOR) return 1;
  OsiStr schemes = f.vtable->schemes(&f);
  printf("C: factory schemes = %.*s, vtable size %zu (header says %zu)\n",
         (int)schemes.len, schemes.ptr, f.vtable->struct_size, sizeof(OsiStoreFactoryVTable));

  Waiter w; waiter_init(&w);
  OsiStoreCompletion sc = { &w, on_store };
  wait_op(&w, f.vtable->new_store(&f, S("demo://from-c"), NULL, 0, sc));
  OsiStore store = w.v.store;
  printf("C: store vtable size %zu (header says %zu), caps=0x%llx\n", store.vtable->struct_size,
         sizeof(OsiStoreVTable), (unsigned long long)store.vtable->capabilities(&store));

  /* put (the buffer is static: release == NULL) */
  const char *body = "hello from C";
  OsiBuf buf = { (const uint8_t *)body, strlen(body), NULL, NULL };
  OsiPutOptions po = { .struct_size = sizeof po, .mode = OSI_PUT_CREATE };
  waiter_init(&w); OsiPutCompletion pc = { &w, on_put };
  wait_op(&w, store.vtable->put(&store, S("c/hello.txt"), &buf, 1, &po, pc));
  printf("C: put ok, e_tag=%.*s\n", (int)w.v.put.e_tag.len, w.v.put.e_tag.ptr);
  w.v.put.release(w.v.put.owner);

  /* conditional put again -> ALREADY_EXISTS */
  waiter_init(&w);
  wait_op(&w, store.vtable->put(&store, S("c/hello.txt"), &buf, 1, &po, pc));
  printf("C: second create -> status %u (%s): %.*s\n", w.error.status,
         w.error.status == OSI_ALREADY_EXISTS ? "ALREADY_EXISTS" : "unexpected",
         (int)w.error.message.len, w.error.message.ptr);
  w.error.release(w.error.owner);

  /* get: small objects arrive fully prefetched */
  OsiGetOptions go = { .struct_size = sizeof go };
  waiter_init(&w); OsiGetCompletion gc = { &w, on_get };
  wait_op(&w, store.vtable->get(&store, S("c/hello.txt"), &go, gc));
  OsiGetResult g = w.v.get;
  printf("C: get size=%llu complete=%d body=", (unsigned long long)g.meta.size, g.prefetched_is_complete);
  for (size_t i = 0; i < g.prefetched.n_bufs; i++)
    printf("%.*s", (int)g.prefetched.bufs[i].len, g.prefetched.bufs[i].ptr);
  printf("\n");
  g.prefetched.release(g.prefetched.owner);
  if (g.stream.release) g.stream.release(g.stream.private_data); /* absent when prefetched_is_complete */
  g.release(g.owner);

  /* missing -> NOT_FOUND */
  waiter_init(&w);
  wait_op(&w, store.vtable->get(&store, S("nope"), &go, gc));
  printf("C: missing -> status %u (%s)\n", w.error.status, w.error.status == OSI_NOT_FOUND ? "NOT_FOUND" : "unexpected");
  w.error.release(w.error.owner);

  store.vtable->release(&store);
  f.vtable->release(&f);
  printf("C: done\n");
  return 0;
}
