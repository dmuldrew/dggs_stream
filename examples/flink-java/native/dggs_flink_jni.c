#define _GNU_SOURCE
#include <dlfcn.h>
#include <jni.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ============================================================================
 * Apache Arrow C Data Interface & C Stream Interface structs
 * ============================================================================ */

#define ARROW_FLAG_NULLABLE 2

struct ArrowSchema {
    const char *format;
    const char *name;
    const char *metadata;
    int64_t flags;
    int64_t n_children;
    struct ArrowSchema **children;
    struct ArrowSchema *dictionary;
    void (*release)(struct ArrowSchema *);
    void *private_data;
};

struct ArrowArray {
    int64_t length;
    int64_t null_count;
    int64_t offset;
    int64_t n_buffers;
    int64_t n_children;
    const void **buffers;
    struct ArrowArray **children;
    struct ArrowArray *dictionary;
    void (*release)(struct ArrowArray *);
    void *private_data;
};

struct ArrowArrayStream {
    int (*get_schema)(struct ArrowArrayStream *, struct ArrowSchema *out);
    int (*get_next)(struct ArrowArrayStream *, struct ArrowArray *out);
    const char *(*get_last_error)(struct ArrowArrayStream *);
    void (*release)(struct ArrowArrayStream *);
    void *private_data;
};

/* ============================================================================
 * Dynamically loaded dggs_stream C-ABI symbols
 * ============================================================================ */

typedef int (*fn_grid_code_t)(const char *name);
typedef uint64_t (*fn_grid_lonlat_to_cell_t)(int grid, double lon, double lat, int64_t res);
typedef int (*fn_grid_max_resolution_t)(int grid);
typedef void *(*fn_points_open_t)(struct ArrowArrayStream *input, const char *options, char **out_err);
typedef struct ArrowArrayStream *(*fn_points_next_t)(void *reader, char **out_err);
typedef void (*fn_points_free_t)(void *reader);
typedef struct ArrowArrayStream *(*fn_merge_partials_v2_t)(
    struct ArrowArrayStream *input,
    int categorical,
    const char *columns,
    const char *options,
    char **out_err);
typedef int64_t (*fn_stays_t)(
    size_t n,
    const double *lon,
    const double *lat,
    const int64_t *time_int,
    const double *time_float,
    const uint8_t *track_start,
    double radius_m,
    double min_duration,
    double max_gap,
    int32_t keep_pending,
    uint64_t *out_first,
    uint64_t *out_last,
    uint64_t *out_pending_first,
    uint64_t *out_pending_end,
    uint64_t *out_pending_count,
    char **out_err);
typedef void (*fn_free_arrow_stream_t)(struct ArrowArrayStream *ptr);
typedef void (*fn_free_string_t)(char *ptr);

static pthread_mutex_t g_init_lock = PTHREAD_MUTEX_INITIALIZER;
static void *g_lib_handle = NULL;
static fn_grid_code_t g_grid_code = NULL;
static fn_grid_lonlat_to_cell_t g_grid_lonlat_to_cell = NULL;
static fn_points_open_t g_points_open = NULL;
static fn_points_next_t g_points_next = NULL;
static fn_points_free_t g_points_free = NULL;
static fn_merge_partials_v2_t g_merge_partials_v2 = NULL;
static fn_stays_t g_stays = NULL;
/* Optional: a slim point-and-merge library lacks these, and only the jobs using them fail. */
static fn_grid_max_resolution_t g_grid_max_resolution = NULL;
static fn_free_arrow_stream_t g_free_arrow_stream = NULL;
static fn_free_string_t g_free_string = NULL;

static void throw_runtime(JNIEnv *env, const char *msg) {
    jclass cls = (*env)->FindClass(env, "java/lang/RuntimeException");
    if (cls != NULL) {
        (*env)->ThrowNew(env, cls, msg ? msg : "unknown native error");
    }
}

static void throw_c_err_and_free(JNIEnv *env, char *err, const char *fallback) {
    if (err != NULL) {
        throw_runtime(env, err);
        if (g_free_string != NULL) {
            g_free_string(err);
        }
    } else {
        throw_runtime(env, fallback);
    }
}

static int ensure_loaded(JNIEnv *env) {
    pthread_mutex_lock(&g_init_lock);
    int ok = (g_lib_handle != NULL);
    pthread_mutex_unlock(&g_init_lock);
    if (!ok) {
        throw_runtime(env, "DggsNative not initialized: call nativeInit(libPath) first");
        return 0;
    }
    return 1;
}

static void *load_sym(JNIEnv *env, void *handle, const char *name) {
    dlerror();
    void *sym = dlsym(handle, name);
    const char *err = dlerror();
    if (sym == NULL || err != NULL) {
        char buf[256];
        snprintf(buf, sizeof(buf), "dlsym(%s) failed: %s", name, err ? err : "NULL");
        throw_runtime(env, buf);
        return NULL;
    }
    return sym;
}

/* A symbol newer jobs use, or NULL without raising when the library lacks it. */
static void *load_optional_sym(void *handle, const char *name) {
    dlerror();
    void *sym = dlsym(handle, name);
    if (dlerror() != NULL) {
        return NULL;
    }
    return sym;
}

/* ============================================================================
 * Owned single-batch Arrow C Stream implementation
 * ============================================================================ */

typedef struct {
    char *format;
    char *name;
    struct ArrowSchema **children;
    int64_t n_children;
} OwnedSchemaPriv;

static void release_owned_schema(struct ArrowSchema *s) {
    if (s == NULL || s->release == NULL) {
        return;
    }
    OwnedSchemaPriv *priv = (OwnedSchemaPriv *)s->private_data;
    if (priv != NULL) {
        for (int64_t i = 0; i < priv->n_children; i++) {
            struct ArrowSchema *child = priv->children[i];
            if (child != NULL) {
                if (child->release != NULL) {
                    child->release(child);
                }
                free(child);
            }
        }
        free(priv->children);
        free(priv->format);
        free(priv->name);
        free(priv);
        s->private_data = NULL;
    }
    s->release = NULL;
}

static int init_leaf_schema(
    struct ArrowSchema *out,
    const char *format,
    const char *name,
    int64_t flags) {
    memset(out, 0, sizeof(*out));
    OwnedSchemaPriv *priv = calloc(1, sizeof(*priv));
    if (priv == NULL) {
        return -1;
    }
    priv->format = strdup(format);
    priv->name = strdup(name);
    if (priv->format == NULL || priv->name == NULL) {
        free(priv->format);
        free(priv->name);
        free(priv);
        return -1;
    }
    out->format = priv->format;
    out->name = priv->name;
    out->flags = flags;
    out->release = release_owned_schema;
    out->private_data = priv;
    return 0;
}

static int init_struct_schema(
    struct ArrowSchema *out,
    const char **names,
    const char **formats,
    const int64_t *flags,
    int64_t n_cols) {
    memset(out, 0, sizeof(*out));
    OwnedSchemaPriv *priv = calloc(1, sizeof(*priv));
    if (priv == NULL) {
        return -1;
    }
    priv->format = strdup("+s");
    priv->name = strdup("");
    priv->children = calloc((size_t)n_cols, sizeof(struct ArrowSchema *));
    priv->n_children = n_cols;
    if (priv->format == NULL || priv->name == NULL || priv->children == NULL) {
        free(priv->children);
        free(priv->format);
        free(priv->name);
        free(priv);
        return -1;
    }
    for (int64_t i = 0; i < n_cols; i++) {
        struct ArrowSchema *child = calloc(1, sizeof(*child));
        if (child == NULL || init_leaf_schema(child, formats[i], names[i], flags[i]) != 0) {
            free(child);
            out->release = release_owned_schema;
            out->private_data = priv;
            release_owned_schema(out);
            return -1;
        }
        priv->children[i] = child;
    }
    out->format = priv->format;
    out->name = priv->name;
    out->n_children = n_cols;
    out->children = priv->children;
    out->release = release_owned_schema;
    out->private_data = priv;
    return 0;
}

typedef struct {
    void **owned_bufs;
    int64_t n_owned_bufs;
    const void **buffer_ptrs;
    struct ArrowArray **children;
    int64_t n_children;
} OwnedArrayPriv;

static void release_owned_array(struct ArrowArray *a) {
    if (a == NULL || a->release == NULL) {
        return;
    }
    OwnedArrayPriv *priv = (OwnedArrayPriv *)a->private_data;
    if (priv != NULL) {
        for (int64_t i = 0; i < priv->n_children; i++) {
            struct ArrowArray *child = priv->children[i];
            if (child != NULL) {
                if (child->release != NULL) {
                    child->release(child);
                }
                free(child);
            }
        }
        free(priv->children);
        free(priv->buffer_ptrs);
        for (int64_t i = 0; i < priv->n_owned_bufs; i++) {
            free(priv->owned_bufs[i]);
        }
        free(priv->owned_bufs);
        free(priv);
        a->private_data = NULL;
    }
    a->release = NULL;
}

static struct ArrowArray *alloc_primitive_array(
    int64_t len,
    int64_t null_count,
    uint8_t *validity_owned,
    void *data_owned) {
    struct ArrowArray *arr = calloc(1, sizeof(*arr));
    OwnedArrayPriv *priv = calloc(1, sizeof(*priv));
    if (arr == NULL || priv == NULL) {
        free(arr);
        free(priv);
        free(validity_owned);
        free(data_owned);
        return NULL;
    }
    priv->buffer_ptrs = calloc(2, sizeof(void *));
    priv->owned_bufs = calloc(2, sizeof(void *));
    if (priv->buffer_ptrs == NULL || priv->owned_bufs == NULL) {
        free(priv->buffer_ptrs);
        free(priv->owned_bufs);
        free(priv);
        free(arr);
        free(validity_owned);
        free(data_owned);
        return NULL;
    }
    priv->buffer_ptrs[0] = validity_owned;
    priv->buffer_ptrs[1] = data_owned;
    int64_t n_owned = 0;
    if (validity_owned != NULL) {
        priv->owned_bufs[n_owned++] = validity_owned;
    }
    if (data_owned != NULL) {
        priv->owned_bufs[n_owned++] = data_owned;
    }
    priv->n_owned_bufs = n_owned;

    arr->length = len;
    arr->null_count = null_count;
    arr->n_buffers = 2;
    arr->buffers = priv->buffer_ptrs;
    arr->release = release_owned_array;
    arr->private_data = priv;
    return arr;
}

static struct ArrowArray *alloc_binary_array(
    int64_t len,
    int32_t *offsets_owned,
    uint8_t *data_owned) {
    struct ArrowArray *arr = calloc(1, sizeof(*arr));
    OwnedArrayPriv *priv = calloc(1, sizeof(*priv));
    if (arr == NULL || priv == NULL) {
        free(arr);
        free(priv);
        free(offsets_owned);
        free(data_owned);
        return NULL;
    }
    priv->buffer_ptrs = calloc(3, sizeof(void *));
    priv->owned_bufs = calloc(2, sizeof(void *));
    if (priv->buffer_ptrs == NULL || priv->owned_bufs == NULL) {
        free(priv->buffer_ptrs);
        free(priv->owned_bufs);
        free(priv);
        free(arr);
        free(offsets_owned);
        free(data_owned);
        return NULL;
    }
    priv->buffer_ptrs[0] = NULL;
    priv->buffer_ptrs[1] = offsets_owned;
    priv->buffer_ptrs[2] = data_owned;
    int64_t n_owned = 0;
    if (offsets_owned != NULL) {
        priv->owned_bufs[n_owned++] = offsets_owned;
    }
    if (data_owned != NULL) {
        priv->owned_bufs[n_owned++] = data_owned;
    }
    priv->n_owned_bufs = n_owned;

    arr->length = len;
    arr->null_count = 0;
    arr->n_buffers = 3;
    arr->buffers = priv->buffer_ptrs;
    arr->release = release_owned_array;
    arr->private_data = priv;
    return arr;
}

static int wrap_struct_array(struct ArrowArray *out, int64_t len, struct ArrowArray **children, int64_t n_cols) {
    memset(out, 0, sizeof(*out));
    OwnedArrayPriv *priv = calloc(1, sizeof(*priv));
    if (priv == NULL) {
        return -1;
    }
    priv->buffer_ptrs = calloc(1, sizeof(void *));
    priv->children = calloc((size_t)n_cols, sizeof(struct ArrowArray *));
    if (priv->buffer_ptrs == NULL || priv->children == NULL) {
        free(priv->buffer_ptrs);
        free(priv->children);
        free(priv);
        return -1;
    }
    priv->buffer_ptrs[0] = NULL;
    memcpy(priv->children, children, (size_t)n_cols * sizeof(struct ArrowArray *));
    priv->n_children = n_cols;

    out->length = len;
    out->null_count = 0;
    out->n_buffers = 1;
    out->n_children = n_cols;
    out->buffers = priv->buffer_ptrs;
    out->children = priv->children;
    out->release = release_owned_array;
    out->private_data = priv;
    return 0;
}

typedef struct {
    struct ArrowSchema schema;
    struct ArrowArray batch;
    int has_batch;
    int yielded;
} SingleBatchStreamPriv;

static int single_stream_get_schema(struct ArrowArrayStream *stream, struct ArrowSchema *out) {
    if (stream == NULL || out == NULL || stream->private_data == NULL) {
        return 22;
    }
    SingleBatchStreamPriv *priv = (SingleBatchStreamPriv *)stream->private_data;
    /* Move/copy schema by building a fresh clone isn't needed if caller only inspects once,
       Wait: Arrow C Stream spec transfers ownership of `out` to caller, so clone the schema! */
    const char **names = calloc((size_t)priv->schema.n_children, sizeof(char *));
    const char **formats = calloc((size_t)priv->schema.n_children, sizeof(char *));
    int64_t *flags = calloc((size_t)priv->schema.n_children, sizeof(int64_t));
    if (names == NULL || formats == NULL || flags == NULL) {
        free(names);
        free(formats);
        free(flags);
        return 12;
    }
    for (int64_t i = 0; i < priv->schema.n_children; i++) {
        names[i] = priv->schema.children[i]->name;
        formats[i] = priv->schema.children[i]->format;
        flags[i] = priv->schema.children[i]->flags;
    }
    int rc = init_struct_schema(out, names, formats, flags, priv->schema.n_children);
    free(names);
    free(formats);
    free(flags);
    return rc == 0 ? 0 : 12;
}

static int single_stream_get_next(struct ArrowArrayStream *stream, struct ArrowArray *out) {
    if (stream == NULL || out == NULL || stream->private_data == NULL) {
        return 22;
    }
    SingleBatchStreamPriv *priv = (SingleBatchStreamPriv *)stream->private_data;
    if (!priv->has_batch || priv->yielded) {
        memset(out, 0, sizeof(*out));
        return 0;
    }
    *out = priv->batch;
    memset(&priv->batch, 0, sizeof(priv->batch));
    priv->yielded = 1;
    return 0;
}

static const char *single_stream_get_last_error(struct ArrowArrayStream *stream) {
    (void)stream;
    return NULL;
}

static void single_stream_release(struct ArrowArrayStream *stream) {
    if (stream == NULL || stream->release == NULL) {
        return;
    }
    SingleBatchStreamPriv *priv = (SingleBatchStreamPriv *)stream->private_data;
    if (priv != NULL) {
        if (priv->schema.release != NULL) {
            priv->schema.release(&priv->schema);
        }
        if (priv->batch.release != NULL) {
            priv->batch.release(&priv->batch);
        }
        free(priv);
        stream->private_data = NULL;
    }
    stream->release = NULL;
}

static int build_single_batch_stream(
    struct ArrowArrayStream *stream,
    int64_t len,
    const char **names,
    const char **formats,
    const int64_t *flags,
    struct ArrowArray **children,
    int64_t n_cols) {
    SingleBatchStreamPriv *priv = calloc(1, sizeof(*priv));
    if (priv == NULL) {
        return -1;
    }
    if (init_struct_schema(&priv->schema, names, formats, flags, n_cols) != 0) {
        free(priv);
        return -1;
    }
    if (len > 0) {
        if (wrap_struct_array(&priv->batch, len, children, n_cols) != 0) {
            release_owned_schema(&priv->schema);
            free(priv);
            return -1;
        }
        priv->has_batch = 1;
    } else {
        /* Still release empty child arrays if passed */
        for (int64_t i = 0; i < n_cols; i++) {
            if (children[i] != NULL) {
                if (children[i]->release != NULL) {
                    children[i]->release(children[i]);
                }
                free(children[i]);
            }
        }
        priv->has_batch = 0;
    }
    stream->get_schema = single_stream_get_schema;
    stream->get_next = single_stream_get_next;
    stream->get_last_error = single_stream_get_last_error;
    stream->release = single_stream_release;
    stream->private_data = priv;
    return 0;
}

/* ============================================================================
 * Helpers to copy JNI double[] arrays and encode NaN -> Arrow null bitmap
 * ============================================================================ */

static struct ArrowArray *copy_jdouble_column(
    JNIEnv *env,
    jdoubleArray jarr,
    int64_t len,
    int nan_is_null) {
    if (len == 0) {
        return alloc_primitive_array(0, 0, NULL, NULL);
    }
    double *buf = malloc((size_t)len * sizeof(double));
    if (buf == NULL) {
        return NULL;
    }
    (*env)->GetDoubleArrayRegion(env, jarr, 0, (jsize)len, (jdouble *)buf);
    if ((*env)->ExceptionCheck(env)) {
        free(buf);
        return NULL;
    }
    uint8_t *bmp = NULL;
    int64_t nulls = 0;
    if (nan_is_null) {
        size_t n_bytes = (size_t)((len + 7) / 8);
        for (int64_t i = 0; i < len; i++) {
            if (buf[i] != buf[i]) { /* NaN */
                if (bmp == NULL) {
                    bmp = malloc(n_bytes);
                    if (bmp == NULL) {
                        free(buf);
                        return NULL;
                    }
                    memset(bmp, 0xFF, n_bytes);
                }
                bmp[i >> 3] &= (uint8_t)~(1u << (i & 7));
                buf[i] = 0.0;
                nulls++;
            }
        }
    }
    return alloc_primitive_array(len, nulls, bmp, buf);
}

static int find_col_idx(const struct ArrowSchema *schema, const char *name, const char *format) {
    for (int64_t i = 0; i < schema->n_children; i++) {
        const char *cname = schema->children[i]->name;
        if (cname != NULL && strcmp(cname, name) == 0) {
            return strcmp(schema->children[i]->format, format) == 0 ? (int)i : -2;
        }
    }
    return -1;
}

static int is_valid_bit(const struct ArrowArray *col, int64_t row) {
    if (col->null_count == 0 || col->buffers[0] == NULL) {
        return 1;
    }
    const uint8_t *bmp = (const uint8_t *)col->buffers[0];
    int64_t idx = col->offset + row;
    return (bmp[idx >> 3] >> (idx & 7)) & 1;
}

/* ============================================================================
 * Draining ArrowArrayStream outputs into Java objects
 * ============================================================================ */

static jobject drain_partial_stream(
    JNIEnv *env,
    void *reader,
    struct ArrowArrayStream *single_stream,
    const char *grid_index_col) {
    /* Either `reader` (dggs_stream_py_points_next loop) OR `single_stream` is drained. */
    typedef struct {
        struct ArrowArray array;
    } BatchItem;

    size_t cap = 4, count = 0;
    BatchItem *batches = malloc(cap * sizeof(BatchItem));
    if (batches == NULL) {
        throw_runtime(env, "out of memory");
        return NULL;
    }

    int res_idx = -1, cell_idx = -1, state_idx = -1;
    int schema_parsed = 0;
    int64_t total_rows = 0;
    int64_t total_state_bytes = 0;

    if (single_stream != NULL) {
        struct ArrowSchema schema;
        memset(&schema, 0, sizeof(schema));
        if (single_stream->get_schema(single_stream, &schema) != 0) {
            const char *msg = single_stream->get_last_error ? single_stream->get_last_error(single_stream) : NULL;
            throw_runtime(env, msg ? msg : "get_schema failed");
            free(batches);
            return NULL;
        }
        res_idx = find_col_idx(&schema, "resolution", "C");
        cell_idx = find_col_idx(&schema, grid_index_col, "L");
        state_idx = find_col_idx(&schema, "partial_state", "z");
        schema_parsed = 1;
        if (schema.release != NULL) {
            schema.release(&schema);
        }
        for (;;) {
            struct ArrowArray arr;
            memset(&arr, 0, sizeof(arr));
            if (single_stream->get_next(single_stream, &arr) != 0) {
                const char *msg = single_stream->get_last_error ? single_stream->get_last_error(single_stream) : NULL;
                throw_runtime(env, msg ? msg : "get_next failed");
                goto fail;
            }
            if (arr.release == NULL) {
                break;
            }
            if (arr.length == 0) {
                arr.release(&arr);
                continue;
            }
            if (count == cap) {
                cap *= 2;
                BatchItem *nb = realloc(batches, cap * sizeof(BatchItem));
                if (nb == NULL) {
                    arr.release(&arr);
                    throw_runtime(env, "out of memory");
                    goto fail;
                }
                batches = nb;
            }
            batches[count++].array = arr;
            total_rows += arr.length;
            const struct ArrowArray *st_col = arr.children[state_idx];
            const int32_t *offs = (const int32_t *)st_col->buffers[1];
            int64_t st_off = st_col->offset + arr.offset;
            total_state_bytes += (int64_t)(offs[st_off + arr.length] - offs[st_off]);
        }
    } else {
        for (;;) {
            char *err = NULL;
            struct ArrowArrayStream *s = g_points_next(reader, &err);
            if (err != NULL) {
                throw_c_err_and_free(env, err, "points_next failed");
                goto fail;
            }
            if (s == NULL) {
                break;
            }
            if (!schema_parsed) {
                struct ArrowSchema schema;
                memset(&schema, 0, sizeof(schema));
                if (s->get_schema(s, &schema) != 0) {
                    g_free_arrow_stream(s);
                    throw_runtime(env, "points_next get_schema failed");
                    goto fail;
                }
                res_idx = find_col_idx(&schema, "resolution", "C");
                cell_idx = find_col_idx(&schema, grid_index_col, "L");
                state_idx = find_col_idx(&schema, "partial_state", "z");
                schema_parsed = 1;
                if (schema.release != NULL) {
                    schema.release(&schema);
                }
            }
            for (;;) {
                struct ArrowArray arr;
                memset(&arr, 0, sizeof(arr));
                if (s->get_next(s, &arr) != 0) {
                    const char *msg = s->get_last_error ? s->get_last_error(s) : NULL;
                    throw_runtime(env, msg ? msg : "points_next get_next failed");
                    g_free_arrow_stream(s);
                    goto fail;
                }
                if (arr.release == NULL) {
                    break;
                }
                if (arr.length == 0) {
                    arr.release(&arr);
                    continue;
                }
                if (count == cap) {
                    cap *= 2;
                    BatchItem *nb = realloc(batches, cap * sizeof(BatchItem));
                    if (nb == NULL) {
                        arr.release(&arr);
                        g_free_arrow_stream(s);
                        throw_runtime(env, "out of memory");
                        goto fail;
                    }
                    batches = nb;
                }
                batches[count++].array = arr;
                total_rows += arr.length;
                const struct ArrowArray *st_col = arr.children[state_idx];
                const int32_t *offs = (const int32_t *)st_col->buffers[1];
                int64_t st_off = st_col->offset + arr.offset;
                total_state_bytes += (int64_t)(offs[st_off + arr.length] - offs[st_off]);
            }
            g_free_arrow_stream(s);
        }
    }

    if (total_rows > 0 && (res_idx < 0 || cell_idx < 0 || state_idx < 0)) {
        throw_runtime(env, "missing expected partial output column(s)");
        goto fail;
    }

    jbyteArray jres = (*env)->NewByteArray(env, (jsize)total_rows);
    jlongArray jcells = (*env)->NewLongArray(env, (jsize)total_rows);
    jintArray joffs = (*env)->NewIntArray(env, (jsize)(total_rows + 1));
    jbyteArray jbytes = (*env)->NewByteArray(env, (jsize)total_state_bytes);
    if (jres == NULL || jcells == NULL || joffs == NULL || jbytes == NULL) {
        goto fail;
    }

    jint zero = 0;
    (*env)->SetIntArrayRegion(env, joffs, 0, 1, &zero);

    int64_t row_cursor = 0;
    int32_t byte_cursor = 0;
    for (size_t b = 0; b < count; b++) {
        const struct ArrowArray *arr = &batches[b].array;
        int64_t n = arr->length;
        const struct ArrowArray *c_res = arr->children[res_idx];
        const struct ArrowArray *c_cell = arr->children[cell_idx];
        const struct ArrowArray *c_st = arr->children[state_idx];

        const jbyte *r_ptr = (const jbyte *)c_res->buffers[1] + c_res->offset + arr->offset;
        const jlong *id_ptr = (const jlong *)c_cell->buffers[1] + c_cell->offset + arr->offset;
        (*env)->SetByteArrayRegion(env, jres, (jsize)row_cursor, (jsize)n, r_ptr);
        (*env)->SetLongArrayRegion(env, jcells, (jsize)row_cursor, (jsize)n, id_ptr);

        const int32_t *src_offs = (const int32_t *)c_st->buffers[1] + c_st->offset + arr->offset;
        const jbyte *src_data = (const jbyte *)c_st->buffers[2];
        int32_t base_off = src_offs[0];
        int32_t nbytes = src_offs[n] - base_off;
        if (nbytes > 0) {
            (*env)->SetByteArrayRegion(env, jbytes, byte_cursor, nbytes, src_data + base_off);
        }
        int32_t *rel_offs = malloc((size_t)n * sizeof(int32_t));
        if (rel_offs == NULL) {
            throw_runtime(env, "out of memory");
            goto fail;
        }
        for (int64_t i = 0; i < n; i++) {
            rel_offs[i] = byte_cursor + (src_offs[i + 1] - base_off);
        }
        (*env)->SetIntArrayRegion(env, joffs, (jsize)(row_cursor + 1), (jsize)n, (const jint *)rel_offs);
        free(rel_offs);

        row_cursor += n;
        byte_cursor += nbytes;
    }

    for (size_t b = 0; b < count; b++) {
        batches[b].array.release(&batches[b].array);
    }
    free(batches);

    jclass cls = (*env)->FindClass(env, "io/dggsstream/flink/PartialBatch");
    if (cls == NULL) {
        return NULL;
    }
    jmethodID ctor = (*env)->GetMethodID(env, cls, "<init>", "([B[J[I[B)V");
    if (ctor == NULL) {
        return NULL;
    }
    return (*env)->NewObject(env, cls, ctor, jres, jcells, joffs, jbytes);

fail:
    for (size_t b = 0; b < count; b++) {
        if (batches[b].array.release != NULL) {
            batches[b].array.release(&batches[b].array);
        }
    }
    free(batches);
    return NULL;
}

static jobject drain_stats_stream(
    JNIEnv *env,
    void *reader,
    struct ArrowArrayStream *single_stream,
    const char *grid_index_col,
    const char **stat_cols,
    int num_stats,
    int optional_quantiles) {
    typedef struct {
        struct ArrowArray array;
    } BatchItem;

    size_t cap = 4, count = 0;
    BatchItem *batches = malloc(cap * sizeof(BatchItem));
    if (batches == NULL) {
        throw_runtime(env, "out of memory");
        return NULL;
    }
    int *stat_idx = malloc((size_t)(num_stats > 0 ? num_stats : 1) * sizeof(int));
    if (stat_idx == NULL) {
        free(batches);
        throw_runtime(env, "out of memory");
        return NULL;
    }
    for (int s = 0; s < num_stats; s++) {
        stat_idx[s] = -1;
    }

    int res_idx = -1, cell_idx = -1;
    int schema_parsed = 0;
    int64_t total_rows = 0;

    if (single_stream != NULL) {
        struct ArrowSchema schema;
        memset(&schema, 0, sizeof(schema));
        if (single_stream->get_schema(single_stream, &schema) != 0) {
            const char *msg = single_stream->get_last_error ? single_stream->get_last_error(single_stream) : NULL;
            throw_runtime(env, msg ? msg : "get_schema failed");
            goto fail;
        }
        res_idx = find_col_idx(&schema, "resolution", "C");
        cell_idx = find_col_idx(&schema, grid_index_col, "L");
        for (int s = 0; s < num_stats; s++) {
            stat_idx[s] = find_col_idx(&schema, stat_cols[s], "g");
        }
        schema_parsed = 1;
        if (schema.release != NULL) {
            schema.release(&schema);
        }
        for (;;) {
            struct ArrowArray arr;
            memset(&arr, 0, sizeof(arr));
            if (single_stream->get_next(single_stream, &arr) != 0) {
                const char *msg = single_stream->get_last_error ? single_stream->get_last_error(single_stream) : NULL;
                throw_runtime(env, msg ? msg : "get_next failed");
                goto fail;
            }
            if (arr.release == NULL) {
                break;
            }
            if (arr.length == 0) {
                arr.release(&arr);
                continue;
            }
            if (count == cap) {
                cap *= 2;
                BatchItem *nb = realloc(batches, cap * sizeof(BatchItem));
                if (nb == NULL) {
                    arr.release(&arr);
                    throw_runtime(env, "out of memory");
                    goto fail;
                }
                batches = nb;
            }
            batches[count++].array = arr;
            total_rows += arr.length;
        }
    } else {
        for (;;) {
            char *err = NULL;
            struct ArrowArrayStream *s = g_points_next(reader, &err);
            if (err != NULL) {
                throw_c_err_and_free(env, err, "points_next failed");
                goto fail;
            }
            if (s == NULL) {
                break;
            }
            if (!schema_parsed) {
                struct ArrowSchema schema;
                memset(&schema, 0, sizeof(schema));
                if (s->get_schema(s, &schema) != 0) {
                    g_free_arrow_stream(s);
                    throw_runtime(env, "points_next get_schema failed");
                    goto fail;
                }
                res_idx = find_col_idx(&schema, "resolution", "C");
                cell_idx = find_col_idx(&schema, grid_index_col, "L");
                for (int st = 0; st < num_stats; st++) {
                    stat_idx[st] = find_col_idx(&schema, stat_cols[st], "g");
                }
                schema_parsed = 1;
                if (schema.release != NULL) {
                    schema.release(&schema);
                }
            }
            for (;;) {
                struct ArrowArray arr;
                memset(&arr, 0, sizeof(arr));
                if (s->get_next(s, &arr) != 0) {
                    const char *msg = s->get_last_error ? s->get_last_error(s) : NULL;
                    throw_runtime(env, msg ? msg : "points_next get_next failed");
                    g_free_arrow_stream(s);
                    goto fail;
                }
                if (arr.release == NULL) {
                    break;
                }
                if (arr.length == 0) {
                    arr.release(&arr);
                    continue;
                }
                if (count == cap) {
                    cap *= 2;
                    BatchItem *nb = realloc(batches, cap * sizeof(BatchItem));
                    if (nb == NULL) {
                        arr.release(&arr);
                        g_free_arrow_stream(s);
                        throw_runtime(env, "out of memory");
                        goto fail;
                    }
                    batches = nb;
                }
                batches[count++].array = arr;
                total_rows += arr.length;
            }
            g_free_arrow_stream(s);
        }
    }

    if (total_rows > 0) {
        if (res_idx < 0 || cell_idx < 0) {
            throw_runtime(env, "missing resolution or grid index column");
            goto fail;
        }
        for (int s = 0; s < num_stats; s++) {
            if (optional_quantiles && stat_idx[s] == -1 &&
                (strcmp(stat_cols[s], "p50") == 0 || strcmp(stat_cols[s], "p90") == 0)) {
                continue;
            }
            if (stat_idx[s] < 0) {
                throw_runtime(env, "missing requested stat column");
                goto fail;
            }
        }
    }

    jbyteArray jres = (*env)->NewByteArray(env, (jsize)total_rows);
    jlongArray jcells = (*env)->NewLongArray(env, (jsize)total_rows);
    jclass darr_cls = (*env)->FindClass(env, "[D");
    if (jres == NULL || jcells == NULL || darr_cls == NULL) {
        goto fail;
    }
    jobjectArray jstats = (*env)->NewObjectArray(env, num_stats, darr_cls, NULL);
    if (jstats == NULL) {
        goto fail;
    }

    jdoubleArray *stat_jarrs = malloc((size_t)(num_stats > 0 ? num_stats : 1) * sizeof(jdoubleArray));
    if (stat_jarrs == NULL) {
        throw_runtime(env, "out of memory");
        goto fail;
    }
    for (int s = 0; s < num_stats; s++) {
        if (total_rows > 0 && stat_idx[s] < 0) {
            continue; /* Optional percentile absent from the output schema. */
        }
        stat_jarrs[s] = (*env)->NewDoubleArray(env, (jsize)total_rows);
        if (stat_jarrs[s] == NULL) {
            free(stat_jarrs);
            goto fail;
        }
        (*env)->SetObjectArrayElement(env, jstats, s, stat_jarrs[s]);
    }

    const double nan_val = 0.0 / 0.0;
    int64_t row_cursor = 0;
    for (size_t b = 0; b < count; b++) {
        const struct ArrowArray *arr = &batches[b].array;
        int64_t n = arr->length;
        const struct ArrowArray *c_res = arr->children[res_idx];
        const struct ArrowArray *c_cell = arr->children[cell_idx];
        const jbyte *r_ptr = (const jbyte *)c_res->buffers[1] + c_res->offset + arr->offset;
        const jlong *id_ptr = (const jlong *)c_cell->buffers[1] + c_cell->offset + arr->offset;
        (*env)->SetByteArrayRegion(env, jres, (jsize)row_cursor, (jsize)n, r_ptr);
        (*env)->SetLongArrayRegion(env, jcells, (jsize)row_cursor, (jsize)n, id_ptr);

        for (int s = 0; s < num_stats; s++) {
            if (stat_idx[s] < 0) continue;
            const struct ArrowArray *c_st = arr->children[stat_idx[s]];
            const double *vals = (const double *)c_st->buffers[1] + c_st->offset + arr->offset;
            if (c_st->null_count == 0 || c_st->buffers[0] == NULL) {
                (*env)->SetDoubleArrayRegion(env, stat_jarrs[s], (jsize)row_cursor, (jsize)n, (const jdouble *)vals);
            } else {
                double *tmp = malloc((size_t)n * sizeof(double));
                if (tmp == NULL) {
                    free(stat_jarrs);
                    throw_runtime(env, "out of memory");
                    goto fail;
                }
                for (int64_t i = 0; i < n; i++) {
                    tmp[i] = is_valid_bit(c_st, arr->offset + i) ? vals[i] : nan_val;
                }
                (*env)->SetDoubleArrayRegion(env, stat_jarrs[s], (jsize)row_cursor, (jsize)n, (const jdouble *)tmp);
                free(tmp);
            }
        }
        row_cursor += n;
    }

    free(stat_jarrs);
    free(stat_idx);
    for (size_t b = 0; b < count; b++) {
        batches[b].array.release(&batches[b].array);
    }
    free(batches);

    jclass cls = (*env)->FindClass(env, "io/dggsstream/flink/CellStatsBatch");
    if (cls == NULL) {
        return NULL;
    }
    jmethodID ctor = (*env)->GetMethodID(env, cls, "<init>", "([B[J[[D)V");
    if (ctor == NULL) {
        return NULL;
    }
    return (*env)->NewObject(env, cls, ctor, jres, jcells, jstats);

fail:
    free(stat_idx);
    for (size_t b = 0; b < count; b++) {
        if (batches[b].array.release != NULL) {
            batches[b].array.release(&batches[b].array);
        }
    }
    free(batches);
    return NULL;
}

/* ============================================================================
 * JNI Entry Points
 * ============================================================================ */

JNIEXPORT void JNICALL Java_io_dggsstream_flink_DggsNative_nativeInit(
    JNIEnv *env, jclass cls, jstring jlibPath) {
    (void)cls;
    if (jlibPath == NULL) {
        throw_runtime(env, "libPath must not be null");
        return;
    }
    pthread_mutex_lock(&g_init_lock);
    if (g_lib_handle != NULL) {
        pthread_mutex_unlock(&g_init_lock);
        return;
    }
    const char *path = (*env)->GetStringUTFChars(env, jlibPath, NULL);
    if (path == NULL) {
        pthread_mutex_unlock(&g_init_lock);
        return;
    }
    void *handle = dlopen(path, RTLD_NOW | RTLD_LOCAL);
    if (handle == NULL) {
        const char *err = dlerror();
        char buf[512];
        snprintf(buf, sizeof(buf), "dlopen(%s) failed: %s", path, err ? err : "unknown");
        (*env)->ReleaseStringUTFChars(env, jlibPath, path);
        pthread_mutex_unlock(&g_init_lock);
        throw_runtime(env, buf);
        return;
    }
    (*env)->ReleaseStringUTFChars(env, jlibPath, path);

    fn_grid_code_t s_grid_code = (fn_grid_code_t)load_sym(env, handle, "dggs_stream_py_grid_code");
    fn_grid_lonlat_to_cell_t s_lonlat = (fn_grid_lonlat_to_cell_t)load_sym(env, handle, "dggs_stream_py_grid_lonlat_to_cell");
    fn_points_open_t s_open = (fn_points_open_t)load_sym(env, handle, "dggs_stream_py_points_open");
    fn_points_next_t s_next = (fn_points_next_t)load_sym(env, handle, "dggs_stream_py_points_next");
    fn_points_free_t s_pfree = (fn_points_free_t)load_sym(env, handle, "dggs_stream_py_points_free");
    fn_merge_partials_v2_t s_merge = (fn_merge_partials_v2_t)load_sym(env, handle, "dggs_stream_py_merge_partials_v2");
    fn_stays_t s_stays = (fn_stays_t)load_optional_sym(handle, "dggs_stream_py_stays");
    fn_grid_max_resolution_t s_max_res =
        (fn_grid_max_resolution_t)load_optional_sym(handle, "dggs_stream_py_grid_max_resolution");
    fn_free_arrow_stream_t s_sfree = (fn_free_arrow_stream_t)load_sym(env, handle, "dggs_stream_py_free_arrow_stream");
    fn_free_string_t s_cfree = (fn_free_string_t)load_sym(env, handle, "dggs_stream_py_free_string");

    if (!s_grid_code || !s_lonlat || !s_open || !s_next || !s_pfree || !s_merge || !s_sfree || !s_cfree) {
        dlclose(handle);
        pthread_mutex_unlock(&g_init_lock);
        return;
    }
    g_grid_code = s_grid_code;
    g_grid_lonlat_to_cell = s_lonlat;
    g_points_open = s_open;
    g_points_next = s_next;
    g_points_free = s_pfree;
    g_merge_partials_v2 = s_merge;
    g_stays = s_stays;
    g_grid_max_resolution = s_max_res;
    g_free_arrow_stream = s_sfree;
    g_free_string = s_cfree;
    g_lib_handle = handle;
    pthread_mutex_unlock(&g_init_lock);
}

JNIEXPORT jint JNICALL Java_io_dggsstream_flink_DggsNative_nativeGridCode(
    JNIEnv *env, jclass cls, jstring jgridName) {
    (void)cls;
    if (!ensure_loaded(env)) {
        return -1;
    }
    if (jgridName == NULL) {
        return -1;
    }
    const char *name = (*env)->GetStringUTFChars(env, jgridName, NULL);
    if (name == NULL) {
        return -1;
    }
    int code = g_grid_code(name);
    (*env)->ReleaseStringUTFChars(env, jgridName, name);
    return (jint)code;
}

/* The finest level of `gridCode`, -1 for an unknown grid, or -2 when the library does not
 * export the lookup. */
JNIEXPORT jint JNICALL Java_io_dggsstream_flink_DggsNative_nativeGridMaxResolution(
    JNIEnv *env, jclass cls, jint gridCode) {
    (void)cls;
    if (!ensure_loaded(env)) {
        return -1;
    }
    if (g_grid_max_resolution == NULL) {
        return -2;
    }
    return (jint)g_grid_max_resolution((int)gridCode);
}

JNIEXPORT jlong JNICALL Java_io_dggsstream_flink_DggsNative_nativeLonLatToCell(
    JNIEnv *env, jclass cls, jint gridCode, jdouble lon, jdouble lat, jint res) {
    (void)cls;
    if (!ensure_loaded(env)) {
        return 0;
    }
    return (jlong)g_grid_lonlat_to_cell((int)gridCode, (double)lon, (double)lat, (int64_t)res);
}

static void *open_points_reader(
    JNIEnv *env,
    jdoubleArray jlons,
    jdoubleArray jlats,
    jdoubleArray jvalues,
    jdoubleArray jacc,
    jboolean hasAcc,
    jstring joptionsJson) {
    int64_t len = (int64_t)(*env)->GetArrayLength(env, jlons);
    if ((*env)->GetArrayLength(env, jlats) != len || (*env)->GetArrayLength(env, jvalues) != len) {
        throw_runtime(env, "lons, lats, and values must have the same length");
        return NULL;
    }
    if (hasAcc && (jacc == NULL || (*env)->GetArrayLength(env, jacc) != len)) {
        throw_runtime(env, "accuracies length mismatch");
        return NULL;
    }
    int n_cols = hasAcc ? 4 : 3;
    const char *names[4] = {"lon", "lat", "value", "accuracy"};
    const char *formats[4] = {"g", "g", "g", "g"};
    const int64_t flags[4] = {0, 0, ARROW_FLAG_NULLABLE, ARROW_FLAG_NULLABLE};
    struct ArrowArray *children[4] = {NULL, NULL, NULL, NULL};

    children[0] = copy_jdouble_column(env, jlons, len, 0);
    children[1] = copy_jdouble_column(env, jlats, len, 0);
    children[2] = copy_jdouble_column(env, jvalues, len, 1);
    if (hasAcc) {
        children[3] = copy_jdouble_column(env, jacc, len, 1);
    }
    for (int i = 0; i < n_cols; i++) {
        if (children[i] == NULL) {
            for (int j = 0; j < n_cols; j++) {
                if (children[j] != NULL) {
                    children[j]->release(children[j]);
                    free(children[j]);
                }
            }
            if (!(*env)->ExceptionCheck(env)) {
                throw_runtime(env, "out of memory building input ArrowArray");
            }
            return NULL;
        }
    }

    struct ArrowArrayStream stream;
    memset(&stream, 0, sizeof(stream));
    if (build_single_batch_stream(&stream, len, names, formats, flags, children, n_cols) != 0) {
        for (int i = 0; i < n_cols; i++) {
            children[i]->release(children[i]);
            free(children[i]);
        }
        throw_runtime(env, "out of memory building ArrowArrayStream");
        return NULL;
    }

    const char *opts = joptionsJson ? (*env)->GetStringUTFChars(env, joptionsJson, NULL) : NULL;
    char *err = NULL;
    void *reader = g_points_open(&stream, opts, &err);
    if (opts != NULL) {
        (*env)->ReleaseStringUTFChars(env, joptionsJson, opts);
    }
    if (stream.release != NULL) {
        stream.release(&stream);
    }
    if (reader == NULL) {
        throw_c_err_and_free(env, err, "dggs_stream_py_points_open failed");
        return NULL;
    }
    return reader;
}

JNIEXPORT jobject JNICALL Java_io_dggsstream_flink_DggsNative_nativePointsToPartials(
    JNIEnv *env,
    jclass cls,
    jdoubleArray jlons,
    jdoubleArray jlats,
    jdoubleArray jvalues,
    jdoubleArray jacc,
    jboolean hasAcc,
    jstring jgridIndexCol,
    jstring joptionsJson) {
    (void)cls;
    if (!ensure_loaded(env)) {
        return NULL;
    }
    void *reader = open_points_reader(env, jlons, jlats, jvalues, jacc, hasAcc, joptionsJson);
    if (reader == NULL) {
        return NULL;
    }
    const char *grid_col = (*env)->GetStringUTFChars(env, jgridIndexCol, NULL);
    if (grid_col == NULL) {
        g_points_free(reader);
        return NULL;
    }
    jobject out = drain_partial_stream(env, reader, NULL, grid_col);
    (*env)->ReleaseStringUTFChars(env, jgridIndexCol, grid_col);
    g_points_free(reader);
    return out;
}

JNIEXPORT jobject JNICALL Java_io_dggsstream_flink_DggsNative_nativePointsToCells(
    JNIEnv *env,
    jclass cls,
    jdoubleArray jlons,
    jdoubleArray jlats,
    jdoubleArray jvalues,
    jdoubleArray jacc,
    jboolean hasAcc,
    jstring jgridIndexCol,
    jobjectArray jstatCols,
    jstring joptionsJson) {
    (void)cls;
    if (!ensure_loaded(env)) {
        return NULL;
    }
    int num_stats = (int)(*env)->GetArrayLength(env, jstatCols);
    const char **stat_cols = calloc((size_t)(num_stats > 0 ? num_stats : 1), sizeof(char *));
    jstring *stat_jstrs = calloc((size_t)(num_stats > 0 ? num_stats : 1), sizeof(jstring));
    if (stat_cols == NULL || stat_jstrs == NULL) {
        free(stat_cols);
        free(stat_jstrs);
        throw_runtime(env, "out of memory");
        return NULL;
    }
    for (int i = 0; i < num_stats; i++) {
        stat_jstrs[i] = (jstring)(*env)->GetObjectArrayElement(env, jstatCols, i);
        stat_cols[i] = (*env)->GetStringUTFChars(env, stat_jstrs[i], NULL);
    }

    void *reader = open_points_reader(env, jlons, jlats, jvalues, jacc, hasAcc, joptionsJson);
    jobject out = NULL;
    if (reader != NULL) {
        const char *grid_col = (*env)->GetStringUTFChars(env, jgridIndexCol, NULL);
        if (grid_col != NULL) {
            out = drain_stats_stream(env, reader, NULL, grid_col, stat_cols, num_stats, 0);
            (*env)->ReleaseStringUTFChars(env, jgridIndexCol, grid_col);
        }
        g_points_free(reader);
    }
    for (int i = 0; i < num_stats; i++) {
        if (stat_cols[i] != NULL) {
            (*env)->ReleaseStringUTFChars(env, stat_jstrs[i], stat_cols[i]);
        }
    }
    free(stat_cols);
    free(stat_jstrs);
    return out;
}

JNIEXPORT jobject JNICALL Java_io_dggsstream_flink_DggsNative_nativeMergePartials(
    JNIEnv *env,
    jclass cls,
    jbyteArray jres,
    jlongArray jcells,
    jintArray jstateOffsets,
    jbyteArray jstateBytes,
    jstring jgridIndexCol,
    jobjectArray jstatCols,
    jstring jcolumnsCsv,
    jstring joptionsJson) {
    (void)cls;
    if (!ensure_loaded(env)) {
        return NULL;
    }
    int64_t len = (int64_t)(*env)->GetArrayLength(env, jres);
    if ((*env)->GetArrayLength(env, jcells) != len ||
        (*env)->GetArrayLength(env, jstateOffsets) != len + 1) {
        throw_runtime(env, "partial batch array lengths mismatch");
        return NULL;
    }
    int64_t nbytes = (int64_t)(*env)->GetArrayLength(env, jstateBytes);

    uint8_t *res_buf = len > 0 ? malloc((size_t)len) : NULL;
    uint64_t *cell_buf = len > 0 ? malloc((size_t)len * sizeof(uint64_t)) : NULL;
    int32_t *off_buf = malloc((size_t)(len + 1) * sizeof(int32_t));
    uint8_t *data_buf = nbytes > 0 ? malloc((size_t)nbytes) : NULL;
    if ((len > 0 && (res_buf == NULL || cell_buf == NULL)) ||
        off_buf == NULL ||
        (nbytes > 0 && data_buf == NULL)) {
        free(res_buf);
        free(cell_buf);
        free(off_buf);
        free(data_buf);
        throw_runtime(env, "out of memory");
        return NULL;
    }
    if (len > 0) {
        (*env)->GetByteArrayRegion(env, jres, 0, (jsize)len, (jbyte *)res_buf);
        (*env)->GetLongArrayRegion(env, jcells, 0, (jsize)len, (jlong *)cell_buf);
    }
    (*env)->GetIntArrayRegion(env, jstateOffsets, 0, (jsize)(len + 1), (jint *)off_buf);
    /* Validate the copied offsets before handing their buffer to Arrow. */
    int valid = off_buf[0] == 0 && off_buf[len] == nbytes;
    for (int64_t i = 0; valid && i < len; i++) {
        valid = off_buf[i] <= off_buf[i + 1];
    }
    if (!valid) {
        free(res_buf);
        free(cell_buf);
        free(off_buf);
        free(data_buf);
        throw_runtime(env, "partial state offsets must span the byte buffer in order");
        return NULL;
    }
    if (nbytes > 0) {
        (*env)->GetByteArrayRegion(env, jstateBytes, 0, (jsize)nbytes, (jbyte *)data_buf);
    }

    const char *grid_col = (*env)->GetStringUTFChars(env, jgridIndexCol, NULL);
    const char *cols_csv = jcolumnsCsv ? (*env)->GetStringUTFChars(env, jcolumnsCsv, NULL) : NULL;
    const char *opts = joptionsJson ? (*env)->GetStringUTFChars(env, joptionsJson, NULL) : NULL;
    if (grid_col == NULL) {
        free(res_buf);
        free(cell_buf);
        free(off_buf);
        free(data_buf);
        if (cols_csv) (*env)->ReleaseStringUTFChars(env, jcolumnsCsv, cols_csv);
        if (opts) (*env)->ReleaseStringUTFChars(env, joptionsJson, opts);
        return NULL;
    }

    const char *names[3] = {"resolution", grid_col, "partial_state"};
    const char *formats[3] = {"C", "L", "z"};
    const int64_t flags[3] = {0, 0, 0};
    struct ArrowArray *children[3] = {
        alloc_primitive_array(len, 0, NULL, res_buf),
        alloc_primitive_array(len, 0, NULL, cell_buf),
        alloc_binary_array(len, off_buf, data_buf),
    };
    if (!children[0] || !children[1] || !children[2]) {
        for (int i = 0; i < 3; i++) {
            if (children[i]) {
                children[i]->release(children[i]);
                free(children[i]);
            }
        }
        (*env)->ReleaseStringUTFChars(env, jgridIndexCol, grid_col);
        if (cols_csv) (*env)->ReleaseStringUTFChars(env, jcolumnsCsv, cols_csv);
        if (opts) (*env)->ReleaseStringUTFChars(env, joptionsJson, opts);
        throw_runtime(env, "out of memory building partial ArrowArray");
        return NULL;
    }

    struct ArrowArrayStream in_stream;
    memset(&in_stream, 0, sizeof(in_stream));
    if (build_single_batch_stream(&in_stream, len, names, formats, flags, children, 3) != 0) {
        for (int i = 0; i < 3; i++) {
            children[i]->release(children[i]);
            free(children[i]);
        }
        (*env)->ReleaseStringUTFChars(env, jgridIndexCol, grid_col);
        if (cols_csv) (*env)->ReleaseStringUTFChars(env, jcolumnsCsv, cols_csv);
        if (opts) (*env)->ReleaseStringUTFChars(env, joptionsJson, opts);
        throw_runtime(env, "out of memory building partial ArrowArrayStream");
        return NULL;
    }

    char *err = NULL;
    struct ArrowArrayStream *out_stream = g_merge_partials_v2(&in_stream, 0, cols_csv, opts, &err);
    if (in_stream.release != NULL) {
        in_stream.release(&in_stream);
    }
    if (cols_csv) (*env)->ReleaseStringUTFChars(env, jcolumnsCsv, cols_csv);
    if (opts) (*env)->ReleaseStringUTFChars(env, joptionsJson, opts);

    if (out_stream == NULL) {
        (*env)->ReleaseStringUTFChars(env, jgridIndexCol, grid_col);
        throw_c_err_and_free(env, err, "dggs_stream_py_merge_partials_v2 failed");
        return NULL;
    }

    int num_stats = (int)(*env)->GetArrayLength(env, jstatCols);
    const char **stat_cols = calloc((size_t)(num_stats > 0 ? num_stats : 1), sizeof(char *));
    jstring *stat_jstrs = calloc((size_t)(num_stats > 0 ? num_stats : 1), sizeof(jstring));
    if (stat_cols == NULL || stat_jstrs == NULL) {
        free(stat_cols);
        free(stat_jstrs);
        g_free_arrow_stream(out_stream);
        (*env)->ReleaseStringUTFChars(env, jgridIndexCol, grid_col);
        throw_runtime(env, "out of memory");
        return NULL;
    }
    for (int i = 0; i < num_stats; i++) {
        stat_jstrs[i] = (jstring)(*env)->GetObjectArrayElement(env, jstatCols, i);
        stat_cols[i] = (*env)->GetStringUTFChars(env, stat_jstrs[i], NULL);
    }

    jobject out = drain_stats_stream(env, NULL, out_stream, grid_col, stat_cols, num_stats, jcolumnsCsv == NULL);

    for (int i = 0; i < num_stats; i++) {
        if (stat_cols[i] != NULL) {
            (*env)->ReleaseStringUTFChars(env, stat_jstrs[i], stat_cols[i]);
        }
    }
    free(stat_cols);
    free(stat_jstrs);
    (*env)->ReleaseStringUTFChars(env, jgridIndexCol, grid_col);
    g_free_arrow_stream(out_stream);
    return out;
}

static jintArray new_int_array_from_u64(JNIEnv *env, const uint64_t *src, jsize len) {
    jintArray arr = (*env)->NewIntArray(env, len);
    if (arr == NULL || len == 0) {
        return arr;
    }
    jint *tmp = malloc((size_t)len * sizeof(jint));
    if (tmp == NULL) {
        throw_runtime(env, "out of memory");
        return NULL;
    }
    for (jsize i = 0; i < len; i++) {
        tmp[i] = (jint)src[i];
    }
    (*env)->SetIntArrayRegion(env, arr, 0, len, tmp);
    free(tmp);
    return arr;
}

JNIEXPORT jlongArray JNICALL Java_io_dggsstream_flink_DggsNative_nativeLonLatToCells(
    JNIEnv *env, jclass cls, jint gridCode, jdoubleArray jlons, jdoubleArray jlats, jint res) {
    (void)cls;
    if (!ensure_loaded(env)) {
        return NULL;
    }
    if (jlons == NULL || jlats == NULL) {
        throw_runtime(env, "lons and lats must not be null");
        return NULL;
    }
    jsize len = (*env)->GetArrayLength(env, jlons);
    if ((*env)->GetArrayLength(env, jlats) != len) {
        throw_runtime(env, "lons and lats must have the same length");
        return NULL;
    }
    jlongArray out = (*env)->NewLongArray(env, len);
    if (out == NULL || len == 0) {
        return out;
    }
    jdouble *lons = (*env)->GetDoubleArrayElements(env, jlons, NULL);
    jdouble *lats = lons ? (*env)->GetDoubleArrayElements(env, jlats, NULL) : NULL;
    jlong *cells = malloc((size_t)len * sizeof(jlong));
    if (lons == NULL || lats == NULL || cells == NULL) {
        if (lons) (*env)->ReleaseDoubleArrayElements(env, jlons, lons, JNI_ABORT);
        if (lats) (*env)->ReleaseDoubleArrayElements(env, jlats, lats, JNI_ABORT);
        free(cells);
        if (!(*env)->ExceptionCheck(env)) {
            throw_runtime(env, "out of memory");
        }
        return NULL;
    }
    for (jsize i = 0; i < len; i++) {
        cells[i] = (jlong)g_grid_lonlat_to_cell((int)gridCode, (double)lons[i], (double)lats[i], (int64_t)res);
    }
    (*env)->ReleaseDoubleArrayElements(env, jlons, lons, JNI_ABORT);
    (*env)->ReleaseDoubleArrayElements(env, jlats, lats, JNI_ABORT);
    (*env)->SetLongArrayRegion(env, out, 0, len, cells);
    free(cells);
    return out;
}

JNIEXPORT jobject JNICALL Java_io_dggsstream_flink_DggsNative_nativeFindStays(
    JNIEnv *env,
    jclass cls,
    jdoubleArray jlons,
    jdoubleArray jlats,
    jlongArray jtimes,
    jbyteArray jtrackStarts,
    jdouble radiusM,
    jdouble minDurationMs,
    jdouble maxGapMs,
    jboolean keepPending) {
    (void)cls;
    if (!ensure_loaded(env)) {
        return NULL;
    }
    if (jlons == NULL || jlats == NULL || jtimes == NULL || jtrackStarts == NULL) {
        throw_runtime(env, "stays input arrays must not be null");
        return NULL;
    }
    if (g_stays == NULL) {
        throw_runtime(env,
            "the native library does not export dggs_stream_py_stays: deviceStays needs a "
            "dggs_stream build with stay detection (point DGGS_STREAM_PYTHON_LIB at the full library)");
        return NULL;
    }
    jsize len = (*env)->GetArrayLength(env, jlons);
    if ((*env)->GetArrayLength(env, jlats) != len ||
        (*env)->GetArrayLength(env, jtimes) != len ||
        (*env)->GetArrayLength(env, jtrackStarts) != len) {
        throw_runtime(env, "stays input array lengths mismatch");
        return NULL;
    }

    jdouble *lons = NULL;
    jdouble *lats = NULL;
    jlong *times = NULL;
    jbyte *starts = NULL;
    uint64_t *out_first = NULL;
    uint64_t *out_last = NULL;
    uint64_t *pend_first = NULL;
    uint64_t *pend_end = NULL;
    uint64_t pend_count = 0;
    int keep = keepPending ? 1 : 0;

    if (len > 0) {
        lons = (*env)->GetDoubleArrayElements(env, jlons, NULL);
        lats = lons ? (*env)->GetDoubleArrayElements(env, jlats, NULL) : NULL;
        times = lats ? (*env)->GetLongArrayElements(env, jtimes, NULL) : NULL;
        starts = times ? (*env)->GetByteArrayElements(env, jtrackStarts, NULL) : NULL;
        out_first = malloc((size_t)len * sizeof(uint64_t));
        out_last = malloc((size_t)len * sizeof(uint64_t));
        if (keep) {
            pend_first = malloc((size_t)len * sizeof(uint64_t));
            pend_end = malloc((size_t)len * sizeof(uint64_t));
        }
        if (!lons || !lats || !times || !starts || !out_first || !out_last ||
            (keep && (!pend_first || !pend_end))) {
            if (lons) (*env)->ReleaseDoubleArrayElements(env, jlons, lons, JNI_ABORT);
            if (lats) (*env)->ReleaseDoubleArrayElements(env, jlats, lats, JNI_ABORT);
            if (times) (*env)->ReleaseLongArrayElements(env, jtimes, times, JNI_ABORT);
            if (starts) (*env)->ReleaseByteArrayElements(env, jtrackStarts, starts, JNI_ABORT);
            free(out_first);
            free(out_last);
            free(pend_first);
            free(pend_end);
            if (!(*env)->ExceptionCheck(env)) {
                throw_runtime(env, "out of memory");
            }
            return NULL;
        }
    }

    char *err = NULL;
    int64_t count = g_stays(
        (size_t)len,
        (const double *)lons,
        (const double *)lats,
        (const int64_t *)times,
        NULL,
        (const uint8_t *)starts,
        (double)radiusM,
        (double)minDurationMs,
        (double)maxGapMs,
        keep,
        out_first,
        out_last,
        pend_first,
        pend_end,
        &pend_count,
        &err);

    if (lons) (*env)->ReleaseDoubleArrayElements(env, jlons, lons, JNI_ABORT);
    if (lats) (*env)->ReleaseDoubleArrayElements(env, jlats, lats, JNI_ABORT);
    if (times) (*env)->ReleaseLongArrayElements(env, jtimes, times, JNI_ABORT);
    if (starts) (*env)->ReleaseByteArrayElements(env, jtrackStarts, starts, JNI_ABORT);

    if (count < 0) {
        free(out_first);
        free(out_last);
        free(pend_first);
        free(pend_end);
        throw_c_err_and_free(env, err, "dggs_stream_py_stays failed");
        return NULL;
    }

    jsize n_stays = (jsize)count;
    jsize n_pend = keep ? (jsize)pend_count : 0;
    jintArray jfirst = new_int_array_from_u64(env, out_first, n_stays);
    jintArray jlast = jfirst ? new_int_array_from_u64(env, out_last, n_stays) : NULL;
    jintArray jpfirst = jlast ? new_int_array_from_u64(env, pend_first, n_pend) : NULL;
    jintArray jpend = jpfirst ? new_int_array_from_u64(env, pend_end, n_pend) : NULL;

    free(out_first);
    free(out_last);
    free(pend_first);
    free(pend_end);

    if (!jfirst || !jlast || !jpfirst || !jpend) {
        return NULL;
    }

    jclass batch_cls = (*env)->FindClass(env, "io/dggsstream/flink/StayBatch");
    jmethodID ctor = batch_cls
        ? (*env)->GetMethodID(env, batch_cls, "<init>", "([I[I[I[I)V")
        : NULL;
    if (!batch_cls || !ctor) {
        return NULL;
    }
    return (*env)->NewObject(env, batch_cls, ctor, jfirst, jlast, jpfirst, jpend);
}
