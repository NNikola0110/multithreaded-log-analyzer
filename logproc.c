#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <time.h>
#include <limits.h>
#include <pthread.h>
#include <semaphore.h>
#include <dirent.h>
#include <sys/types.h>
#include <sys/stat.h>

#ifndef PATH_MAX
#define PATH_MAX 4096
#endif


#define WORKER_COUNT   6
#define QUEUE_CAP      256
#define MSG_BUCKETS    4096
#define SCAN_INTERVAL  5



typedef enum { LVL_ERROR, LVL_WARNING, LVL_INFO, LVL_UNKNOWN } Level;


typedef struct FileEntry {
    char            path[PATH_MAX];
    time_t          last_mtime;
    int             pending;
    long            last_seq;
    int             counted;
    pthread_mutex_t lock;
} FileEntry;


typedef struct {
    FileEntry     **items;
    int             count;
    int             cap;
    pthread_mutex_t lock;
} FileRegistry;


typedef struct {
    FileEntry      *items[QUEUE_CAP];
    int             head, tail, count;
    pthread_mutex_t lock;
    sem_t           slots_empty;
    sem_t           slots_full;
} WorkQueue;


typedef struct {
    long            total_files;
    long            total_lines;
    long            error_count;
    long            warning_count;
    long            info_count;
    pthread_mutex_t lock;
} Stats;


typedef struct MsgNode {
    char           *message;
    long            count;
    struct MsgNode *next;
} MsgNode;


typedef struct {
    MsgNode       **buckets;
    int             nbuckets;
    int             nmessages;
    pthread_mutex_t lock;
} MsgTable;

typedef struct { const char *msg; long count; } MsgSnap;



static volatile int running       = 1;
static volatile int g_watch_active = 0;

static FileRegistry g_reg;
static WorkQueue    g_queue;
static Stats        g_stats;
static MsgTable     g_msgs;

static pthread_mutex_t g_print_lock = PTHREAD_MUTEX_INITIALIZER;

static pthread_mutex_t g_sleep_mtx = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  g_sleep_cv  = PTHREAD_COND_INITIALIZER;

static pthread_t  g_workers[WORKER_COUNT];
static pthread_t *g_scanners = NULL;
static int        g_scanner_count = 0;
static int        g_scanner_cap   = 0;

static void  msg_inc(MsgTable *t, const char *msg);
static void  print_stats_box(int clear);


static unsigned long hash_str(const char *s)
{
    unsigned long h = 5381;
    int c;
    while ((c = *s++))
        h = ((h << 5) + h) + (unsigned char)c;
    return h;
}

static int parse_log_line(const char *line, long *seq_out, Level *lvl_out,
                          const char **msg_out)
{
    char *end;
    long seq = strtol(line, &end, 10);
    if (end == line)
        return 0;

    const char *sev = strstr(line, "severity=\"");
    if (!sev)
        return 0;

    const char *lvl = sev + 10;
    const char *q   = strchr(lvl, '"');
    if (!q)
        return 0;

    size_t len = (size_t)(q - lvl);
    Level level;
    if      (len == 5 && strncmp(lvl, "ERROR",   5) == 0) level = LVL_ERROR;
    else if (len == 7 && strncmp(lvl, "WARNING", 7) == 0) level = LVL_WARNING;
    else if (len == 4 && strncmp(lvl, "INFO",    4) == 0) level = LVL_INFO;
    else                                                  level = LVL_UNKNOWN;

    const char *msg = q + 1;
    while (*msg == ' ')
        msg++;

    *seq_out = seq;
    *lvl_out = level;
    *msg_out = msg;
    return 1;
}

static void interruptible_sleep(int seconds)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += seconds;

    pthread_mutex_lock(&g_sleep_mtx);
    while (running) {
        int r = pthread_cond_timedwait(&g_sleep_cv, &g_sleep_mtx, &ts);
        if (r == ETIMEDOUT)
            break;
    }
    pthread_mutex_unlock(&g_sleep_mtx);
}

static void print_box(char **lines, int n, const char *lpad, const char *rpad)
{
    size_t w = 0;
    for (int i = 0; i < n; i++) {
        size_t l = strlen(lines[i]);
        if (l > w) w = l;
    }
    size_t inner = strlen(lpad) + w + strlen(rpad);

    for (size_t i = 0; i < inner; i++) putchar('=');
    putchar('\n');
    for (int i = 0; i < n; i++) {
        printf("%s%s", lpad, lines[i]);
        for (size_t s = strlen(lines[i]); s < w; s++) putchar(' ');
        printf("%s\n", rpad);
    }
    for (size_t i = 0; i < inner; i++) putchar('=');
    putchar('\n');
    fflush(stdout);
}

static void wq_init(WorkQueue *q)
{
    q->head = q->tail = q->count = 0;
    pthread_mutex_init(&q->lock, NULL);
    sem_init(&q->slots_empty, 0, QUEUE_CAP);
    sem_init(&q->slots_full,  0, 0);
}

static void wq_enqueue(WorkQueue *q, FileEntry *e)
{
    sem_wait(&q->slots_empty);
    if (!running) {
        sem_post(&q->slots_empty);
        return;
    }
    pthread_mutex_lock(&q->lock);
    q->items[q->tail] = e;
    q->tail = (q->tail + 1) % QUEUE_CAP;
    q->count++;
    pthread_mutex_unlock(&q->lock);
    sem_post(&q->slots_full);
}

static FileEntry *wq_dequeue(WorkQueue *q)
{
    sem_wait(&q->slots_full);
    pthread_mutex_lock(&q->lock);
    if (q->count == 0) {
        pthread_mutex_unlock(&q->lock);
        return NULL;
    }
    FileEntry *e = q->items[q->head];
    q->head = (q->head + 1) % QUEUE_CAP;
    q->count--;
    pthread_mutex_unlock(&q->lock);
    sem_post(&q->slots_empty);
    return e;
}

static void registry_init(FileRegistry *r)
{
    r->items = NULL;
    r->count = r->cap = 0;
    pthread_mutex_init(&r->lock, NULL);
}

static FileEntry *registry_observe(FileRegistry *r, const char *path, time_t mtime)
{
    pthread_mutex_lock(&r->lock);

    FileEntry *found = NULL;
    for (int i = 0; i < r->count; i++) {
        if (strcmp(r->items[i]->path, path) == 0) {
            found = r->items[i];
            break;
        }
    }

    FileEntry *to_enqueue = NULL;
    if (found) {
        if (found->last_mtime != mtime) {
            found->last_mtime = mtime;
            if (!found->pending) {
                found->pending = 1;
                to_enqueue = found;
            }
        }
    } else {
        FileEntry *e = calloc(1, sizeof *e);
        snprintf(e->path, sizeof e->path, "%s", path);
        e->last_mtime = mtime;
        e->last_seq   = 0;
        e->counted    = 0;
        e->pending    = 1;
        pthread_mutex_init(&e->lock, NULL);

        if (r->count == r->cap) {
            r->cap   = r->cap ? r->cap * 2 : 64;
            r->items = realloc(r->items, (size_t)r->cap * sizeof(FileEntry *));
        }
        r->items[r->count++] = e;
        to_enqueue = e;
    }

    pthread_mutex_unlock(&r->lock);
    return to_enqueue;
}

static void registry_clear_pending(FileRegistry *r, FileEntry *e)
{
    pthread_mutex_lock(&r->lock);
    e->pending = 0;
    pthread_mutex_unlock(&r->lock);
}

static void stats_init(Stats *s)
{
    s->total_files = s->total_lines = 0;
    s->error_count = s->warning_count = s->info_count = 0;
    pthread_mutex_init(&s->lock, NULL);
}

static void stats_add(Stats *s, long lines, long err, long warn, long info,
                      int new_file)
{
    pthread_mutex_lock(&s->lock);
    s->total_lines   += lines;
    s->error_count   += err;
    s->warning_count += warn;
    s->info_count    += info;
    if (new_file)
        s->total_files++;
    pthread_mutex_unlock(&s->lock);
}

static void msgtable_init(MsgTable *t, int nbuckets)
{
    t->nbuckets  = nbuckets;
    t->nmessages = 0;
    t->buckets   = calloc((size_t)nbuckets, sizeof(MsgNode *));
    pthread_mutex_init(&t->lock, NULL);
}

static void msg_inc(MsgTable *t, const char *msg)
{
    unsigned long h = hash_str(msg) % (unsigned long)t->nbuckets;

    pthread_mutex_lock(&t->lock);
    for (MsgNode *n = t->buckets[h]; n; n = n->next) {
        if (strcmp(n->message, msg) == 0) {
            n->count++;
            pthread_mutex_unlock(&t->lock);
            return;
        }
    }
    MsgNode *n = malloc(sizeof *n);
    n->message     = strdup(msg);
    n->count       = 1;
    n->next        = t->buckets[h];
    t->buckets[h]  = n;
    t->nmessages++;
    pthread_mutex_unlock(&t->lock);
}

static void process_file(FileEntry *e)
{
    pthread_mutex_lock(&e->lock);

    long start  = e->last_seq;
    long maxseq = e->last_seq;
    long c_lines = 0, c_err = 0, c_warn = 0, c_info = 0;
    int  opened  = 0;

    FILE *f = fopen(e->path, "r");
    if (f) {
        opened = 1;
        char  *buf = NULL;
        size_t cap = 0;
        ssize_t n;
        while ((n = getline(&buf, &cap, f)) != -1) {
            while (n > 0 && (buf[n - 1] == '\n' || buf[n - 1] == '\r'))
                buf[--n] = '\0';

            long seq; Level lvl; const char *msg;
            if (!parse_log_line(buf, &seq, &lvl, &msg))
                continue;
            if (seq <= start)
                continue;

            c_lines++;
            if      (lvl == LVL_ERROR)   c_err++;
            else if (lvl == LVL_WARNING) c_warn++;
            else if (lvl == LVL_INFO)    c_info++;

            if (*msg)
                msg_inc(&g_msgs, msg);
            if (seq > maxseq)
                maxseq = seq;
        }
        free(buf);
        fclose(f);
    }

    int new_file = 0;
    if (opened) {
        if (maxseq > e->last_seq)
            e->last_seq = maxseq;
        if (!e->counted) {
            e->counted = 1;
            new_file = 1;
        }
    }
    pthread_mutex_unlock(&e->lock);

    if (opened)
        stats_add(&g_stats, c_lines, c_err, c_warn, c_info, new_file);
}

static void *worker_thread(void *arg)
{
    (void)arg;
    while (1) {
        FileEntry *e = wq_dequeue(&g_queue);
        if (!e)
            break;
        registry_clear_pending(&g_reg, e);
        process_file(e);
    }
    return NULL;
}

static void *scanner_thread(void *arg)
{
    char *dir = (char *)arg;

    while (running) {
        DIR *d = opendir(dir);
        if (!d) {
            pthread_mutex_lock(&g_print_lock);
            fprintf(stderr, "[scanner] ne mogu da otvorim '%s': %s\n",
                    dir, strerror(errno));
            pthread_mutex_unlock(&g_print_lock);
        } else {
            struct dirent *de;
            while (running && (de = readdir(d)) != NULL) {
                if (strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0)
                    continue;

                char path[PATH_MAX];
                snprintf(path, sizeof path, "%s/%s", dir, de->d_name);

                struct stat st;
                if (stat(path, &st) != 0)
                    continue;
                if (!S_ISREG(st.st_mode))
                    continue;

                FileEntry *e = registry_observe(&g_reg, path, st.st_mtime);
                if (e)
                    wq_enqueue(&g_queue, e);
            }
            closedir(d);
        }
        interruptible_sleep(SCAN_INTERVAL);
    }

    free(dir);
    return NULL;
}

static void *watch_thread(void *arg)
{
    (void)arg;
    while (g_watch_active) {
        print_stats_box(1);
        for (int i = 0; i < 10 && g_watch_active; i++) {
            struct timespec t = { 0, 100L * 1000L * 1000L };
            nanosleep(&t, NULL);
        }
    }
    return NULL;
}

static void print_stats_box(int clear)
{
    long files, lines, err, warn, info;
    pthread_mutex_lock(&g_stats.lock);
    files = g_stats.total_files;
    lines = g_stats.total_lines;
    err   = g_stats.error_count;
    warn  = g_stats.warning_count;
    info  = g_stats.info_count;
    pthread_mutex_unlock(&g_stats.lock);

    char b1[160], b2[160], b3[64], b4[64], b5[64];
    snprintf(b1, sizeof b1, "Ukupno procitanih log fajlova: %ld", files);
    snprintf(b2, sizeof b2, "Ukupno procitanih linija: %ld",      lines);
    snprintf(b3, sizeof b3, "ERROR: %ld",   err);
    snprintf(b4, sizeof b4, "WARNING: %ld", warn);
    snprintf(b5, sizeof b5, "INFO: %ld",    info);
    char *arr[5] = { b1, b2, b3, b4, b5 };

    pthread_mutex_lock(&g_print_lock);
    if (clear)
        fputs("\033[2J\033[H", stdout);
    print_box(arr, 5, "| ", " |");
    pthread_mutex_unlock(&g_print_lock);
}

static int cmp_desc(const void *a, const void *b)
{
    const MsgSnap *x = a, *y = b;
    if (y->count != x->count)
        return (y->count > x->count) ? 1 : -1;
    return strcmp(x->msg, y->msg);
}

static void handle_top(int n)
{
    if (n <= 0) {
        printf("Upotreba: top <N> (N mora biti > 0)\n");
        return;
    }

    pthread_mutex_lock(&g_msgs.lock);
    int m = g_msgs.nmessages;
    MsgSnap *arr = m ? malloc((size_t)m * sizeof *arr) : NULL;
    int k = 0;
    for (int b = 0; b < g_msgs.nbuckets; b++)
        for (MsgNode *p = g_msgs.buckets[b]; p; p = p->next) {
            arr[k].msg   = p->message;
            arr[k].count = p->count;
            k++;
        }
    pthread_mutex_unlock(&g_msgs.lock);

    if (k == 0) {
        printf("Nema zabelezenih log poruka.\n");
        free(arr);
        return;
    }

    qsort(arr, (size_t)k, sizeof *arr, cmp_desc);
    int show = (n < k) ? n : k;

    char **lines = malloc((size_t)show * sizeof(char *));
    for (int i = 0; i < show; i++) {
        char buf[1024];
        snprintf(buf, sizeof buf, "%d. %s (%ld)", i + 1, arr[i].msg, arr[i].count);
        lines[i] = strdup(buf);
    }

    pthread_mutex_lock(&g_print_lock);
    print_box(lines, show, "|", "|");
    pthread_mutex_unlock(&g_print_lock);

    for (int i = 0; i < show; i++)
        free(lines[i]);
    free(lines);
    free(arr);
}

static void print_prompt(void)
{
    pthread_mutex_lock(&g_print_lock);
    fputs("> ", stdout);
    fflush(stdout);
    pthread_mutex_unlock(&g_print_lock);
}

static void handle_add(const char *dir)
{
    if (!dir || !*dir) {
        printf("Upotreba: add <dir>\n");
        return;
    }

    DIR *test = opendir(dir);
    if (!test) {
        fprintf(stderr, "add: ne mogu da otvorim '%s': %s\n", dir, strerror(errno));
        return;
    }
    closedir(test);

    if (g_scanner_count == g_scanner_cap) {
        g_scanner_cap = g_scanner_cap ? g_scanner_cap * 2 : 8;
        g_scanners = realloc(g_scanners, (size_t)g_scanner_cap * sizeof(pthread_t));
    }

    char *d = strdup(dir);
    if (pthread_create(&g_scanners[g_scanner_count], NULL, scanner_thread, d) != 0) {
        perror("pthread_create (scanner)");
        free(d);
        return;
    }
    g_scanner_count++;
    printf("Dodat direktorijum: %s\n", dir);
}

static void handle_watch(void)
{
    g_watch_active = 1;

    pthread_t wt;
    if (pthread_create(&wt, NULL, watch_thread, NULL) != 0) {
        perror("pthread_create (watch)");
        g_watch_active = 0;
        return;
    }

    int c;
    while ((c = getchar()) != EOF)
        ;

    g_watch_active = 0;
    pthread_join(wt, NULL);
    clearerr(stdin);

    pthread_mutex_lock(&g_print_lock);
    fputs("\033[2J\033[H", stdout);
    fflush(stdout);
    pthread_mutex_unlock(&g_print_lock);
}

static void shutdown_all(void)
{
    pthread_mutex_lock(&g_sleep_mtx);
    running = 0;
    pthread_cond_broadcast(&g_sleep_cv);
    pthread_mutex_unlock(&g_sleep_mtx);

    for (int i = 0; i < g_scanner_count; i++)
        sem_post(&g_queue.slots_empty);
    for (int i = 0; i < g_scanner_count; i++)
        pthread_join(g_scanners[i], NULL);

    for (int i = 0; i < WORKER_COUNT; i++)
        sem_post(&g_queue.slots_full);
    for (int i = 0; i < WORKER_COUNT; i++)
        pthread_join(g_workers[i], NULL);

    for (int i = 0; i < g_reg.count; i++) {
        pthread_mutex_destroy(&g_reg.items[i]->lock);
        free(g_reg.items[i]);
    }
    free(g_reg.items);
    pthread_mutex_destroy(&g_reg.lock);

    for (int b = 0; b < g_msgs.nbuckets; b++) {
        MsgNode *p = g_msgs.buckets[b];
        while (p) {
            MsgNode *nx = p->next;
            free(p->message);
            free(p);
            p = nx;
        }
    }
    free(g_msgs.buckets);
    pthread_mutex_destroy(&g_msgs.lock);

    pthread_mutex_destroy(&g_queue.lock);
    sem_destroy(&g_queue.slots_empty);
    sem_destroy(&g_queue.slots_full);
    pthread_mutex_destroy(&g_stats.lock);
    free(g_scanners);

    printf("Dovidjenja.\n");
}

int main(void)
{
    setvbuf(stdout, NULL, _IOLBF, BUFSIZ);

    registry_init(&g_reg);
    wq_init(&g_queue);
    stats_init(&g_stats);
    msgtable_init(&g_msgs, MSG_BUCKETS);

    for (int i = 0; i < WORKER_COUNT; i++)
        pthread_create(&g_workers[i], NULL, worker_thread, NULL);

    printf("Sistem za konkurentnu obradu log fajlova.\n");
    printf("Komande: add <dir> | stats | top <N> | watch | stop\n");

    char line[4096];
    print_prompt();
    while (fgets(line, sizeof line, stdin)) {
        size_t L = strlen(line);
        while (L > 0 && (line[L - 1] == '\n' || line[L - 1] == '\r'))
            line[--L] = '\0';

        char *cmd = strtok(line, " \t");
        if (!cmd) {
            print_prompt();
            continue;
        }

        if (strcmp(cmd, "add") == 0) {
            handle_add(strtok(NULL, " \t"));
        } else if (strcmp(cmd, "stats") == 0) {
            print_stats_box(0);
        } else if (strcmp(cmd, "top") == 0) {
            char *arg = strtok(NULL, " \t");
            handle_top(arg ? atoi(arg) : 0);
        } else if (strcmp(cmd, "watch") == 0) {
            handle_watch();
        } else if (strcmp(cmd, "stop") == 0) {
            break;
        } else {
            printf("Nepoznata komanda: %s\n", cmd);
        }
        print_prompt();
    }

    printf("\nZaustavljanje...\n");
    shutdown_all();
    return 0;
}
