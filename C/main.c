#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>

static pthread_mutex_t console_mu = PTHREAD_MUTEX_INITIALIZER;
static void cprint(const char *s) {
    pthread_mutex_lock(&console_mu);
    puts(s);
    pthread_mutex_unlock(&console_mu);
}

static int N = 5, M = 5;

/* ── SERVER ── */

typedef struct { int from, to_user, content; } Message;

// Ticket represents one pending send request in the server's FIFO queue.
typedef struct Ticket {
    Message         msg;
    long            number;  // ordinal assigned at enqueue time
    int             acked;   // 1 = server confirmed delivery
    pthread_cond_t  cond;    // sender sleeps here waiting for ACK
    struct Ticket  *next;
} Ticket;

static pthread_mutex_t server_mu   = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  server_cond = PTHREAD_COND_INITIALIZER;
static Ticket         *ticket_head = NULL;
static Ticket         *ticket_tail = NULL;
static long            next_issue  = 0; // next ticket number to assign
static long            next_serve  = 0; // next ticket number server will process
static int             server_stop = 0;

// server_send is called by a user thread; blocks until the server ACKs delivery.
static void server_send(Message msg) {
    // Ticket lives on the sender's stack — no malloc needed.
    Ticket t = { .msg = msg, .number = 0, .acked = 0, .next = NULL };
    pthread_cond_init(&t.cond, NULL);

    pthread_mutex_lock(&server_mu);
    t.number = next_issue++;
    if (ticket_tail) ticket_tail->next = &t;
    else             ticket_head       = &t;
    ticket_tail = &t;
    pthread_cond_signal(&server_cond); // wake server if it was idle
    // Sender releases the mutex and sleeps until server sets acked = 1.
    while (!t.acked)
        pthread_cond_wait(&t.cond, &server_mu);
    pthread_mutex_unlock(&server_mu);
    pthread_cond_destroy(&t.cond);
}

/* ── RECEIVER CHANNEL (zero-buffer rendezvous) ── */

typedef struct {
    Message         msg;
    int             has_msg;   // 1 = message waiting in buffer
    int             consumed;  // 1 = receiver has taken the message
    int             finish;    // 1 = receiver should exit its loop
    pthread_mutex_t mu;
    pthread_cond_t  cond_srv;  // server sleeps here until consumed == 1
    pthread_cond_t  cond_rcv;  // receiver sleeps here waiting for a message
} RecvChan;

static RecvChan **recv_chan; // array of pointers [1..N]

// deliver is called by the server thread; blocks until the receiver consumes the message.
static void deliver(Message msg) {
    RecvChan *rc = recv_chan[msg.to_user];
    pthread_mutex_lock(&rc->mu);
    rc->msg = msg; rc->has_msg = 1; rc->consumed = 0;
    pthread_cond_signal(&rc->cond_rcv); // wake receiver
    // Server waits here until receiver sets consumed = 1.
    while (!rc->consumed)
        pthread_cond_wait(&rc->cond_srv, &rc->mu);
    pthread_mutex_unlock(&rc->mu);
}

/* ── COUNTERS ── */

static pthread_mutex_t delivered_mu = PTHREAD_MUTEX_INITIALIZER;
static int delivered = 0;
// received[i] is written only by receiver thread i — no mutex needed.
static int *received;

/* ── BARRIER ── */

typedef struct {
    int target, count;
    pthread_mutex_t mu;
    pthread_cond_t  cond;
} Barrier;

static void bar_init(Barrier *b, int n) {
    b->target = n; b->count = 0;
    pthread_mutex_init(&b->mu, NULL);
    pthread_cond_init(&b->cond, NULL);
}
static void bar_signal(Barrier *b) {
    pthread_mutex_lock(&b->mu);
    if (++b->count >= b->target) pthread_cond_broadcast(&b->cond);
    pthread_mutex_unlock(&b->mu);
}
static void bar_wait(Barrier *b) {
    pthread_mutex_lock(&b->mu);
    while (b->count < b->target) pthread_cond_wait(&b->cond, &b->mu);
    pthread_mutex_unlock(&b->mu);
}

static Barrier all_ready;    // all receiver channels initialised — safe to send
static Barrier all_sent;     // all senders finished — main can begin shutdown
static Barrier all_received; // all receivers finished — safe to free memory

/* ── SERVER THREAD ── */

static void *server_run(void *arg) {
    (void)arg;
    char buf[256];
    cprint("[SERVER] Started.");

    pthread_mutex_lock(&server_mu);
    for (;;) {
        // Sleep while queue is empty or the front ticket is not the next to serve.
        // This guarantees strict FIFO ordering even if tickets arrive out of order.
        while (!server_stop && (ticket_head == NULL || ticket_head->number != next_serve))
            pthread_cond_wait(&server_cond, &server_mu);

        if (server_stop && ticket_head == NULL) break;

        Ticket *t   = ticket_head;
        ticket_head = t->next;
        if (!ticket_head) ticket_tail = NULL;
        next_serve++;

        Message cur = t->msg;
        // Release server mutex before deliver so senders can still enqueue tickets
        // while the server is busy delivering.
        pthread_mutex_unlock(&server_mu);

        snprintf(buf, sizeof buf, "[SERVER] U%d -> U%d  (msg #%d) | delivering...",
                 cur.from, cur.to_user, cur.content);
        cprint(buf);

        deliver(cur); // blocks until receiver consumes

        pthread_mutex_lock(&delivered_mu);
        int d = ++delivered;
        pthread_mutex_unlock(&delivered_mu);

        snprintf(buf, sizeof buf, "[SERVER] ACK U%d -> U%d msg #%d | total: %d",
                 cur.from, cur.to_user, cur.content, d);
        cprint(buf);

        pthread_mutex_lock(&server_mu);
        t->acked = 1;
        pthread_cond_signal(&t->cond); // unblock the sender
    }
    pthread_mutex_unlock(&server_mu);

    cprint("[SERVER] Done.");
    return NULL;
}

/* ── RECEIVER THREAD ── */

// ReceiverArg bundles the two values passed to receiver_run via pthread_create.
typedef struct { int id; RecvChan *rc; } ReceiverArg;

static void *receiver_run(void *arg) {
    ReceiverArg *ra = arg;
    int id = ra->id;
    RecvChan *rc = ra->rc;
    free(ra);

    char buf[128];
    snprintf(buf, sizeof buf, "[U%d RCV] Ready.", id);
    cprint(buf);

    for (;;) {
        pthread_mutex_lock(&rc->mu);
        // Use while to guard against spurious wakeups.
        while (!rc->has_msg && !rc->finish)
            pthread_cond_wait(&rc->cond_rcv, &rc->mu);

        // finish may arrive while a last message is still unread — process it first.
        if (rc->finish && !rc->has_msg) {
            pthread_mutex_unlock(&rc->mu);
            break;
        }

        Message msg  = rc->msg;
        rc->has_msg  = 0;
        rc->consumed = 1;
        pthread_cond_signal(&rc->cond_srv); // unblock server in deliver()
        pthread_mutex_unlock(&rc->mu);

        snprintf(buf, sizeof buf, "[U%d RCV] Received from U%d  (msg #%d)",
                 id, msg.from, msg.content);
        cprint(buf);
        received[id]++; // safe: only this thread writes received[id]
    }

    snprintf(buf, sizeof buf, "[U%d RCV] Done.", id);
    cprint(buf);
    bar_signal(&all_received);
    return NULL;
}

/* ── USER THREAD ──
 * Steps:
 *   1. Initialise own recv_chan[id]
 *   2. Spawn receiver thread
 *   3. Signal all_ready  — "my channel is ready"
 *   4. Wait  all_ready   — "everyone is ready, safe to send"
 *   5. Send M messages via server_send()
 *   6. Signal all_sent
 */
static void *user_run(void *arg) {
    int id = (int)(intptr_t)arg;
    char buf[256];

    // Step 1: initialise receiver channel (calloc zeroes all flags).
    RecvChan *rc = calloc(1, sizeof *rc);
    pthread_mutex_init(&rc->mu,       NULL);
    pthread_cond_init (&rc->cond_srv, NULL);
    pthread_cond_init (&rc->cond_rcv, NULL);
    recv_chan[id] = rc; // publish globally BEFORE signalling all_ready

    // Step 2: spawn receiver thread.
    ReceiverArg *ra = malloc(sizeof *ra);
    ra->id = id; ra->rc = rc;
    pthread_t rcv_tid;
    pthread_create(&rcv_tid, NULL, receiver_run, ra);
    pthread_detach(rcv_tid); // receiver signals all_received when done

    // Steps 3+4: two-phase barrier — wait until every recv_chan[i] is initialised.
    bar_signal(&all_ready);
    bar_wait  (&all_ready);

    // Step 5: send M messages.
    snprintf(buf, sizeof buf, "[U%d SND] Started.", id);
    cprint(buf);

    unsigned int rng = (unsigned int)id * 1000;
    for (int j = 1; j <= M; j++) {
        int target = (rand_r(&rng) % N) + 1;
        snprintf(buf, sizeof buf, "[U%d SND] Sending msg #%d -> U%d | waiting for ACK...",
                 id, j, target);
        cprint(buf);

        server_send((Message){ .from = id, .to_user = target, .content = j });

        snprintf(buf, sizeof buf, "[U%d SND] ACK (msg #%d).", id, j);
        cprint(buf);
    }

    snprintf(buf, sizeof buf, "[U%d SND] Done sending.", id);
    cprint(buf);
    bar_signal(&all_sent); // Step 6
    return NULL;
}

/* ── MAIN ── */

int main(int argc, char *argv[]) {
    if (argc > 1) N = atoi(argv[1]);
    if (argc > 2) M = atoi(argv[2]);
    if (N < 1) N = 1;
    if (M < 1) M = 1;

    recv_chan = calloc((size_t)(N + 1), sizeof *recv_chan);
    received  = calloc((size_t)(N + 1), sizeof *received);

    bar_init(&all_ready,    N);
    bar_init(&all_sent,     N);
    bar_init(&all_received, N);

    pthread_t srv;
    pthread_create(&srv, NULL, server_run, NULL);

    pthread_t *usr = malloc((size_t)(N + 1) * sizeof(pthread_t));
    for (int i = 1; i <= N; i++)
        pthread_create(&usr[i], NULL, user_run, (void*)(intptr_t)i);

    bar_wait(&all_sent);
    cprint("[MAIN] All users done sending. Shutting down...");

    // Stop server: set flag and wake it, then join to ensure delivery is complete
    // before closing receiver channels.
    pthread_mutex_lock(&server_mu);
    server_stop = 1;
    pthread_cond_signal(&server_cond);
    pthread_mutex_unlock(&server_mu);
    pthread_join(srv, NULL);

    // Stop receivers.
    for (int i = 1; i <= N; i++) {
        pthread_mutex_lock(&recv_chan[i]->mu);
        recv_chan[i]->finish = 1;
        pthread_cond_signal(&recv_chan[i]->cond_rcv);
        pthread_mutex_unlock(&recv_chan[i]->mu);
    }
    bar_wait(&all_received);

    for (int i = 1; i <= N; i++)
        pthread_join(usr[i], NULL);

    printf("\n=== SUMMARY ===\n");
    printf("Users             : %d\n", N);
    printf("Messages per user : %d\n", M);
    printf("Total sent        : %d\n", N * M);
    printf("Total delivered   : %d\n", delivered);
    printf("\n");
    for (int i = 1; i <= N; i++)
        printf("  U%d  received: %d\n", i, received[i]);

    return 0;
}
