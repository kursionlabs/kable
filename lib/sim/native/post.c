/* The only native code of the simulator: the queue that other threads post work to, and the
   wait a turning thread blocks in when only such a thread can make progress. The items are
   opaque; what they mean and when they run is Kursal's business. */
#include <stdint.h>
#include <stdlib.h>
#include <pthread.h>

typedef struct Item { uint8_t *value; struct Item *next; } Item;

typedef struct {
    pthread_mutex_t lock;
    pthread_cond_t posted;
    Item *head, *tail;
    int held; /* external event sources that can still post */
} Post;

uint8_t *kable_post_open(void) {
    Post *post = calloc(1, sizeof *post);
    if (!post) abort();
    pthread_mutex_init(&post->lock, NULL);
    pthread_cond_init(&post->posted, NULL);
    return (uint8_t *)post;
}

void kable_post_close(uint8_t *raw) {
    Post *post = (Post *)raw;
    pthread_mutex_destroy(&post->lock);
    pthread_cond_destroy(&post->posted);
    free(post);
}

void kable_post_push(uint8_t *raw, uint8_t *value) {
    Post *post = (Post *)raw;
    Item *item = calloc(1, sizeof *item);
    if (!item) abort();
    item->value = value;
    pthread_mutex_lock(&post->lock);
    if (post->tail) post->tail->next = item; else post->head = item;
    post->tail = item;
    pthread_cond_signal(&post->posted);
    pthread_mutex_unlock(&post->lock);
}

/* The oldest item, or NULL when none waits. */
uint8_t *kable_post_pop(uint8_t *raw) {
    Post *post = (Post *)raw;
    pthread_mutex_lock(&post->lock);
    Item *item = post->head;
    if (item && !(post->head = item->next)) post->tail = NULL;
    pthread_mutex_unlock(&post->lock);
    uint8_t *value = item ? item->value : NULL;
    free(item);
    return value;
}

uint8_t kable_post_pending(uint8_t *raw) {
    Post *post = (Post *)raw;
    pthread_mutex_lock(&post->lock);
    uint8_t pending = post->head != NULL;
    pthread_mutex_unlock(&post->lock);
    return pending;
}

/* Calls nest; only the thread that turns the world holds. */
int32_t kable_post_hold(uint8_t *raw, int32_t delta) {
    Post *post = (Post *)raw;
    pthread_mutex_lock(&post->lock);
    post->held += delta;
    int32_t held = post->held;
    pthread_mutex_unlock(&post->lock);
    return held;
}

/* Blocks while nothing is queued and something is held. */
void kable_post_wait(uint8_t *raw) {
    Post *post = (Post *)raw;
    pthread_mutex_lock(&post->lock);
    while (!post->head && post->held > 0) pthread_cond_wait(&post->posted, &post->lock);
    pthread_mutex_unlock(&post->lock);
}
