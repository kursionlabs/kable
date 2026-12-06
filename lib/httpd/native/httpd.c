/* Owns one request parser for a task. The parser itself is the server package's. */
#include "../../server/native/request.h"
#include <stdlib.h>

enum { MAX_STREAM = 1 << 30 };

uint8_t *kable_httpd_request_new(KableValidateHead validate_head) {
    KableRequest *request = malloc(sizeof *request);
    if (request) {
        kable_request_init(request, validate_head);
        /* The handler sets the real limit: `body` takes one, and `chunk` streams past it. */
        request->max_body = MAX_STREAM;
    }
    return (uint8_t *)request;
}

void kable_httpd_request_free(uint8_t *raw) {
    kable_release_request((KableRequest *)raw);
    free(raw);
}

/* Lends the collected body until the request is freed. */
const uint8_t *kable_httpd_body(uint8_t *raw, size_t *length) {
    KableRequest *request = (KableRequest *)raw;
    *length = request->body.len;
    return request->body.data;
}

/* Bounds the body the parser will accept; zero bytes are reserved for the head. */
void kable_httpd_set_body_limit(uint8_t *raw, size_t limit) {
    ((KableRequest *)raw)->body_limit = limit;
}

/* Moves the collected body out; the caller owns the bytes. */
uint8_t *kable_httpd_take_body(uint8_t *raw, size_t *length) {
    KableRequest *request = (KableRequest *)raw;
    uint8_t *data = request->body.data;
    *length = request->body.len;
    request->body = (KableRequestBytes){0};
    return data;
}

/* The declared Content-Length, or all ones when the body is chunked or absent. */
uint64_t kable_httpd_content_length(uint8_t *raw) {
    return ((KableRequest *)raw)->content_length;
}

/* Frees bytes `kable_httpd_take_body` handed over. */
void kable_httpd_free_bytes(uint8_t *data) { free(data); }
