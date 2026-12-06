/* Owns one request parser for a task. The parser itself is the server package's. */
#include "../../server/native/request.h"
#include <stdlib.h>

uint8_t *kable_httpd_request_new(KableValidateHead validate_head) {
    KableRequest *request = malloc(sizeof *request);
    if (request) kable_request_init(request, validate_head);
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
