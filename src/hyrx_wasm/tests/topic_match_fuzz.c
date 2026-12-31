#include "exchange.h"
#include <stddef.h>
#include <stdint.h>
#include <string.h>

static uint32_t split_words(const char *text, char words[][2], uint32_t limit) {
    uint32_t count = 0;
    while (*text) {
        while (*text == '.') text++;
        if (!*text) break;
        if (count >= limit) return limit + 1u;
        words[count][0] = *text++;
        words[count][1] = 0;
        count++;
        while (*text && *text != '.') text++;
    }
    return count;
}

static int reference_match(
    char key[][2], uint32_t key_count,
    char pattern[][2], uint32_t pattern_count,
    uint32_t ki, uint32_t pi
) {
    if (pi == pattern_count) return ki == key_count;
    if (pattern[pi][0] == '#') {
        if (reference_match(key, key_count, pattern, pattern_count, ki, pi + 1u)) return 1;
        return ki < key_count &&
            reference_match(key, key_count, pattern, pattern_count, ki + 1u, pi);
    }
    return ki < key_count &&
        (pattern[pi][0] == '*' || pattern[pi][0] == key[ki][0]) &&
        reference_match(key, key_count, pattern, pattern_count, ki + 1u, pi + 1u);
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    static const char key_alphabet[] = {'a', 'b', 'c'};
    static const char pattern_alphabet[] = {'a', 'b', 'c', '*', '#'};
    char key[32] = {0};
    char pattern[32] = {0};
    uint32_t key_count = size ? data[0] % 9u : 0u;
    uint32_t pattern_count = size > 1 ? data[1] % 9u : 0u;
    size_t cursor = 2;

    for (uint32_t i = 0; i < key_count; i++) {
        if (i) strncat(key, ".", sizeof(key) - strlen(key) - 1u);
        char token[2] = {key_alphabet[cursor < size ? data[cursor++] % 3u : 0u], 0};
        strncat(key, token, sizeof(key) - strlen(key) - 1u);
    }
    for (uint32_t i = 0; i < pattern_count; i++) {
        if (i) strncat(pattern, ".", sizeof(pattern) - strlen(pattern) - 1u);
        char token[2] = {pattern_alphabet[cursor < size ? data[cursor++] % 5u : 0u], 0};
        strncat(pattern, token, sizeof(pattern) - strlen(pattern) - 1u);
    }

    char key_words[8][2] = {{0}};
    char pattern_words[8][2] = {{0}};
    uint32_t key_len = split_words(key, key_words, 8);
    uint32_t pattern_len = split_words(pattern, pattern_words, 8);
    if (key_len > 8u || pattern_len > 8u) __builtin_trap();

    int actual = hyrx_topic_match(key, pattern);
    int expected = reference_match(
        key_words, key_len, pattern_words, pattern_len, 0, 0
    );
    if (actual != expected) __builtin_trap();
    return 0;
}
