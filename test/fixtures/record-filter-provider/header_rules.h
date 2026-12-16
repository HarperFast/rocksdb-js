#ifndef RECORD_FILTER_PROVIDER_HEADER_RULES_H
#define RECORD_FILTER_PROVIDER_HEADER_RULES_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * The value header these rules read, all big-endian: a float64 version in epoch milliseconds at 0,
 * the tag 0x0E at 8, 24 flag bits at 9, and a float64 expiry at 12 when HEADER_EXPIRATION_FLAG is
 * set. A deletion record carries HEADER_TOMBSTONE_FLAG and ends in 0xC0.
 */
#define HEADER_TAG 0x0E
#define HEADER_EXPIRATION_FLAG 0x10u
#define HEADER_TOMBSTONE_FLAG 0x80000u

typedef struct header_rules {
	int expiration;
	double expiration_grace_ms;
	int tombstone;
	double tombstone_retention_ms;
	uint32_t exclude_flags;
} header_rules;

int header_rules_decide(const header_rules* rules, const uint8_t* value, size_t value_len, double cutoff_ms);

#ifdef __cplusplus
}
#endif

#endif
