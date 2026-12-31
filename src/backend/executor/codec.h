/* Optional v13 lab transport. All grouping happens AFTER reservoir selection.
 * Combine a prefix by the full (context,event) pair. If capacity or a probe
 * limit is hit late, append the unprocessed suffix with unit weights. Keep
 * the raw frame intact. Only use weighted frames saving at least half. */
#ifndef OBS_CODEC_H
#define OBS_CODEC_H
#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>

#define OBS_GROUP_ABI UINT32_C(0x40000000)
#define OBS_RAW 0
#define OBS_FAILED 1
#define OBS_GROUPED 2
#define OBS_MAX_GROUPS 256
#define OBS_MAX_RETAINED 8192
#define OBS_MAX_ROWS (OBS_MAX_RETAINED / 2)
#define OBS_CONTEXT_MASK UINT32_C(0xffff)

typedef struct ObsPair
{
	uint32_t	context;
	uint32_t	event;
} ObsPair;

static inline uint32_t
obs_weight(uint32_t encoded)
{
	return (encoded >> 16) + 1U;
}

static inline bool
obs_frame_ok(uint32_t n, uint32_t count, uint32_t status)
{
	if (n > OBS_MAX_RETAINED)
		return false;
	if (status == OBS_RAW)
		return count == n;
	return status == OBS_GROUPED && n >= 16 && count > 0 && count <= n / 2;
}

/*
 * The first skipped input row has not yet been consumed. High bits in a
 * suffix token would be misinterpreted as a weight, so reject such a frame.
 * Keeping all suffix rows is legal, even if a key also occurs in the prefix.
 */
static inline uint32_t
obs_finish_tail(const ObsPair *src, uint32_t n, uint32_t first,
				ObsPair *dst, uint32_t used)
{
	if (used + (n - first) > n / 2)
		return 0;
	for (uint32_t i = first; i < n; i++)
	{
		if (src[i].context > OBS_CONTEXT_MASK)
			return 0;
		dst[used++] = src[i];
	}
	return used;
}

static inline uint32_t
obs_group(const ObsPair *src, uint32_t n, ObsPair *dst)
{
	uint16_t	index[512];
	uint32_t	used = 0;

	if (n < 16 || n > OBS_MAX_RETAINED)
		return 0;
	for (unsigned j = 0; j < 512; j++)
		index[j] = 0;
	for (uint32_t i = 0; i < n; i++)
	{
		uint32_t	context = src[i].context;
		uint32_t	event = src[i].event;
		uint32_t	hash;
		uint32_t	slot;
		unsigned	probe;

		if (context > OBS_CONTEXT_MASK)
			return 0;
		hash = (context * UINT32_C(2654435761)) ^ (event * UINT32_C(2246822519));
		slot = (hash ^ (hash >> 16)) & 511U;
		for (probe = 0; probe < 12; probe++, slot = (slot + 1) & 511U)
		{
			uint16_t	pos = index[slot];

			if (pos == 0)
			{
				if (used == OBS_MAX_GROUPS)
					return obs_finish_tail(src, n, i, dst, used);
				dst[used] = src[i];
				index[slot] = (uint16_t) ++used;
				break;
			}
			if ((dst[pos - 1].context & OBS_CONTEXT_MASK) == context &&
				dst[pos - 1].event == event)
			{
				/* At most 8192 copies. Bits 16..31 hold weight minus one. */
				dst[pos - 1].context += UINT32_C(0x10000);
				break;
			}
		}
		if (probe == 12)
			return obs_finish_tail(src, n, i, dst, used);
	}
	return used <= n / 2 ? used : 0;
}
#endif
