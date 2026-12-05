#define _POSIX_C_SOURCE 200809L
#include <inttypes.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include "CAENDigitizer.h"
#include "raw_recorder.h"

#define RAW_ADC_MAX_VALUE ((1u << 10) - 1u)
#define RAW_EVENT_COUNTER_MASK ((1u << 24) - 1u)
#define RAW_TTT_BITS 31u
#define RAW_TTT_MASK ((1u << RAW_TTT_BITS) - 1u)
#define RAW_TTT_PERIOD_NS 8u
#define RAW_TTT_FULL_RANGE_NS ((UINT64_C(1) << RAW_TTT_BITS) * RAW_TTT_PERIOD_NS)
#define RAW_MAX_SAMPLES_PER_CHANNEL 131072u
#define RAW_BATCH_MAX_EVENTS 32u
#define RAW_BATCH_MAX_SAMPLES (RAW_CHANNEL_COUNT * RAW_MAX_SAMPLES_PER_CHANNEL)
#define RAW_MASK_LIMIT ((1u << RAW_CHANNEL_COUNT) - 1u)
#define RAW_COUNTER_HALF (RAW_EVENT_COUNTER_MASK / 2u)
#define RAW_READ_POLL_NS 100000L
#define RAW_BATCH_MAX_AGE_NS UINT64_C(100000000) /* 100 ms */

enum
{
    RAW_ACQUISITION_OK = 0,
    RAW_ACQUISITION_ERROR_ARGUMENTS = 1,
    RAW_ACQUISITION_ERROR_ALLOCATION = 3,
    RAW_ACQUISITION_ERROR_HARDWARE = 4,
    RAW_ACQUISITION_ERROR_DATA = 5,
    RAW_ACQUISITION_ERROR_CALLBACK = 6,
    RAW_ACQUISITION_ERROR_INTERNAL = 7
};

typedef struct { uint32_t n[RAW_CHANNEL_COUNT]; uint64_t total; uint32_t records; } EventLayout_t;
typedef struct {
    bool have_tag, have_counter, clip_logged;
    uint32_t last_tag, last_counter;
    uint64_t wrap_ns;
} Track_t;

static atomic_int g_stop_requested = 0;

void prepare_raw_acquisition(void) { atomic_store(&g_stop_requested, 0); }
void stop_raw_acquisition(void) { atomic_store(&g_stop_requested, 1); }
static bool stopped(void) { return atomic_load(&g_stop_requested) != 0; }

static uint64_t now_ns(clockid_t id) {
    struct timespec ts;
    return clock_gettime(id, &ts) == 0
        ? (uint64_t)ts.tv_sec * UINT64_C(1000000000) + (uint64_t)ts.tv_nsec : 0;
}

static void log_err(const char *what, CAEN_DGTZ_ErrorCode code) {
    fprintf(stderr, "raw acquisition: %s failed (%d)\n", what, (int)code);
}

/* Full words stay in the header; masks are only for arithmetic. */
static void update_counter(uint32_t word, Track_t *t, RawAcquisitionStats_t *s) {
    uint32_t cur = word & RAW_EVENT_COUNTER_MASK;
    if (!t->have_counter) { t->have_counter = true; t->last_counter = cur; return; }
    uint32_t delta = (cur - t->last_counter) & RAW_EVENT_COUNTER_MASK;
    if (delta > 1u && delta <= RAW_COUNTER_HALF) s->events_lost_by_counter += delta - 1u;
    t->last_counter = cur;
}

/* Unwrap the low 31 bits at 8 ns per tick. Sparse data can miss wraps;
 * the full hardware word is preserved for later correction. */
static uint64_t update_ttt(uint32_t word, Track_t *t) {
    uint32_t tag = word & RAW_TTT_MASK;
    if (t->have_tag && tag < t->last_tag) t->wrap_ns += RAW_TTT_FULL_RANGE_NS;
    t->have_tag = true; t->last_tag = tag;
    return t->wrap_ns + (uint64_t)tag * RAW_TTT_PERIOD_NS;
}

/* Count everything first, then validate completely; nothing is copied yet. */
static int check_layout(const CAEN_DGTZ_UINT16_EVENT_t *evt, uint32_t mask,
                        EventLayout_t *l, const char **why) {
    memset(l, 0, sizeof(*l)); *why = NULL;
    for (uint32_t ch = 0; ch < RAW_CHANNEL_COUNT; ch++) {
        l->n[ch] = evt->ChSize[ch];
        l->total += l->n[ch];
        l->records += l->n[ch] > 0u;
    }
    if ((mask & ~RAW_MASK_LIMIT) != 0u)
        *why = "channel mask has bits outside the 8-channel model";
    else if (l->records == 0u)
        *why = "event contains no channel samples";
    else if (l->total > RAW_BATCH_MAX_SAMPLES)
        *why = "event sample count exceeds one raw batch capacity";
    else for (uint32_t ch = 0; ch < RAW_CHANNEL_COUNT; ch++) {
        uint32_t n = l->n[ch];
        bool in_mask = (mask & (1u << ch)) != 0u;
        if (n > RAW_MAX_SAMPLES_PER_CHANNEL) {
            *why = "channel sample count exceeds RAW_MAX_SAMPLES_PER_CHANNEL"; break;
        }
        if (n > 0u && (!in_mask || evt->DataChannel[ch] == NULL)) {
            *why = "sample data without matching mask bit or waveform pointer"; break;
        }
        if (n == 0u && in_mask) {
            *why = "channel mask bit set for a zero-sample channel"; break;
        }
    }
    return *why == NULL ? RAW_ACQUISITION_OK : RAW_ACQUISITION_ERROR_DATA;
}

/* 10-bit range check and one clip count per channel record touching a rail. */
static int check_samples(const CAEN_DGTZ_UINT16_EVENT_t *evt, const EventLayout_t *l,
                         uint32_t *at_limit, uint32_t *bad_ch, uint32_t *bad_i) {
    *at_limit = 0;
    for (uint32_t ch = 0; ch < RAW_CHANNEL_COUNT; ch++) {
        bool clipped = false;
        for (uint32_t i = 0; i < l->n[ch]; i++) {
            uint16_t v = evt->DataChannel[ch][i];
            if (v > RAW_ADC_MAX_VALUE) { *bad_ch = ch; *bad_i = i; return RAW_ACQUISITION_ERROR_DATA; }
            if (v == 0u || v == RAW_ADC_MAX_VALUE) clipped = true;
        }
        *at_limit += clipped;
    }
    return RAW_ACQUISITION_OK;
}

/* Counts are cleared before the callback so a failed callback is not retried. */
static int flush_batch(RawAcquisitionArgs_t *a, RawEventHeader_t *headers,
                       uint16_t *samples, uint32_t *ne, uint32_t *ns,
                       uint64_t *batch_start) {
    if (*ne == 0u) return RAW_ACQUISITION_OK;
    RawWaveformBatch_t batch = {*ne, *ns, headers, samples};
    *ne = *ns = 0; *batch_start = 0;
    int cb = a->waveform_callback(&batch);
    if (cb != 0) {
        fprintf(stderr, "raw acquisition: waveform callback failed (%d)\n", cb);
        return RAW_ACQUISITION_ERROR_CALLBACK;
    }
    return RAW_ACQUISITION_OK;
}

static int maybe_flush_age(RawAcquisitionArgs_t *a, RawEventHeader_t *headers,
                           uint16_t *samples, uint32_t *ne, uint32_t *ns,
                           uint64_t *batch_start) {
    if (*ne == 0u) { *batch_start = 0; return RAW_ACQUISITION_OK; }
    uint64_t now = now_ns(CLOCK_MONOTONIC);
    if (*batch_start == 0) *batch_start = now;
    else if (now - *batch_start >= RAW_BATCH_MAX_AGE_NS)
        return flush_batch(a, headers, samples, ne, ns, batch_start);
    return RAW_ACQUISITION_OK;
}

static int process_event(RawAcquisitionArgs_t *a, const CAEN_DGTZ_EventInfo_t *info,
                         const CAEN_DGTZ_UINT16_EVENT_t *evt, uint64_t pc_ns,
                         Track_t *track, RawEventHeader_t *headers, uint16_t *samples,
                         uint32_t *ne, uint32_t *ns, uint64_t *batch_start) {
    EventLayout_t l;
    const char *why = NULL;
    int rc = check_layout(evt, info->ChannelMask, &l, &why);
    a->stats->samples_read += l.total;
    if (rc != RAW_ACQUISITION_OK) {
        a->stats->events_dropped++; a->stats->samples_dropped += l.total;
        fprintf(stderr, "raw acquisition: rejecting event %" PRIu64 ": %s\n",
                a->stats->events_read, why);
        return rc;
    }

    uint32_t at_limit = 0, bad_ch = 0, bad_i = 0;
    rc = check_samples(evt, &l, &at_limit, &bad_ch, &bad_i);
    if (rc != RAW_ACQUISITION_OK) {
        a->stats->events_dropped++; a->stats->samples_dropped += l.total;
        fprintf(stderr, "raw acquisition: rejecting event %" PRIu64
                ": sample %u on channel %u exceeds 10-bit ADC range\n",
                a->stats->events_read, bad_i, bad_ch);
        return rc;
    }
    a->stats->channel_records_at_adc_limit += at_limit;
    if (at_limit > 0u && !track->clip_logged) {
        track->clip_logged = true;
        fprintf(stderr, "raw acquisition: 10-bit ADC rail detected\n");
    }

    uint32_t total = (uint32_t)l.total;
    if (*ne >= RAW_BATCH_MAX_EVENTS || *ns > RAW_BATCH_MAX_SAMPLES - total) {
        rc = flush_batch(a, headers, samples, ne, ns, batch_start);
        if (rc != RAW_ACQUISITION_OK) return rc;
    }
    if (*ne >= RAW_BATCH_MAX_EVENTS || *ns > RAW_BATCH_MAX_SAMPLES - total)
        return RAW_ACQUISITION_ERROR_INTERNAL;

    RawEventHeader_t *h = &headers[*ne];
    h->event_counter = info->EventCounter;
    h->trigger_time_tag = info->TriggerTimeTag;
    h->trigger_time_ns = update_ttt(info->TriggerTimeTag, track);
    h->pc_time_ns = pc_ns;
    h->board_id = info->BoardId;
    h->pattern = info->Pattern;
    h->channel_mask = info->ChannelMask;
    uint32_t out = *ns;
    for (uint32_t ch = 0; ch < RAW_CHANNEL_COUNT; ch++) {
        h->channel_n_samples[ch] = l.n[ch];
        if (l.n[ch] > 0u) {
            memcpy(&samples[out], evt->DataChannel[ch], (size_t)l.n[ch] * sizeof(uint16_t));
            out += l.n[ch];
        }
    }
    *ns = out;
    if (*ne == 0u) *batch_start = now_ns(CLOCK_MONOTONIC);
    (*ne)++;
    return RAW_ACQUISITION_OK;
}

static int process_block(RawAcquisitionArgs_t *a, char *buffer, uint32_t size,
                         uint64_t pc_ns, Track_t *track, RawEventHeader_t *headers,
                         uint16_t *samples, uint32_t *ne, uint32_t *ns,
                         uint64_t *batch_start, void **event_allocation) {
    uint32_t count = 0;
    CAEN_DGTZ_ErrorCode ret = CAEN_DGTZ_GetNumEvents(a->handle, buffer, size, &count);
    if (ret != CAEN_DGTZ_Success) {
        log_err("CAEN_DGTZ_GetNumEvents", ret); a->stats->readout_errors++;
        return RAW_ACQUISITION_ERROR_HARDWARE;
    }
    for (uint32_t i = 0; i < count; i++) {
        CAEN_DGTZ_EventInfo_t info;
        char *event_ptr = NULL;
        ret = CAEN_DGTZ_GetEventInfo(a->handle, buffer, size, (int32_t)i, &info, &event_ptr);
        if (ret != CAEN_DGTZ_Success) {
            log_err("CAEN_DGTZ_GetEventInfo", ret); a->stats->readout_errors++;
            return RAW_ACQUISITION_ERROR_HARDWARE;
        }
        update_counter(info.EventCounter, track, a->stats); /* before any drop */
        a->stats->events_read++;
        void *decoded = *event_allocation;
        ret = CAEN_DGTZ_DecodeEvent(a->handle, event_ptr, &decoded);
        if (ret != CAEN_DGTZ_Success || decoded == NULL) {
            if (ret != CAEN_DGTZ_Success) log_err("CAEN_DGTZ_DecodeEvent", ret);
            else fprintf(stderr, "raw acquisition: decode returned a null event\n");
            a->stats->readout_errors++;
            return RAW_ACQUISITION_ERROR_HARDWARE;
        }
        *event_allocation = decoded;
        int rc = process_event(a, &info, (const CAEN_DGTZ_UINT16_EVENT_t *)decoded,
                               pc_ns, track, headers, samples, ne, ns, batch_start);
        if (rc != RAW_ACQUISITION_OK) return rc;
    }
    return RAW_ACQUISITION_OK;
}

static int read_one(RawAcquisitionArgs_t *a, char *buffer, uint32_t buffer_size,
                    Track_t *track, RawEventHeader_t *headers, uint16_t *samples,
                    uint32_t *ne, uint32_t *ns, uint64_t *batch_start,
                    void **event_allocation, bool *empty) {
    uint32_t size = 0;
    CAEN_DGTZ_ErrorCode ret = CAEN_DGTZ_ReadData(
        a->handle, CAEN_DGTZ_SLAVE_TERMINATED_READOUT_MBLT, buffer, &size);
    uint64_t pc_ns = now_ns(CLOCK_REALTIME);
    *empty = false;
    if (ret != CAEN_DGTZ_Success) {
        log_err("CAEN_DGTZ_ReadData", ret); a->stats->readout_errors++;
        return RAW_ACQUISITION_ERROR_HARDWARE;
    }
    if (size == 0u) { *empty = true; return RAW_ACQUISITION_OK; }
    if (size > buffer_size) {
        fprintf(stderr, "raw acquisition: read size %u exceeds buffer %u\n", size, buffer_size);
        a->stats->readout_errors++;
        return RAW_ACQUISITION_ERROR_DATA;
    }
    return process_block(a, buffer, size, pc_ns, track, headers, samples, ne, ns,
                         batch_start, event_allocation);
}

int run_raw_acquisition(RawAcquisitionArgs_t *args) {
    if (args == NULL || args->waveform_callback == NULL || args->stats == NULL ||
        args->handle < 0)
        return RAW_ACQUISITION_ERROR_ARGUMENTS;
    memset(args->stats, 0, sizeof(*args->stats));
    if (stopped()) return RAW_ACQUISITION_OK;

    RawEventHeader_t *headers = calloc(RAW_BATCH_MAX_EVENTS, sizeof(*headers));
    uint16_t *samples = malloc((size_t)RAW_BATCH_MAX_SAMPLES * sizeof(*samples));
    if (headers == NULL || samples == NULL) {
        free(headers); free(samples);
        return RAW_ACQUISITION_ERROR_ALLOCATION;
    }

    Track_t track = {0};
    uint32_t ne = 0, ns = 0;
    uint64_t batch_start = 0;
    char *buffer = NULL;
    uint32_t buffer_size = 0;
    void *event_allocation = NULL;
    bool started = false, sw_stopped = false;
    int result = RAW_ACQUISITION_OK;
    CAEN_DGTZ_ErrorCode ret = CAEN_DGTZ_AllocateEvent(args->handle, &event_allocation);
    if (ret != CAEN_DGTZ_Success) {
        log_err("CAEN_DGTZ_AllocateEvent", ret); args->stats->readout_errors++;
        result = RAW_ACQUISITION_ERROR_HARDWARE; goto cleanup;
    }
    ret = CAEN_DGTZ_MallocReadoutBuffer(args->handle, &buffer, &buffer_size);
    if (ret != CAEN_DGTZ_Success) {
        log_err("CAEN_DGTZ_MallocReadoutBuffer", ret); args->stats->readout_errors++;
        result = RAW_ACQUISITION_ERROR_HARDWARE; goto cleanup;
    }
    ret = CAEN_DGTZ_SWStartAcquisition(args->handle);
    if (ret != CAEN_DGTZ_Success) {
        log_err("CAEN_DGTZ_SWStartAcquisition", ret); args->stats->readout_errors++;
        result = RAW_ACQUISITION_ERROR_HARDWARE; goto cleanup;
    }
    started = true;

    while (!stopped()) {
        bool empty = false;
        result = read_one(args, buffer, buffer_size, &track, headers, samples,
                          &ne, &ns, &batch_start, &event_allocation, &empty);
        if (result != RAW_ACQUISITION_OK) break;
        result = maybe_flush_age(args, headers, samples, &ne, &ns, &batch_start);
        if (result != RAW_ACQUISITION_OK) break;
        if (empty) {
            if (stopped()) break;
            struct timespec delay = {0, RAW_READ_POLL_NS};
            nanosleep(&delay, NULL);
        }
    }

    /* Normal stop: SWStop once, then drain already-completed readout blocks. */
    if (result == RAW_ACQUISITION_OK) {
        ret = CAEN_DGTZ_SWStopAcquisition(args->handle);
        sw_stopped = true;
        if (ret != CAEN_DGTZ_Success) {
            log_err("CAEN_DGTZ_SWStopAcquisition", ret); args->stats->readout_errors++;
            result = RAW_ACQUISITION_ERROR_HARDWARE;
        }
    }
    while (result == RAW_ACQUISITION_OK) {
        bool empty = false;
        result = read_one(args, buffer, buffer_size, &track, headers, samples,
                          &ne, &ns, &batch_start, &event_allocation, &empty);
        if (result != RAW_ACQUISITION_OK || empty) break;
        result = maybe_flush_age(args, headers, samples, &ne, &ns, &batch_start);
    }

cleanup:
    if (started && !sw_stopped) {
        ret = CAEN_DGTZ_SWStopAcquisition(args->handle);
        if (ret != CAEN_DGTZ_Success) {
            log_err("CAEN_DGTZ_SWStopAcquisition", ret); args->stats->readout_errors++;
            if (result == RAW_ACQUISITION_OK) result = RAW_ACQUISITION_ERROR_HARDWARE;
        }
    }
    int flush_result = flush_batch(args, headers, samples, &ne, &ns, &batch_start);
    if (result == RAW_ACQUISITION_OK && flush_result != RAW_ACQUISITION_OK)
        result = flush_result;
    if (buffer != NULL) {
        ret = CAEN_DGTZ_FreeReadoutBuffer(&buffer);
        if (ret != CAEN_DGTZ_Success) {
            log_err("CAEN_DGTZ_FreeReadoutBuffer", ret); args->stats->readout_errors++;
            if (result == RAW_ACQUISITION_OK) result = RAW_ACQUISITION_ERROR_HARDWARE;
        }
    }
    if (event_allocation != NULL) {
        ret = CAEN_DGTZ_FreeEvent(args->handle, &event_allocation);
        if (ret != CAEN_DGTZ_Success) {
            log_err("CAEN_DGTZ_FreeEvent", ret); args->stats->readout_errors++;
            if (result == RAW_ACQUISITION_OK) result = RAW_ACQUISITION_ERROR_HARDWARE;
        }
    }
    free(headers); free(samples);
    return result;
}
