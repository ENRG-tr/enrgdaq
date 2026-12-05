#define _POSIX_C_SOURCE 199309L
#define _DEFAULT_SOURCE

#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <inttypes.h>
#include <limits.h>
#include "CAENDigitizer.h"
#include "digitizer_lib.h"
#include "queue.h"

static int g_running = 0;
static int g_is_debug_verbosity = 0;

// Baseline value for each channel (set from config target baseline)
static int16_t g_baseline = 1023;

const int TTT_PERIOD_NS = 8; // 1 / 125 MHz

const int64_t TTT_FULL_RANGE_TICKS = (1LL << 31);
const int64_t TTT_ROLLOVER_NS = TTT_FULL_RANGE_TICKS * TTT_PERIOD_NS; // ~17.18s
const uint32_t TTT_31_BIT_MASK = 0x7FFFFFFF;

EventDataCopy_t g_event_pool[EVENT_POOL_SIZE];

ThreadSafeQueue_t g_free_pool_queue;
ThreadSafeQueue_t g_work_queue;

void check_dgtz_error(CAEN_DGTZ_ErrorCode ret, const char *func_name)
{
    if (ret == CAEN_DGTZ_Success)
        return;
    fprintf(stderr, "Error in %s: %d", func_name, ret);
    fflush(stderr);
    exit(1);
}

uint64_t get_pc_unix_ms_timestamp()
{
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (uint64_t)(tv.tv_sec) * 1000 + (uint64_t)(tv.tv_usec) / 1000;
}

long filter_channel_waveforms(FilterWaveformsArgs_t args)
{
    size_t sample_count = 0;
    uint16_t baselines[CHANNEL_COUNT] = {0};
    int event_peak = 0;

    // Pass 1: per-channel baseline, event peak and raw stats over all samples.
    for (int ch = 0; ch < CHANNEL_COUNT; ch++)
    {
        uint32_t ch_size = args.event_copy->ChSize[ch];
        uint64_t value_lsb_sum = 0;
        uint32_t nbase;

        if (ch_size == 0)
            continue;
        nbase = ch_size / 10;
        if (nbase == 0)
            nbase = ch_size;
        for (uint32_t i = 0; i < nbase; i++)
            value_lsb_sum += args.event_copy->Waveforms[ch][i];
        baselines[ch] = (uint16_t)(value_lsb_sum / nbase);

        // Track total raw samples
        args.stats->total_samples_raw += ch_size;

        for (uint32_t i = 0; i < ch_size; i++)
        {
            uint16_t sample_value = args.event_copy->Waveforms[ch][i];

            // Raw mV without baseline subtraction
            int16_t raw_mV = (sample_value * 1000) / 1024;
            args.stats->sum_raw_value_mv += raw_mV;
            if (raw_mV < args.stats->min_raw_value_mv)
                args.stats->min_raw_value_mv = raw_mV;
            if (raw_mV > args.stats->max_raw_value_mv)
                args.stats->max_raw_value_mv = raw_mV;

            // Peak deviation from baseline over the whole event
            int16_t value_mv = (((int16_t)(sample_value - baselines[ch])) * 1000) / 1024;
            int deviation = abs(value_mv);
            if (deviation > event_peak)
                event_peak = deviation;
        }
    }

    // Event-level peak cut: drop the whole event before sample filtering.
    if (event_peak < args.event_filter_out_peak_threshold)
    {
        args.stats->events_filtered_out++;
        return -1;
    }

    // Pass 2: sample-level filtering on passing events only.
    for (int ch = 0; ch < CHANNEL_COUNT; ch++)
    {
        uint16_t pre_trigger_baseline = baselines[ch];

        for (int i = 0; i < args.event_copy->ChSize[ch]; i++)
        {
            uint16_t sample_value = args.event_copy->Waveforms[ch][i];

            // Calculate value_mv: (sample_value - baseline) * 1000 / 1024
            int16_t value_mv = (((int16_t)(sample_value - pre_trigger_baseline)) * 1000) / 1024;

            // Symmetric filtering: keep samples that deviate more than filter_threshold_mv from baseline
            // filter_threshold is now in mV
            if (abs(value_mv) < args.filter_threshold)
            {
                args.stats->samples_filtered_out++;
                continue;
            }

            // Update value statistics
            args.stats->sum_value_mv += value_mv;
            args.stats->sum_value_mv_squared += (long)value_mv * value_mv;
            if (value_mv < args.stats->min_value_mv)
                args.stats->min_value_mv = value_mv;
            if (value_mv > args.stats->max_value_mv)
                args.stats->max_value_mv = value_mv;

            if (args.out_buffer->len + sample_count >= args.out_buffer_max_samples)
            {
                fprintf(stderr, "Buffer overflow at filter_channel_waveforms for channel %d!\n", ch);
                fflush(stderr);
                return sample_count;
            }
            uint32_t buf_index = args.out_buffer->len + sample_count;

            // Header
            args.out_buffer->real_ns_timestamp[buf_index] = args.real_ns_timestamp_without_sample + i; // i = 1 ns
            args.out_buffer->event_counter[buf_index] = args.event_copy->event_info.EventCounter;

            args.out_buffer->channel[buf_index] = (uint8_t)ch;
            args.out_buffer->sample_index[buf_index] = (uint32_t)i;
            args.out_buffer->value_adc[buf_index] = sample_value;
            args.out_buffer->value_mv[buf_index] = value_mv;

            sample_count++;
        }
    }

    return sample_count;
}

// Updated processing thread
void *processing_thread_func(void *arg)
{
    RunAcquisitionArgs_t *args = (RunAcquisitionArgs_t *)arg;

    WaveformSamples_t acq_buffer = {
        //.pc_unix_ms_timestamp = malloc(ACQ_BUFFER_SIZE * sizeof(uint64_t)),
        .real_ns_timestamp = malloc(ACQ_BUFFER_SIZE * sizeof(uint64_t)),
        .event_counter = malloc(ACQ_BUFFER_SIZE * sizeof(uint32_t)),
        //.trigger_time_tag = malloc(ACQ_BUFFER_SIZE * sizeof(uint32_t)),
        .channel = malloc(ACQ_BUFFER_SIZE * sizeof(uint8_t)),
        .sample_index = malloc(ACQ_BUFFER_SIZE * sizeof(uint32_t)),
        .value_adc = malloc(ACQ_BUFFER_SIZE * sizeof(uint16_t)),
        .value_mv = malloc(ACQ_BUFFER_SIZE * sizeof(int16_t)),
        .len = 0};

    // Initialize stats with proper extreme values for min/max
    AcquisitionStats_t stats = {0};
    stats.min_value_mv = INT16_MAX;
    stats.max_value_mv = INT16_MIN;
    stats.min_raw_value_mv = INT16_MAX;
    stats.max_raw_value_mv = INT16_MIN;

    time_t last_log_time = time(NULL);
    time_t last_send_time = time(NULL);  // Track last buffer send time

    if (g_is_debug_verbosity)
        fprintf(stdout, "Consumer thread started.\n");

    uint64_t acq_start_time = get_pc_unix_ms_timestamp();
    uint32_t last_ttt_value = -1;
    uint64_t rollover_offset_ns = 0;

    struct timespec process_start, process_end;

    while (1)
    {
        EventDataCopy_t *item = queue_pop_ptr(&g_work_queue);
        if (item == NULL) // Shutdown
            break;

        // Start timing for processing
        clock_gettime(CLOCK_MONOTONIC, &process_start);

        stats.raw_events++;

        // Track queue depth (current work queue size)
        stats.queue_depth = g_work_queue.count;

        uint32_t total_ch_size = 0;
        for (int ch = 0; ch < CHANNEL_COUNT; ch++)
            total_ch_size += item->ChSize[ch];

        // Check if buffer is full or last send was more than ACQ_BUFFER_TIMEOUT_SEC seconds ago
        time_t current_time = time(NULL);
        if (acq_buffer.len + total_ch_size > ACQ_BUFFER_SIZE ||
            (acq_buffer.len > 0 && current_time - last_send_time >= ACQ_BUFFER_TIMEOUT_SEC))
        {
            if (g_is_debug_verbosity)
            {
                if (acq_buffer.len + total_ch_size > ACQ_BUFFER_SIZE)
                    fprintf(stdout, "Consumer buffer full with %u items.\n", acq_buffer.len);
                else
                    fprintf(stdout, "Consumer buffer timeout with %u items.\n", acq_buffer.len);
            }
            args->waveform_callback(&acq_buffer);
            acq_buffer.len = 0;
            last_send_time = current_time;
            stats.buffer_flush_count++;
        }

        uint32_t correct_ttt_value = item->event_info.TriggerTimeTag & TTT_31_BIT_MASK;

        if (last_ttt_value == -1)
            last_ttt_value = correct_ttt_value;

        int64_t pc_unix_ms_timestamp = get_pc_unix_ms_timestamp();

        if (correct_ttt_value < last_ttt_value)
            rollover_offset_ns += TTT_ROLLOVER_NS;

        last_ttt_value = correct_ttt_value;

        int64_t real_ns_timestamp_without_sample = (int64_t)correct_ttt_value * TTT_PERIOD_NS + rollover_offset_ns;

        long filter_result = filter_channel_waveforms(
            (FilterWaveformsArgs_t){item, args->filter_threshold, args->event_filter_out_peak_threshold, args->channel_dc_offsets, &acq_buffer, ACQ_BUFFER_SIZE, pc_unix_ms_timestamp, real_ns_timestamp_without_sample, &stats});

        if (filter_result >= 0)
        {
            stats.acq_events++;
            stats.acq_samples += (size_t)filter_result;
            acq_buffer.len += (size_t)filter_result;
        }

        queue_push_ptr(&g_free_pool_queue, item);

        // End timing and accumulate processing time
        clock_gettime(CLOCK_MONOTONIC, &process_end);
        long elapsed_us = (process_end.tv_sec - process_start.tv_sec) * 1000000 +
                          (process_end.tv_nsec - process_start.tv_nsec) / 1000;
        stats.processing_time_us += elapsed_us;

        if (time(NULL) - last_log_time >= 1)
        {
            args->stats_callback(&stats);
            // Reset stats 
            stats = (const AcquisitionStats_t){0};
            stats.min_value_mv = INT16_MAX;
            stats.max_value_mv = INT16_MIN;
            stats.min_raw_value_mv = INT16_MAX;
            stats.max_raw_value_mv = INT16_MIN;
            last_log_time = time(NULL);
        }
    }

    fprintf(stdout, "Consumer thread shutting down.\n");
    free(acq_buffer.channel);
    free(acq_buffer.sample_index);
    free(acq_buffer.value_adc);
    free(acq_buffer.value_mv);
    // free(acq_buffer.pc_unix_ms_timestamp);
    free(acq_buffer.event_counter);
    // free(acq_buffer.trigger_time_tag);
    return NULL;
}

void run_acquisition(RunAcquisitionArgs_t *args)
{
    g_is_debug_verbosity = args->is_debug_verbosity;

    char *buffer = NULL;
    uint32_t buffer_size;
    CAEN_DGTZ_ErrorCode ret;
    CAEN_DGTZ_UINT16_EVENT_t *event16 = NULL;

    queue_init(&g_free_pool_queue);
    queue_init(&g_work_queue);

    for (int i = 0; i < EVENT_POOL_SIZE; i++)
    {
        queue_push_ptr(&g_free_pool_queue, &g_event_pool[i]);
    }
    if (args->is_debug_verbosity)
        fprintf(stdout, "Producer: Pre-allocated %d event buffers.\n", EVENT_POOL_SIZE);

    pthread_t consumer_thread;
    if (pthread_create(&consumer_thread, NULL, processing_thread_func, args) != 0)
    {
        fprintf(stderr, "Failed to create consumer thread.\n");
        fflush(stderr);
        exit(1);
    }

    ret = CAEN_DGTZ_AllocateEvent(args->handle, (void **)&event16);
    check_dgtz_error(ret, "CAEN_DGTZ_AllocateEvent");
    ret = CAEN_DGTZ_MallocReadoutBuffer(args->handle, &buffer, &buffer_size);
    check_dgtz_error(ret, "CAEN_DGTZ_MallocReadoutBuffer");

    // Get DC offsets
    int channel_dc_offsets[CHANNEL_COUNT];
    for (int ch = 0; ch < CHANNEL_COUNT; ch++)
    {
        uint32_t dc_offset = 0;
        CAEN_DGTZ_GetChannelDCOffset(args->handle, (uint32_t)ch, &dc_offset);
        channel_dc_offsets[ch] = (int)dc_offset;
        fflush(stdout);
    }
    args->channel_dc_offsets = channel_dc_offsets;

    // Set baseline from config for value_mv calculation
    g_baseline = (int16_t)args->calibration_target_baseline;

    g_running = 1;
    ret = CAEN_DGTZ_SWStartAcquisition(args->handle);
    check_dgtz_error(ret, "CAEN_DGTZ_SWStartAcquisition");

    if (args->is_debug_verbosity)
        fprintf(stdout, "Producer thread (acquisition) started.\n");

    while (g_running)
    {
        uint32_t read_buffer_size = 0;
        ret = CAEN_DGTZ_ReadData(args->handle, CAEN_DGTZ_SLAVE_TERMINATED_READOUT_MBLT, buffer, &read_buffer_size);
        if (ret != CAEN_DGTZ_Success)
        {
            check_dgtz_error(ret, "CAEN_DGTZ_ReadData");
            continue;
        }

        if (read_buffer_size == 0)
        {
            usleep(100);
            continue;
        }

        uint32_t num_events;
        ret = CAEN_DGTZ_GetNumEvents(args->handle, buffer, read_buffer_size, &num_events);
        check_dgtz_error(ret, "CAEN_DGTZ_GetNumEvents");

        for (int i = 0; i < num_events; i++)
        {
            CAEN_DGTZ_EventInfo_t event_info;
            char *event_ptr = NULL;
            ret = CAEN_DGTZ_GetEventInfo(args->handle, buffer, read_buffer_size, i, &event_info, &event_ptr);
            check_dgtz_error(ret, "CAEN_DGTZ_GetEventInfo");

            ret = CAEN_DGTZ_DecodeEvent(args->handle, event_ptr, (void **)&event16);
            check_dgtz_error(ret, "CAEN_DGTZ_DecodeEvent");

            EventDataCopy_t *item_copy = queue_pop_ptr(&g_free_pool_queue);
            if (item_copy == NULL)
            {
                fprintf(stderr, "ERROR: Failed to allocate event copy!\n");
                fflush(stderr);
                continue;
            }

            item_copy->is_first_in_block = (i == 0);
            item_copy->event_info = event_info; // Struct copy

            // Copy waveform into the event copy
            for (int ch = 0; ch < CHANNEL_COUNT; ch++)
            {
                uint32_t ch_size = event16->ChSize[ch];
                if (ch_size > MAX_SAMPLES_PER_CHANNEL)
                {
                    fprintf(stderr, "ERROR: MAX_SAMPLES_PER_CHANNEL is too small! %u > %d\n", ch_size, MAX_SAMPLES_PER_CHANNEL);
                    fflush(stderr);
                    ch_size = MAX_SAMPLES_PER_CHANNEL;
                }
                item_copy->ChSize[ch] = ch_size;
                if (ch_size > 0)
                    memcpy(item_copy->Waveforms[ch], event16->DataChannel[ch], ch_size * sizeof(uint16_t));
            }

            queue_push_ptr(&g_work_queue, item_copy);
        }
    }
}

void stop_acquisition()
{
    g_running = 0;
}
