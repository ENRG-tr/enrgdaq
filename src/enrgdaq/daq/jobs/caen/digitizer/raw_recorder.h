#ifndef RAW_RECORDER_H
#define RAW_RECORDER_H

#include <stdint.h>

/* Keep this layout in sync with digitizer_raw.py. */
#define RAW_CHANNEL_COUNT 8u

typedef struct
{
    uint32_t event_counter;
    uint32_t trigger_time_tag;
    uint64_t trigger_time_ns;
    uint64_t pc_time_ns;
    uint32_t board_id;
    uint32_t pattern;
    uint32_t channel_mask;
    uint32_t channel_n_samples[RAW_CHANNEL_COUNT];
} RawEventHeader_t;

/* Samples are ordered by event, then channel. Buffers are valid only during the callback. */
typedef struct
{
    uint32_t event_count;
    uint32_t sample_count;
    const RawEventHeader_t *events;
    const uint16_t *samples;
} RawWaveformBatch_t;

/* Return 0 to continue, or nonzero to stop on error. */
typedef int (*raw_waveform_callback_t)(const RawWaveformBatch_t *batch);

typedef struct
{
    uint64_t events_read;
    uint64_t events_lost_by_counter;
    uint64_t events_dropped;
    uint64_t samples_read;
    uint64_t samples_dropped;
    uint64_t channel_records_at_adc_limit;
    uint64_t readout_errors;
} RawAcquisitionStats_t;

typedef struct
{
    int handle;
    raw_waveform_callback_t waveform_callback;
    RawAcquisitionStats_t *stats;
} RawAcquisitionArgs_t;

/* Reset the stop latch before entering the next run. */
void prepare_raw_acquisition(void);
/* Return 0 on normal stop, nonzero on error. */
int run_raw_acquisition(RawAcquisitionArgs_t *args);
/* Request a stop without calling the hardware. */
void stop_raw_acquisition(void);

#endif /* RAW_RECORDER_H */
