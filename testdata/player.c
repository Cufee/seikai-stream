//go:build ignore

// Headless libav player for the generated 24 fps clip. Decode through one
// demuxer, seeking it in place. No audio device, display or app services.
#include <stdio.h>
#include <stdlib.h>
#include <libavformat/avformat.h>
#include <libavcodec/avcodec.h>
#include <libavutil/adler32.h>

static void check(int result) {
    if (result < 0) {
        fprintf(stderr, "%s\n", av_err2str(result));
        exit(1);
    }
}

int main(int argc, char **argv) {
    if (argc != 2) return 1;
    setbuf(stdout, NULL);
    AVFormatContext *fmt = NULL;
    check(avformat_open_input(&fmt, argv[1], NULL, NULL));
    check(avformat_find_stream_info(fmt, NULL));
    const AVCodec *decoder = NULL;
    int video = av_find_best_stream(fmt, AVMEDIA_TYPE_VIDEO, -1, -1, &decoder, 0);
    check(video);
    AVStream *track = fmt->streams[video];
    AVCodecContext *codec = avcodec_alloc_context3(decoder);
    check(avcodec_parameters_to_context(codec, track->codecpar));
    codec->thread_count = 1;
    check(avcodec_open2(codec, decoder, NULL));
    AVPacket *packet = av_packet_alloc();
    AVFrame *frame = av_frame_alloc();
    const int short_seeks[] = {0, 55, 16, 43};
    const int far_seeks[] = {0, 265, 92, 181};
    const int *seconds = getenv("PLAYBACK_FAR") ? far_seeks : short_seeks;
    const int counts[] = {getenv("PLAYBACK_MINUTE") ? 60 * 24 : 6 * 24, 1, 1, 24};
    AVRational tick = {1, 24};
    for (int pass = 0; pass < 4; pass++) {
        int target = seconds[pass] * 24;
        if (pass) {
            puts("seek");
            int64_t ts = av_rescale_q(target, tick, track->time_base) + track->start_time;
            check(av_seek_frame(fmt, video, ts, AVSEEK_FLAG_BACKWARD));
            avcodec_flush_buffers(codec);
        }
        for (int i = 0; i < counts[pass];) {
            int result = avcodec_receive_frame(codec, frame);
            if (result == AVERROR(EAGAIN)) {
                check(av_read_frame(fmt, packet));
                if (packet->stream_index == video) check(avcodec_send_packet(codec, packet));
                av_packet_unref(packet);
                continue;
            }
            check(result);
            int64_t pts = av_rescale_q(frame->best_effort_timestamp - track->start_time, track->time_base, tick);
            if (pts < target) continue;
            if (pts != target + i || frame->decode_error_flags) return 2;
            if (frame->format != AV_PIX_FMT_YUV420P) return 3;
            unsigned sum = 1;
            for (int plane = 0; plane < 3; plane++) {
                int scale = plane ? 2 : 1;
                for (int y = 0; y < frame->height / scale; y++)
                    sum = av_adler32_update(sum, frame->data[plane] + y * frame->linesize[plane], frame->width / scale);
            }
            printf("%d %u\n", target + i++, sum);
        }
    }
    av_frame_free(&frame);
    av_packet_free(&packet);
    avcodec_free_context(&codec);
    avformat_close_input(&fmt);
}
