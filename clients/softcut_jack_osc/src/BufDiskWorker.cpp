//
// Created by emb on 11/30/19.
//


//-----------------------
//-- debugging
#include <iostream>
#include <iomanip>
#include <chrono>
//--------------

#include <sndfile.hh>
#include <utility>
#include <vector>
#include <algorithm>

#include "BufDiskWorker.h"

using namespace softcut_jack_osc;

std::unique_ptr<std::thread> BufDiskWorker::worker = nullptr;
std::queue<BufDiskWorker::Job> BufDiskWorker::jobQ;
std::mutex BufDiskWorker::qMut;

std::array<BufDiskWorker::BufDesc, BufDiskWorker::maxBufs> BufDiskWorker::bufs;
int BufDiskWorker::numBufs = 0;
bool BufDiskWorker::shouldQuit = false;
int BufDiskWorker::sampleRate = 48000;


// clamp unsigned int to upper bound, inclusive
static inline void clamp(size_t &x, const size_t a) {
    if (x > a) { x = a; }
}


int BufDiskWorker::registerBuffer(float *data, size_t frames) {
    int n = numBufs++;
    bufs[n].data = data;
    bufs[n].frames = frames;
    return n;
}

void BufDiskWorker::requestJob(BufDiskWorker::Job &job) {
    qMut.lock();
    jobQ.push(job);
    qMut.unlock();
    // FIXME: use condvar to signal worker
}

void BufDiskWorker::requestClear(size_t idx, float start, float dur) {
    BufDiskWorker::Job job{BufDiskWorker::JobType::Clear, {idx, 0}, "", 0, start, dur, 0};
    requestJob(job);
}

void
BufDiskWorker::requestReadMono(size_t idx, std::string path, float startSrc, float startDst, float dur, int chanSrc) {
    BufDiskWorker::Job job{BufDiskWorker::JobType::ReadMono, {idx, 0}, std::move(path), startSrc, startDst, dur,
                           chanSrc};
    requestJob(job);
}

void BufDiskWorker::requestReadStereo(size_t idx0, size_t idx1, std::string path,
				      float startSrc, float startDst, float dur) {
    BufDiskWorker::Job job{BufDiskWorker::JobType::ReadStereo, {idx0, idx1}, std::move(path), startSrc, startDst, dur,
                           0};
    requestJob(job);
}

void BufDiskWorker::requestWriteMono(size_t idx, std::string path, float start, float dur) {
    BufDiskWorker::Job job{BufDiskWorker::JobType::WriteMono, {idx, 0}, std::move(path), start, start, dur, 0};
    requestJob(job);
}

void BufDiskWorker::requestWriteStereo(size_t idx0, size_t idx1, std::string path,
				       float start, float dur) {
    BufDiskWorker::Job job{BufDiskWorker::JobType::WriteStereo, {idx0, idx1}, std::move(path), start, start, dur, 0};
    requestJob(job);
}


void BufDiskWorker::workLoop() {
    while (!shouldQuit) {
        // FIXME: use condvar to wait here instead of sleeping...
        qMut.lock();
        if (!jobQ.empty()) {
            Job job = jobQ.front();
            jobQ.pop();
            qMut.unlock();

            switch (job.type) {
                case JobType::Clear:
                    clearBuffer(bufs[job.bufIdx[0]], job.startDst, job.dur);
                    break;
                case JobType::ReadMono:
                    readBufferMono(job.path, bufs[job.bufIdx[0]], job.startSrc, job.startDst, job.dur, job.chan);
                    break;
                case JobType::ReadStereo:
                    readBufferStereo(job.path, bufs[job.bufIdx[0]], bufs[job.bufIdx[1]], job.startSrc, job.startDst,
                                     job.dur);
                    break;
                case JobType::WriteMono:
                    writeBufferMono(job.path, bufs[job.bufIdx[0]], job.startSrc, job.dur);
                    break;
                case JobType::WriteStereo:
                    writeBufferStereo(job.path, bufs[job.bufIdx[0]], bufs[job.bufIdx[1]], job.startSrc, job.dur);
                    break;
            }
#if 0 // debug, timing
	    auto ms_now = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
	    auto ms_dur = ms_now - ms_start;
	    std::cout << "job finished; elapsed time = " << ms_dur << " ms" << std::endl;
#endif

        } else {
            qMut.unlock();
            std::this_thread::sleep_for(std::chrono::milliseconds(sleepPeriodMs));
        }
    }
}

void BufDiskWorker::init(int sr) {
    sampleRate = sr;
    if (worker == nullptr) {
        worker = std::make_unique<std::thread>(std::thread(BufDiskWorker::workLoop));
        worker->detach();
    }
}

int BufDiskWorker::secToFrame(float seconds) {
    return static_cast<int>(seconds * (float) sampleRate);
}

//------------------------
//---- private buffer routines

// Resample `inLen` float samples from `in` into `out` (up to `outLen` samples)
// using linear interpolation. `ratio` = inSampleRate / outSampleRate.
// Returns the number of samples written to `out`.
static size_t resampleLinear(const float *in, size_t inLen,
                              float *out, size_t outLen, double ratio) {
    size_t written = 0;
    for (size_t i = 0; i < outLen; ++i) {
        double srcPos = (double)i * ratio;
        size_t i0 = (size_t)srcPos;
        if (i0 >= inLen) break;
        double frac = srcPos - (double)i0;
        float s0 = in[i0];
        float s1 = (i0 + 1 < inLen) ? in[i0 + 1] : s0;
        out[i] = (float)(s0 + frac * (s1 - s0));
        ++written;
    }
    return written;
}

void BufDiskWorker::clearBuffer(BufDesc &buf, float start, float dur) {
    size_t frA = secToFrame(start);
    clamp(frA, buf.frames - 1);
    size_t frB;
    if (dur < 0) {
        frB = buf.frames;
    } else {
        frB = frA + secToFrame(dur);
    }
    clamp(frB, buf.frames);
    for (size_t i = frA; i < frB; ++i) {
        buf.data[i] = 0.f;
    }
}

void BufDiskWorker::readBufferMono(const std::string &path, BufDesc &buf,
                                   float startSrc, float startDst, float dur, int chanSrc)
                                   noexcept {
    SndfileHandle file(path);

    if (file.frames() < 1) {
        std::cerr << "readBufferMono(): empty / missing file: " << path << std::endl;
        return;
    }

    int fileSr = file.samplerate();
    size_t bufFrames = buf.frames;
    auto numSrcChan = file.channels();
    chanSrc = std::min(numSrcChan - 1, std::max(0, chanSrc));
    std::cout << "reading soundfile channel " << chanSrc << std::endl;

    size_t frDst = secToFrame(startDst);
    clamp(frDst, bufFrames - 1);

    if (fileSr == sampleRate) {
        // same sample rate: direct block copy
        size_t frSrc = secToFrame(startSrc);
        clamp(frSrc, bufFrames - 1);

        size_t frDur;
        if (dur < 0.f) {
            auto maxDurSrc = (size_t)file.frames() - frSrc;
            auto maxDurDst = bufFrames - frDst;
            frDur = maxDurSrc > maxDurDst ? maxDurDst : maxDurSrc;
        } else {
            frDur = secToFrame(dur);
        }

        auto *ioBuf = new float[numSrcChan * ioBufFrames];
        size_t numBlocks = frDur / ioBufFrames;
        size_t rem = frDur - (numBlocks * ioBufFrames);
        std::cout << "file contains " << file.frames() << " frames" << std::endl;
        std::cout << "reading " << numBlocks << " blocks and " << rem << " remainder frames..." << std::endl;
        for (size_t block = 0; block < numBlocks; ++block) {
            int res = file.seek(frSrc, SF_SEEK_SET);
            if (res == -1) {
                std::cerr << "error seeking to frame: " << frSrc << "; aborting read" << std::endl;
                goto cleanup;
            }
            file.readf(ioBuf, ioBufFrames);
            for (int fr=0; fr<ioBufFrames; ++fr) {
                buf.data[frDst] = ioBuf[fr * numSrcChan + chanSrc];
                frDst++;
            }
            frSrc += ioBufFrames;
        }
        for (size_t i=0; i<rem; ++i) {
            int res = file.seek(frSrc, SF_SEEK_SET);
            if (res == -1) {
                std::cerr << "error seeking to frame: " << frSrc << "; aborting read" << std::endl;
                goto cleanup;
            }
            file.read(ioBuf, numSrcChan);
            buf.data[frDst] = ioBuf[chanSrc];
            frDst++;
            frSrc++;
        }
        std::cout << "SoftCutClient::readBufferMono(): done; read " << frDur << " frames" << std::endl;
    cleanup:
        delete[] ioBuf;
    } else {
        // different sample rate: read source frames then resample to engine rate
        std::cout << "readBufferMono(): resampling from " << fileSr << " Hz to " << sampleRate << " Hz" << std::endl;
        double ratio = (double)fileSr / (double)sampleRate;
        size_t frSrcFile = (size_t)(startSrc * fileSr);
        size_t fileFrames = (size_t)file.frames();
        clamp(frSrcFile, fileFrames - 1);

        size_t frDurDst;
        if (dur < 0.f) {
            size_t availFileFr = fileFrames - frSrcFile;
            size_t availDstFr = bufFrames - frDst;
            frDurDst = std::min((size_t)(availFileFr / ratio), availDstFr);
        } else {
            frDurDst = std::min((size_t)secToFrame(dur), bufFrames - frDst);
        }
        // +2 extra source frames to cover interpolation at the boundary
        size_t frDurFile = std::min((size_t)(frDurDst * ratio) + 2, fileFrames - frSrcFile);

        std::vector<float> rawBuf(frDurFile * numSrcChan);
        file.seek((sf_count_t)frSrcFile, SF_SEEK_SET);
        sf_count_t frRead = file.readf(rawBuf.data(), (sf_count_t)frDurFile);

        // extract the requested mono channel
        std::vector<float> monoBuf(frRead);
        for (sf_count_t i = 0; i < frRead; ++i) {
            monoBuf[i] = rawBuf[i * numSrcChan + chanSrc];
        }

        size_t written = resampleLinear(monoBuf.data(), (size_t)frRead,
                                        buf.data + frDst, frDurDst, ratio);
        std::cout << "readBufferMono(): resampled " << frRead
                  << " file frames to " << written << " engine frames" << std::endl;
    }
}

void BufDiskWorker::readBufferStereo(const std::string &path, BufDesc &buf0, BufDesc &buf1,
                                     float startTimeSrc, float startTimeDst, float dur)
                                     noexcept {
    SndfileHandle file(path);

    if (file.frames() < 1) {
        std::cerr << "SoftCutClient::readBufferStereo(): empty / missing file: " << path << std::endl;
        return;
    }

    int fileSr = file.samplerate();
    size_t bufFrames = buf0.frames < buf1.frames ? buf0.frames : buf1.frames;
    auto numSrcChan = file.channels();
    if (numSrcChan < 2) {
        std::cerr << "SoftCutClient::readBufferStereo(): not enough channels in source; aborting" << std::endl;
        return;
    }

    size_t frDst = secToFrame(startTimeDst);
    clamp(frDst, bufFrames - 1);

    if (fileSr == sampleRate) {
        // same sample rate: direct block copy
        size_t frSrc = secToFrame(startTimeSrc);
        clamp(frSrc, bufFrames - 1);

        size_t frDur;
        if (dur < 0.f) {
            auto maxDurSrc = (size_t)file.frames() - frSrc;
            auto maxDurDst = bufFrames - frDst;
            frDur = maxDurSrc > maxDurDst ? maxDurDst : maxDurSrc;
        } else {
            frDur = secToFrame(dur);
        }

        auto *ioBuf = new float[numSrcChan * ioBufFrames];
        size_t numBlocks = frDur / ioBufFrames;
        size_t rem = frDur - (numBlocks * ioBufFrames);
        std::cout << "file contains " << file.frames() << " frames" << std::endl;
        std::cout << "reading " << numBlocks << " blocks and " << rem << " remainder frames..." << std::endl;
        for (size_t block = 0; block < numBlocks; ++block) {
            int res = file.seek(frSrc, SF_SEEK_SET);
            if (res == -1) {
                std::cerr << "error seeking to frame: " << frSrc << "; aborting read" << std::endl;
                delete[] ioBuf;
                return;
            }
            file.readf(ioBuf, ioBufFrames);
            for (int fr=0; fr<ioBufFrames; ++fr) {
                buf0.data[frDst] = ioBuf[fr * numSrcChan];
                buf1.data[frDst] = ioBuf[fr * numSrcChan + 1];
                frDst++;
            }
            frSrc += ioBufFrames;
        }
        for (size_t i=0; i<rem; ++i) {
            int res = file.seek(frSrc, SF_SEEK_CUR);
            if (res == -1) {
                std::cerr << "error seeking to frame: " << frSrc << "; aborting read" << std::endl;
                delete[] ioBuf;
                return;
            }
            file.read(ioBuf, numSrcChan);
            buf0.data[frDst] = ioBuf[0];
            buf1.data[frDst] = ioBuf[1];
            frDst++;
            frSrc++;
        }
        // std::cout << "SoftCutClient::readBufferStereo(): done; read " << frDur << " frames" << std::endl;
        delete[] ioBuf;
    } else {
        // different sample rate: read source frames then resample to engine rate
        std::cout << "readBufferStereo(): resampling from " << fileSr << " Hz to " << sampleRate << " Hz" << std::endl;
        double ratio = (double)fileSr / (double)sampleRate;
        size_t frSrcFile = (size_t)(startTimeSrc * fileSr);
        size_t fileFrames = (size_t)file.frames();
        clamp(frSrcFile, fileFrames - 1);

        size_t frDurDst;
        if (dur < 0.f) {
            size_t availFileFr = fileFrames - frSrcFile;
            size_t availDstFr = bufFrames - frDst;
            frDurDst = std::min((size_t)(availFileFr / ratio), availDstFr);
        } else {
            frDurDst = std::min((size_t)secToFrame(dur), bufFrames - frDst);
        }
        // +2 extra source frames to cover interpolation at the boundary
        size_t frDurFile = std::min((size_t)(frDurDst * ratio) + 2, fileFrames - frSrcFile);

        std::vector<float> rawBuf(frDurFile * numSrcChan);
        file.seek((sf_count_t)frSrcFile, SF_SEEK_SET);
        sf_count_t frRead = file.readf(rawBuf.data(), (sf_count_t)frDurFile);

        // deinterleave channels
        std::vector<float> ch0(frRead), ch1(frRead);
        for (sf_count_t i = 0; i < frRead; ++i) {
            ch0[i] = rawBuf[i * numSrcChan];
            ch1[i] = rawBuf[i * numSrcChan + 1];
        }

        resampleLinear(ch0.data(), (size_t)frRead, buf0.data + frDst, frDurDst, ratio);
        resampleLinear(ch1.data(), (size_t)frRead, buf1.data + frDst, frDurDst, ratio);
        std::cout << "readBufferStereo(): resampled " << frRead
                  << " file frames to " << frDurDst << " engine frames" << std::endl;
    }
}

void BufDiskWorker::writeBufferMono(const std::string &path, BufDesc &buf, float start, float dur) noexcept {
    const int sr = 48000;
    const int channels = 1;
    const int format = SF_FORMAT_WAV | SF_FORMAT_PCM_24;
    
    SndfileHandle file(path, SFM_WRITE, format, channels, sr);
    
    if (not file) {
        std::cerr << "BufDiskWorker::writeBufferMono(): cannot open sndfile" << path << " for writing" << std::endl;
	return;
    }
    
    file.command(SFC_SET_CLIPPING, NULL, SF_TRUE);
    // std::cout << "BufDiskWorker::writeBufferMono(): opened file for writing: " << path << std::endl;

    size_t frSrc = secToFrame(start);
    size_t bufFrames = buf.frames;
    clamp(frSrc, bufFrames - 1);

    size_t frDur;
    if (dur < 0.f) {
        // FIXME: should check available disk space
        frDur = bufFrames - frSrc;
    } else {
        frDur = secToFrame(dur);
    }

    size_t numBlocks = frDur / ioBufFrames;
    size_t rem = frDur - (numBlocks * ioBufFrames);
    size_t nf = 0;
    // std::cout << "writing " << numBlocks << " blocks and " << rem << " remainder frames..." << std::endl;
    float *pbuf = buf.data + frSrc;
    for (size_t block = 0; block < numBlocks; ++block) {
	size_t n = file.writef(pbuf, ioBufFrames);
	pbuf += ioBufFrames;
	nf += n;
	if (n != ioBufFrames) {	    
	    std::cerr << "BufDiskWorker::writeBufferMono(): write aborted (disk space?) after " << nf << " frames"
                      << std::endl;
	    return;
	}
    }
    
    for (size_t i=0; i<rem; ++i) {	
	if (file.writef(pbuf++, 1) != 1) {
            std::cerr << "BufDiskWorker::writeBufferMono(): write aborted (disk space?) after " << nf << " frames"
                      << std::endl;
	    return;
        }
        ++nf;
    }    
    // std::cout << std::dec << "BufDiskWorker::writeBufferMono(): done; wrote " << nf << " frames" << std::endl;
}

void BufDiskWorker::writeBufferStereo(const std::string &path, BufDesc &buf0, BufDesc &buf1, float start, float dur)
noexcept {
    const int sr = 48000;
    const int channels = 2;
    const int format = SF_FORMAT_WAV | SF_FORMAT_PCM_24;
    SndfileHandle file(path, SFM_WRITE, format, channels, sr);
    
    if (not file) {
        std::cerr << "ERROR: cannot open sndfile" << path << " for writing" << std::endl;
	return;
    }
    
    file.command(SFC_SET_CLIPPING, NULL, SF_TRUE);
    // std::cout << "BufDiskWorker::writeBufferStereo(): opened file for writing: " << path << std::endl;

    size_t frSrc = secToFrame(start);
    size_t bufFrames = buf0.frames < buf1.frames ? buf0.frames : buf1.frames;
    clamp(frSrc, bufFrames - 1);

    size_t frDur;
    if (dur < 0.f) {
        // FIXME: should check available disk space
        frDur = bufFrames - frSrc;
    } else {
        frDur = secToFrame(dur);
    }

    size_t numBlocks = frDur / ioBufFrames;
    size_t rem = frDur - (numBlocks * ioBufFrames);
    size_t nf = 0;
    // std::cout << "writing " << numBlocks << " blocks and " << rem << " remainder frames..." << std::endl;
    
    float ioBuf[ioBufFrames*2];
    float *pbuf0 = buf0.data;
    float *pbuf1 = buf1.data;
    for (size_t block = 0; block < numBlocks; ++block) {
	float *pio = ioBuf;
	for (size_t fr=0; fr<ioBufFrames; ++fr) {
	    *pio++ = *pbuf0++;
	    *pio++ = *pbuf1++;
	}
	size_t n = file.writef(ioBuf, ioBufFrames);	
	nf += n;
	if (n != ioBufFrames) {	    
	    std::cerr << "BufDiskWorker::writeBufferStereo(): write aborted (disk space?) after " << nf << " frames"
                      << std::endl;
	    return;
	}
	frSrc += ioBufFrames;
    }
    
    for (size_t i=0; i<rem; ++i) {
	ioBuf[0] = *(buf0.data + frSrc);
	ioBuf[1] = *(buf1.data + frSrc);
	if (file.writef(ioBuf, 1) != 1) {
            std::cerr << "BufDiskWorker::writeBufferStereo(): write aborted (disk space?) after " << nf << " frames"
                      << std::endl;
	    return;
        }
        ++frSrc;
        ++nf;
    }
    // std::cout << std::dec << "BufDiskWorker::writeBufferStereo(): done; wrote " << nf << " frames" << std::endl;
}
