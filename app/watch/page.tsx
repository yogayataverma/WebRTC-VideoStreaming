'use client';

import { useEffect, useRef, useState, useCallback } from 'react';
import Hls from 'hls.js';

type Participant = {
  id: string;
  name: string;
  hasVideo: boolean;
  hasAudio: boolean;
};

type StreamStatus = 'connecting' | 'buffering' | 'playing' | 'error' | 'waiting';

const SERVER = process.env.NEXT_PUBLIC_SIGNAL_URL || 'http://localhost:4000';
const COMBINED_API = `${SERVER}/api/combined-stream`;
const MAX_RETRY_ATTEMPTS = 10;

export default function WatchCombined() {
  const videoRef = useRef<HTMLVideoElement | null>(null);
  const hlsRef = useRef<Hls | null>(null);
  const currentUrlRef = useRef<string>('');
  const retryCountRef = useRef(0);
  const isPlayingRef = useRef(false);

  const [status, setStatus] = useState('Connecting to stream...');
  const [streamStatus, setStreamStatus] = useState<StreamStatus>('connecting');
  const [ffmpegRunning, setFfmpegRunning] = useState(false);
  const [activeStreamsCount, setActiveStreamsCount] = useState(0);
  const [participants, setParticipants] = useState<Participant[]>([]);
  const [currentHlsUrl, setCurrentHlsUrl] = useState('');
  const [hlsSupport, setHlsSupport] = useState<'—' | 'Hls.js' | 'Native only'>('—');

  useEffect(() => {
    setHlsSupport(Hls.isSupported() ? 'Hls.js' : 'Native only');
  }, []);

  const updateStatus = useCallback((message: string, newState?: StreamStatus) => {
    setStatus(message);
    if (newState) setStreamStatus(newState);
  }, []);

  const setupHls = useCallback(
    (url: string) => {
      const video = videoRef.current;
      if (!video) return null;
      if (video.canPlayType('application/vnd.apple.mpegurl')) {
        video.src = url;

        const onLoadStart = () => updateStatus('Loading stream...', 'buffering');
        const onCanPlay = () => {
          updateStatus('Live stream playing', 'playing');
          isPlayingRef.current = true;
        };
        const onError = () => {
          updateStatus('Playback error', 'error');
          isPlayingRef.current = false;
        };

        video.addEventListener('loadstart', onLoadStart);
        video.addEventListener('canplay', onCanPlay);
        video.addEventListener('error', onError);

        video
          .play()
          .catch(() => updateStatus('Click to start playback (autoplay blocked)', 'buffering'));

        return {
          destroy: () => {
            video.removeEventListener('loadstart', onLoadStart);
            video.removeEventListener('canplay', onCanPlay);
            video.removeEventListener('error', onError);
            video.src = '';
          },
        };
      }
      if (!Hls.isSupported()) {
        updateStatus('HLS not supported in this browser', 'error');
        return null;
      }

      const hls = new Hls({
        lowLatencyMode: true,
        liveSyncDurationCount: 3,
        liveMaxLatencyDurationCount: 5,
        maxBufferLength: 4,
        enableWorker: true,
      });

      hls.on(Hls.Events.MEDIA_ATTACHED, () => {
        updateStatus('Media attached, loading manifest...', 'buffering');
      });

      hls.on(Hls.Events.MANIFEST_PARSED, () => {
        updateStatus('Manifest loaded, starting playback...', 'buffering');
        video
          .play()
          .then(() => {
            updateStatus('Live stream playing', 'playing');
            isPlayingRef.current = true;
            retryCountRef.current = 0;
          })
          .catch(() => updateStatus('Click to start playback (autoplay blocked)', 'buffering'));
      });

      hls.on(Hls.Events.ERROR, (_evt, data) => {
        if (!data) return;

        if (data.fatal) {
          switch (data.type) {
            case Hls.ErrorTypes.NETWORK_ERROR:
              updateStatus('Network error - retrying...', 'error');
              if (retryCountRef.current < MAX_RETRY_ATTEMPTS) {
                retryCountRef.current += 1;
                hls.startLoad();
              } else {
                updateStatus('Network error - max retries reached', 'error');
              }
              break;
            case Hls.ErrorTypes.MEDIA_ERROR:
              updateStatus('Media error - attempting recovery...', 'error');
              try {
                hls.recoverMediaError();
              } catch {
                updateStatus('Media recovery failed', 'error');
              }
              break;
            default:
              updateStatus('Fatal HLS error', 'error');
              break;
          }
        }
      });

      hls.loadSource(url);
      hls.attachMedia(video);
      return hls;
    },
    [updateStatus]
  );

  const attachHls = useCallback(
    (url: string) => {
      if (currentUrlRef.current === url) return;
      if (hlsRef.current) {
        try {
          hlsRef.current.destroy();
        } catch {}
        hlsRef.current = null;
      }
      isPlayingRef.current = false;

      const instance = setupHls(url);
      currentUrlRef.current = url;
      setCurrentHlsUrl(url);

      if (instance instanceof Hls) {
        hlsRef.current = instance;
      }
    },
    [setupHls]
  );

  const refreshStatus = useCallback(
    async (opts?: { forceRestart?: boolean }) => {
      try {
        const url = opts?.forceRestart ? `${COMBINED_API}?forceRestart=true` : COMBINED_API;
        const res = await fetch(url, { cache: 'no-store', headers: { Accept: 'application/json' } });
        if (!res.ok) throw new Error(`HTTP ${res.status}`);

        const data = await res.json();
        const streamAvailable = data.available && data.hlsValid && data.hlsUrl;

        setFfmpegRunning(Boolean(data.ffmpegRunning));
        setActiveStreamsCount(Number(data.activeStreams || 0));
        setParticipants((data.participants || []) as Participant[]);

        if (streamAvailable) {
          attachHls(data.hlsUrl);
          if (!isPlayingRef.current) updateStatus('Stream ready', 'buffering');
        } else {
          const reason = !data.activeStreams
            ? 'No participants with video'
            : !data.ffmpegRunning
            ? 'Stream processing stopped'
            : !data.hlsValid
            ? `Stream validating`
            : 'Stream not ready';

          updateStatus(`Waiting for stream - ${reason}`, 'waiting');
          if (hlsRef.current) {
            try {
              hlsRef.current.destroy();
            } catch {}
            hlsRef.current = null;
            currentUrlRef.current = '';
            setCurrentHlsUrl('');
            isPlayingRef.current = false;
          }
        }
      } catch (e) {
        retryCountRef.current += 1;
        if (retryCountRef.current <= MAX_RETRY_ATTEMPTS) {
          updateStatus(
            `Connection error (${retryCountRef.current}/${MAX_RETRY_ATTEMPTS}) - retrying...`,
            'error'
          );
        } else {
          updateStatus(`Connection failed after ${MAX_RETRY_ATTEMPTS} attempts`, 'error');
        }
      }
    },
    [attachHls, updateStatus]
  );

  useEffect(() => {
    refreshStatus();

    const refreshInterval = setInterval(() => refreshStatus(), 8000);
    return () => clearInterval(refreshInterval);
  }, [refreshStatus]);

  useEffect(() => {
    const v = videoRef.current;
    if (!v) return;

    const onPlaying = () => {
      isPlayingRef.current = true;
      updateStatus('Live stream playing', 'playing');
      retryCountRef.current = 0;
    };
    const onWaiting = () => updateStatus('Buffering...', 'buffering');
    const onStalled = () => updateStatus('Stream stalled', 'error');
    const onError = () => {
      isPlayingRef.current = false;
      updateStatus('Video error', 'error');
    };

    v.addEventListener('playing', onPlaying);
    v.addEventListener('waiting', onWaiting);
    v.addEventListener('stalled', onStalled);
    v.addEventListener('error', onError);

    return () => {
      v.removeEventListener('playing', onPlaying);
      v.removeEventListener('waiting', onWaiting);
      v.removeEventListener('stalled', onStalled);
      v.removeEventListener('error', onError);
    };
  }, [updateStatus]);

  useEffect(() => {
    return () => {
      if (hlsRef.current) {
        try {
          hlsRef.current.destroy();
        } catch {}
      }
    };
  }, []);

  const handleRefresh = useCallback(() => {
    retryCountRef.current = 0;
    updateStatus('Refreshing...', 'connecting');
    refreshStatus();
  }, [refreshStatus, updateStatus]);

  const handleForceRestart = useCallback(() => {
    retryCountRef.current = 0;
    updateStatus('Force restarting...', 'connecting');
    refreshStatus({ forceRestart: true });
  }, [refreshStatus, updateStatus]);

  const getStatusColor = () => {
    switch (streamStatus) {
      case 'playing':
        return '#22c55e';
      case 'buffering':
        return '#eab308';
      case 'error':
        return '#ef4444';
      case 'waiting':
        return '#64748b';
      case 'connecting':
        return '#3b82f6';
      default:
        return '#64748b';
    }
  };

  return (
    <div
      style={{
        padding: '20px',
        maxWidth: '1000px',
        margin: '0 auto',
        fontFamily: 'system-ui, -apple-system, sans-serif',
      }}
    >
      <h1 style={{ marginBottom: '6px', color: '#1f2937' }}>Live Stream Viewer</h1>
      <div style={{ marginBottom: 14, color: '#64748b', fontSize: 14 }}>{status}</div>

      <div style={{ display: 'flex', gap: '12px', marginBottom: '20px', flexWrap: 'wrap' }}>
        <button
          onClick={handleRefresh}
          style={{
            padding: '10px 16px',
            borderRadius: '8px',
            border: '2px solid #cccccc',
            backgroundColor: 'white',
            color: '#666',
            cursor: 'pointer',
            fontWeight: '500',
          }}
        >
          Refresh Status
        </button>

        <button
          onClick={handleForceRestart}
          style={{
            padding: '10px 16px',
            borderRadius: '8px',
            border: '2px solid #cccccc',
            backgroundColor: 'white',
            color: '#666',
            cursor: 'pointer',
            fontWeight: '500',
          }}
        >
          Force Restart
        </button>
      </div>

      <div
        style={{
          position: 'relative',
          backgroundColor: '#000',
          borderRadius: '12px',
          overflow: 'hidden',
          border: `3px solid ${getStatusColor()}`,
          marginBottom: '20px',
          height: '75vh',
          maxHeight: '800px',
        }}
      >
        <video
          ref={videoRef}
          autoPlay
          playsInline
          controls
          muted={false}
          preload="none"
          style={{
            width: '100%',
            height: '100%',
            objectFit: 'cover',
            display: 'block',
            minHeight: '500px',
          }}
          onContextMenu={(e) => e.preventDefault()}
        />
      </div>

      <div
        style={{
          display: 'grid',
          gridTemplateColumns: 'repeat(auto-fit, minmax(320px, 1fr))',
          gap: '24px',
          marginBottom: '24px',
        }}
      >
        <div
          style={{
            padding: '16px',
            backgroundColor: '#ffffff',
            border: `2px solid #cccccc`,
            borderRadius: '12px',
          }}
        >
          <h3
            style={{
              margin: '0 0 12px 0',
              color: '#333',
              display: 'flex',
              alignItems: 'center',
              gap: '8px',
            }}
          >
            Stream Processing
          </h3>
          <div style={{ fontSize: '14px', color: '#444' }}>
            <div>
              Status: <strong>{ffmpegRunning ? 'Running' : 'Stopped'}</strong>
            </div>
            <div>
              Active Streams: <strong>{activeStreamsCount}</strong>
            </div>
          </div>
        </div>
      </div>

      <details
        style={{
          marginTop: '20px',
          padding: '16px',
          backgroundColor: '#ffffff',
          border: '2px solid #cccccc',
          borderRadius: '12px',
        }}
      >
        <summary
          style={{
            cursor: 'pointer',
            fontWeight: 500,
            color: '#333',
            marginBottom: '12px',
          }}
        >
          Debug
        </summary>
        <div style={{ fontSize: 12, fontFamily: 'monospace', color: '#444' }}>
          <div>Current HLS URL: {currentHlsUrl || 'None'}</div>
          <div>Stream Status: {streamStatus}</div>
          <div>
            Retry Count: {retryCountRef.current}/{MAX_RETRY_ATTEMPTS}
          </div>
          <div>Is Playing: {isPlayingRef.current ? 'Yes' : 'No'}</div>
          <div>HLS Support: {hlsSupport}</div>
        </div>
      </details>
    </div>
  );
}
