'use client';

import React, { useState, useEffect, useCallback, useRef } from 'react';
import io, { Socket } from 'socket.io-client';
import * as mediasoupClient from 'mediasoup-client';

const SERVER = process.env.NEXT_PUBLIC_SIGNAL_URL || 'http://localhost:4000';

type Producer = {
  id: string;
  kind: string;
  userId: string;
  userName?: string;
};

type StreamVideo = {
  producerId: string;
  kind: string;
  userId: string;
  userName: string;
  stream: MediaStream;
};

export default function Stream() {
  const [isStreaming, setIsStreaming] = useState(false);
  const [status, setStatus] = useState('Not connected');
  const [socket, setSocket] = useState<Socket | null>(null);
  const [availableProducers, setAvailableProducers] = useState<Producer[]>([]);
  const [activeStreams, setActiveStreams] = useState<StreamVideo[]>([]);
  const [device, setDevice] = useState<mediasoupClient.Device | null>(null);
  const [sendTransport, setSendTransport] = useState<mediasoupClient.types.Transport | null>(null);
  const [recvTransport, setRecvTransport] = useState<mediasoupClient.types.Transport | null>(null);
  const [userName, setUserName] = useState('');
  const [showNameInput, setShowNameInput] = useState(true);
  const [isInitialized, setIsInitialized] = useState(false);

  const autoStartRef = useRef(false);
  const localStreamRef = useRef<MediaStream | null>(null);

  const stopLocalPreview = useCallback(() => {
    const videoEl = document.getElementById('localVideo') as HTMLVideoElement | null;
    const fromElement = (videoEl?.srcObject as MediaStream) || null;
    const stream = localStreamRef.current || fromElement;
    try {
      stream?.getTracks().forEach((t) => {
        try {
          t.stop();
        } catch {}
      });
    } finally {
      localStreamRef.current = null;
      if (videoEl) videoEl.srcObject = null;
    }
  }, []);

  const consumeStream = useCallback(
    async (producer: Producer) => {
      if (!socket || !device || !recvTransport) return;
      if (producer.userId === socket.id) return;

      try {
        const consumerParams = await new Promise<{
          id: string;
          kind: string;
          rtpParameters: mediasoupClient.types.RtpParameters;
          producerId: string;
          error?: string;
        }>((resolve) => {
          socket.emit(
            'consume',
            {
              transportId: recvTransport.id,
              producerId: producer.id,
              rtpCapabilities: device.rtpCapabilities
            },
            resolve
          );
        });

        if (consumerParams.error) throw new Error(consumerParams.error);

        const consumer = await recvTransport.consume({
          id: consumerParams.id,
          producerId: producer.id,
          kind: consumerParams.kind as 'audio' | 'video',
          rtpParameters: consumerParams.rtpParameters
        });

        setActiveStreams((prev) => {
          const idx = prev.findIndex((s) => s.userId === producer.userId);
          if (idx !== -1) {
            const updated = [...prev];
            updated[idx].stream.addTrack(consumer.track);
            updated[idx] = {
              ...updated[idx],
              kind: `${updated[idx].kind}+${producer.kind}`
            };
            return updated;
          } else {
            const newStream = new MediaStream();
            newStream.addTrack(consumer.track);
            return [
              ...prev,
              {
                producerId: producer.id,
                kind: producer.kind,
                userId: producer.userId || 'unknown',
                userName: producer.userName || 'Unknown User',
                stream: newStream
              }
            ];
          }
        });

        setAvailableProducers((prev) => prev.filter((p) => p.id !== producer.id));
      } catch (error) {
        setStatus(
          `Error consuming stream: ${error instanceof Error ? error.message : 'Unknown error'}`
        );
      }
    },
    [socket, device, recvTransport]
  );

  useEffect(() => {
    const initialize = async () => {
      try {
        setStatus('Connecting to server...');
        const socketConnection = io(SERVER);
        setSocket(socketConnection);

        socketConnection.on('connect', () => {
          setStatus('Connected to server');
          socketConnection.emit('getAvailableProducers', (producers: Producer[]) => {
            setAvailableProducers(producers.filter((p) => p.userId !== socketConnection.id));
          });
        });

        socketConnection.on('disconnect', () => {
          setStatus('Disconnected from server');
          setIsStreaming(false);
          setActiveStreams([]);
        });

        socketConnection.on('newProducer', (data: { producerId: string; kind: string; userId: string; userName: string }) => {
          if (data.userId !== socketConnection.id) {
            setAvailableProducers((prev) => [
              ...prev.filter((p) => p.id !== data.producerId),
              { id: data.producerId, kind: data.kind, userId: data.userId, userName: data.userName }
            ]);

            if (isInitialized) {
              setTimeout(() => {
                consumeStream({
                  id: data.producerId,
                  kind: data.kind,
                  userId: data.userId,
                  userName: data.userName
                });
              }, 500);
            }
          }
        });

        socketConnection.on('userNameUpdated', (data: { userId: string; userName: string; producers: { id: string; kind: string }[] }) => {
          setAvailableProducers((prev) =>
            prev.map((p) => (data.producers.some((prod) => prod.id === p.id) ? { ...p, userName: data.userName } : p))
          );
          setActiveStreams((prev) => prev.map((s) => (s.userId === data.userId ? { ...s, userName: data.userName } : s)));
        });

        socketConnection.on('producerClosed', (data: { producerId: string }) => {
          setAvailableProducers((prev) => prev.filter((p) => p.id !== data.producerId));
          setActiveStreams((prev) => prev.filter((s) => s.producerId !== data.producerId));
        });

        socketConnection.on('activeProducers', (producers: Producer[]) => {
          setAvailableProducers(producers.filter((p) => p.userId !== socketConnection.id));
        });

        const mediasoupDevice = new mediasoupClient.Device();
        const rtpCapabilities = await new Promise<mediasoupClient.types.RtpCapabilities>((resolve) => {
          socketConnection.emit('getRtpCapabilities', resolve);
        });
        await mediasoupDevice.load({ routerRtpCapabilities: rtpCapabilities });
        setDevice(mediasoupDevice);

        const recvTransportOptions = await new Promise<{
          id: string;
          iceParameters: mediasoupClient.types.IceParameters;
          iceCandidates: mediasoupClient.types.IceCandidate[];
          dtlsParameters: mediasoupClient.types.DtlsParameters;
          error?: string;
        }>((resolve) => {
          socketConnection.emit('createTransport', resolve);
        });

        if (!recvTransportOptions.error) {
          const recvTransportInstance = mediasoupDevice.createRecvTransport(recvTransportOptions);
          recvTransportInstance.on('connect', ({ dtlsParameters }, callback) => {
            socketConnection.emit('connectTransport', { transportId: recvTransportOptions.id, dtlsParameters }, () => callback());
          });
          setRecvTransport(recvTransportInstance);
        }

        const preview = await navigator.mediaDevices.getUserMedia({
          audio: true,
          video: { width: 640, height: 480, frameRate: { ideal: 30, max: 30 } }
        });
        localStreamRef.current = preview;
        const videoEl = document.getElementById('localVideo') as HTMLVideoElement | null;
        if (videoEl) videoEl.srcObject = preview;

        setStatus('Ready to stream and watch');
        setIsInitialized(true);
      } catch (error) {
        setStatus(`Error: ${error instanceof Error ? error.message : 'Unknown error'}`);
      }
    };

    initialize();

    return () => {
      if (socket) socket.disconnect();
      stopLocalPreview();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  useEffect(() => {
    if (isInitialized && availableProducers.length > 0 && socket && device && recvTransport) {
      availableProducers.forEach((producer) => {
        setTimeout(() => {
          consumeStream(producer);
        }, 100);
      });
    }
  }, [isInitialized, availableProducers, consumeStream, socket, device, recvTransport]);

  const startStreaming = async () => {
    if (!socket || !device) {
      setStatus('No socket connection or device not ready');
      return;
    }

    try {
      setStatus('Starting stream...');

      const transportOptions = await new Promise<{
        id: string;
        iceParameters: mediasoupClient.types.IceParameters;
        iceCandidates: mediasoupClient.types.IceCandidate[];
        dtlsParameters: mediasoupClient.types.DtlsParameters;
        error?: string;
      }>((resolve) => {
        socket.emit('createTransport', resolve);
      });

      if (transportOptions.error) throw new Error(transportOptions.error);

      const transport = device.createSendTransport(transportOptions);
      setSendTransport(transport);

      transport.on('connect', ({ dtlsParameters }, callback) => {
        socket.emit('connectTransport', { transportId: transportOptions.id, dtlsParameters }, () => callback());
      });

      transport.on('produce', ({ kind, rtpParameters }, callback) => {
        socket.emit('produce', { transportId: transportOptions.id, kind, rtpParameters }, (response: { id?: string; error?: string }) => {
          if (response.error) console.error('Error in produce callback:', response.error);
          callback({ id: response.id! });
        });
      });

      const stream = await navigator.mediaDevices.getUserMedia({
        audio: true,
        video: { width: 640, height: 480, frameRate: { ideal: 30, max: 30 } }
      });
      localStreamRef.current = stream;
      const videoElement = document.getElementById('localVideo') as HTMLVideoElement | null;
      if (videoElement) videoElement.srcObject = stream;

      const audioTrack = stream.getAudioTracks()[0];
      const videoTrack = stream.getVideoTracks()[0];

      if (audioTrack) {
        await transport.produce({ track: audioTrack });
      }

      if (videoTrack) {
        const videoProducer = await transport.produce({
          track: videoTrack,
          encodings: [{ maxFramerate: 30, maxBitrate: 1_200_000 }],
          codecOptions: {
            videoGoogleStartBitrate: 1000,
            videoGoogleMinBitrate: 600,
            videoGoogleMaxBitrate: 1500
          }
        });

        try {
          //eslint-disable-next-line
          const sender: any = (videoProducer as any)?._data?.rtpSender || (videoProducer as any)?.rtpSender || null;
          if (sender && sender.generateKeyFrame) {
            sender.generateKeyFrame().catch(() => {});
          }
        } catch {}
      }

      setIsStreaming(true);
      setStatus('Streaming live! You can now watch other streams below.');
    } catch (error) {
      console.error('Error starting stream:', error);
      setStatus(`Error: ${error instanceof Error ? error.message : 'Unknown error'}`);
    }
  };

  const setUserNameOnServer = async (name: string) => {
    if (!socket) return;

    const response = await new Promise<{ success?: boolean; error?: string }>((resolve) => {
      socket.emit('setUserName', name, resolve);
    });

    if (response.success) {
      setUserName(name);
      setShowNameInput(false);
      setStatus(`Welcome, ${name}! Auto-starting stream...`);

      if (!autoStartRef.current) {
        autoStartRef.current = true;
        setTimeout(() => {
          startStreaming();
        }, 1000);
      }
    } else {
      console.error('Failed to set user name:', response.error);
    }
  };

  const stopStreaming = () => {
    if (sendTransport) {
      try {
        sendTransport.close();
      } catch {}
      setSendTransport(null);
    }
    stopLocalPreview();
    setIsStreaming(false);
    setStatus('Stream stopped');
  };

  return (
    <div>
    <div style={{ padding: '20px', maxWidth: '1200px', margin: '0 auto' }}>
      <h1>Auto-Stream & Watch Videos</h1>

      {showNameInput && (
        <div
          style={{
            marginBottom: '20px',
            padding: '20px',
            backgroundColor: '#e3f2fd',
            borderRadius: '8px',
            border: '2px solid #2196f3'
          }}
        >
          <h3>Enter Your Name</h3>
          <div style={{ display: 'flex', gap: '10px', alignItems: 'center' }}>
            <input
              type="text"
              placeholder="Enter your name..."
              value={userName}
              onChange={(e) => setUserName(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === 'Enter' && userName.trim()) {
                  setUserNameOnServer(userName.trim());
                }
              }}
              style={{
                padding: '10px',
                fontSize: '16px',
                border: '1px solid #ccc',
                borderRadius: '4px',
                flex: 1,
                maxWidth: '300px'
              }}
            />
            <button
              onClick={() => userName.trim() && setUserNameOnServer(userName.trim())}
              disabled={!userName.trim()}
              style={{
                padding: '10px 20px',
                fontSize: '16px',
                backgroundColor: userName.trim() ? '#2196f3' : '#ccc',
                color: 'white',
                border: 'none',
                borderRadius: '4px',
                cursor: userName.trim() ? 'pointer' : 'not-allowed'
              }}
            >
              Set Name & Start Streaming
            </button>
          </div>
          <p style={{ margin: '10px 0 0 0', color: '#666', fontSize: '14px' }}>
            Choose a name that other users will see. Streaming will start automatically after setting your name.
          </p>
        </div>
      )}

      <div style={{ marginBottom: '20px' }}>
        <strong>Status:</strong>
        <span
          style={{
            marginLeft: '10px',
            color: status.includes('Error') ? '#dc3545' : '#28a745'
          }}
        >
          {status}
        </span>
      </div>

      <div style={{ marginBottom: '20px', fontSize: '14px', color: '#666' }}>
        <strong>Debug Info:</strong>
        <br />
        Your Name: {userName || 'Not set'}
        <br />
        Connected: {socket ? 'Yes' : 'No'}
        <br />
        Streaming: {isStreaming ? 'Yes' : 'No'}
        <br />
        Active Streams: {activeStreams.length}
      </div>

      <div style={{ display: 'flex', flexDirection: 'column', gap: '20px' }}>
        {!showNameInput && (
          <div
            style={{
              padding: '20px',
              backgroundColor: '#f8f9fa',
              borderRadius: '8px',
              border: '2px solid #007bff'
            }}
          >
            <h2>Live Streams</h2>

            <div
              style={{
                display: 'flex',
                gap: '20px',
                flexWrap: 'wrap',
                justifyContent: 'flex-start'
              }}
            >
              <div
                style={{
                  flex: '1 1 400px',
                  minWidth: '350px',
                  maxWidth: '500px',
                  backgroundColor: '#e8f5e8',
                  borderRadius: '8px',
                  border: '2px solid #28a745',
                  padding: '15px'
                }}
              >
                <h3 style={{ margin: '0 0 15px 0', color: '#28a745' }}>
                  Your Stream {userName && `(${userName})`}
                </h3>

                <video
                  id="localVideo"
                  autoPlay
                  muted
                  playsInline
                  style={{
                    width: '100%',
                    height: 'auto',
                    borderRadius: '8px',
                    border: '2px solid #28a745',
                    backgroundColor: '#000',
                    maxHeight: '300px'
                  }}
                />

                <div style={{ marginTop: '10px', textAlign: 'center' }}>
                  <p style={{ margin: '5px 0', fontWeight: 'bold', color: '#28a745' }}>
                    {isStreaming ? 'Broadcasting Live' : 'Auto-starting...'}
                  </p>

                  <div style={{ display: 'flex', gap: '10px', justifyContent: 'center', marginTop: '10px' }}>
                    {!isStreaming ? (
                      <button
                        onClick={startStreaming}
                        disabled={!socket || !device}
                        style={{
                          padding: '8px 16px',
                          fontSize: '14px',
                          backgroundColor: !socket || !device ? '#ccc' : '#007bff',
                          color: 'white',
                          border: 'none',
                          borderRadius: '4px'
                        }}
                      >
                        Manual Start
                      </button>
                    ) : (
                      <button
                        onClick={stopStreaming}
                        style={{
                          padding: '8px 16px',
                          fontSize: '14px',
                          backgroundColor: '#dc3545',
                          color: 'white',
                          border: 'none',
                          borderRadius: '4px'
                        }}
                      >
                        Stop
                      </button>
                    )}
                  </div>
                </div>
              </div>

              {activeStreams.map((streamVideo) => (
                <div
                  key={`${streamVideo.userId}-${streamVideo.producerId}`}
                  style={{
                    flex: '1 1 400px',
                    minWidth: '350px',
                    maxWidth: '500px',
                    backgroundColor: '#fff3cd',
                    borderRadius: '8px',
                    border: '2px solid #ffc107',
                    padding: '15px'
                  }}
                >
                  <h3 style={{ margin: '0 0 15px 0', color: '#856404' }}>{streamVideo.userName}</h3>

                  <video
                    key={`video-${streamVideo.producerId}`}
                    autoPlay
                    playsInline
                    muted={false}
                    controls
                    style={{
                      width: '100%',
                      height: 'auto',
                      borderRadius: '8px',
                      border: '2px solid #ffc107',
                      backgroundColor: '#000',
                      maxHeight: '300px'
                    }}
                    ref={(el) => {
                      if (el) {
                        el.srcObject = streamVideo.stream;
                        el.play().catch(() => {});
                      }
                    }}
                  />
                </div>
              ))}
            </div>
          </div>
        )}

        {availableProducers.length > 0 && (
          <div style={{ marginBottom: '20px' }}>
            <h3>Connecting to New Streams...</h3>
            <p style={{ fontSize: '12px', color: '#666', marginBottom: '10px' }}>
              These streams are being connected automatically and will appear above once ready.
            </p>
          </div>
        )}

        {!isStreaming && (
          <div
            style={{
              textAlign: 'center',
              padding: '20px',
              backgroundColor: '#f8f9fa',
              borderRadius: '8px',
              border: '2px dashed #ccc'
            }}
          >
            <h4>No other streams available</h4>
            <p>Waiting for other users to start streaming...</p>
            <p style={{ fontSize: '12px', color: '#666' }}>
              Open this page in another browser window/tab and set a different name to test!
            </p>
          </div>
        )}
      </div>

      <div style={{ marginTop: '30px' }}>
        <h3 style={{ fontWeight: 'bold', color: '#333' }}>How it works:</h3>
        <div style={{ marginTop: '20px', padding: '15px', backgroundColor: '#e8f5e8', borderRadius: '8px' }}>
          <ol>
            <li>Open this page in multiple browser windows/tabs</li>
            <li>Set different names in each window</li>
            <li>Watch streams appear automatically in all windows</li>
            <li>Close a window and see streams disappear from others</li>
          </ol>
        </div>
      </div>
    </div>
    </div>
  );
}
