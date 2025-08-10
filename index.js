/* eslint-disable no-console */
const express = require("express");
const http = require("http");
const socketIO = require("socket.io");
const mediasoup = require("mediasoup");
const cors = require("cors");
const { spawn } = require("child_process");
const fs = require("fs");
const path = require("path");

const app = express();
const server = http.createServer(app);
const io = socketIO(server, { cors: { origin: "*" } });

const OUTPUT_W = 1280;
const OUTPUT_H = 720;
const FPS = 30;
const SEG_DUR = 2.0;

const hlsDir = path.join(__dirname, "hls");
if (!fs.existsSync(hlsDir)) fs.mkdirSync(hlsDir, { recursive: true });

app.use(
  "/hls",
  express.static(hlsDir, {
    setHeaders: (res, filePath) => {
      res.setHeader("Access-Control-Allow-Origin", "*");
      res.setHeader("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS");
      res.setHeader("Access-Control-Allow-Headers", "Range");
      if (filePath.endsWith(".m3u8")) {
        res.setHeader("Content-Type", "application/vnd.apple.mpegurl");
        res.setHeader("Cache-Control", "no-cache, no-store, must-revalidate");
      } else if (filePath.endsWith(".ts")) {
        res.setHeader("Content-Type", "video/mp2t");
        res.setHeader("Cache-Control", "public, max-age=10");
      }
    },
  })
);

app.use(
  cors({
    origin: "*",
    methods: ["GET", "POST", "OPTIONS"],
    allowedHeaders: ["Content-Type", "Range"],
  })
);

let worker;
let router;
let transports = [];
let producers = [];
let consumers = [];
let users = new Map();
let ffmpegProcess = null;
let ffmpegStartTime = 0;
let keyframeTimer = null;
let healthCheckTimer = null;
let activeStreams = new Map();
let rebuilding = false;
let compositionToken = 0;

const hlsPlaylistPath = path.join(hlsDir, "combined.m3u8");
const hlsMasterPath = path.join(hlsDir, "master.m3u8");

const createWorkerAndRouter = async () => {
  try {
    worker = await mediasoup.createWorker({
      logLevel: "warn",
      logTags: ["info", "ice", "dtls", "rtp", "srtp", "rtcp"],
      rtcMinPort: 10000,
      rtcMaxPort: 10100,
    });

    router = await worker.createRouter({
      mediaCodecs: [
        { kind: "audio", mimeType: "audio/opus", clockRate: 48000, channels: 2 },
        {
          kind: "video",
          mimeType: "video/VP8",
          clockRate: 90000,
          parameters: { "x-google-start-bitrate": 1000, "x-google-max-bitrate": 2000 },
        },
      ],
    });

    console.log("MediaSoup worker and router created successfully");
  } catch (error) {
    console.error("Failed to create MediaSoup worker:", error);
    process.exit(1);
  }
};

const calculateOptimalGrid = (count) => {
  if (count === 1) return { cols: 1, rows: 1 };
  if (count === 2) return { cols: 2, rows: 1 };
  if (count <= 4) return { cols: 2, rows: 2 };
  if (count <= 6) return { cols: 3, rows: 2 };
  if (count <= 9) return { cols: 3, rows: 3 };
  const cols = Math.ceil(Math.sqrt(count));
  const rows = Math.ceil(count / cols);
  return { cols, rows };
};

const buildXstackLayout = (cols, rows, cellW, cellH, count) => {
  const positions = [];
  for (let i = 0; i < count; i++) {
    const row = Math.floor(i / cols);
    const col = i % cols;
    positions.push(`${col * cellW}_${row * cellH}`);
  }
  return positions.join("|");
};

const generateSDPForConsumer = (consumer, port) => {
  const { rtpParameters } = consumer;
  const codec = rtpParameters.codecs[0];
  const pt = codec.payloadType;
  const subtype = codec.mimeType.split("/")[1];

  let sdp =
    `v=0\r\n` +
    `o=- ${Date.now()} ${Date.now()} IN IP4 127.0.0.1\r\n` +
    `s=MediaSoup Live Stream\r\n` +
    `c=IN IP4 127.0.0.1\r\n` +
    `t=0 0\r\n` +
    `a=tool:mediasoup-server\r\n` +
    `a=rtcp-mux\r\n` +
    `a=recvonly\r\n`;

  if (consumer.kind === "audio") {
    sdp += `m=audio ${port} RTP/AVP ${pt}\r\n`;
    sdp += `a=rtpmap:${pt} ${subtype}/${codec.clockRate}${codec.channels && codec.channels > 1 ? `/${codec.channels}` : ""}\r\n`;
    sdp += `a=ptime:20\r\n`;
    sdp += `a=maxptime:40\r\n`;
  } else {
    sdp += `m=video ${port} RTP/AVP ${pt}\r\n`;
    sdp += `a=rtpmap:${pt} ${subtype}/${codec.clockRate}\r\n`;
    sdp += `a=rtcp-fb:${pt} ccm fir\r\n`;
    sdp += `a=rtcp-fb:${pt} nack\r\n`;
    sdp += `a=rtcp-fb:${pt} nack pli\r\n`;
    sdp += `a=rtcp-fb:${pt} goog-remb\r\n`;
    sdp += `a=rtcp-fb:${pt} transport-cc\r\n`;
  }

  (rtpParameters.headerExtensions || []).forEach((ext) => {
    sdp += `a=extmap:${ext.id} ${ext.uri}\r\n`;
  });

  if (codec.parameters && Object.keys(codec.parameters).length > 0) {
    const params = Object.entries(codec.parameters).map(([k, v]) => `${k}=${v}`).join(";");
    sdp += `a=fmtp:${pt} ${params}\r\n`;
  }

  return sdp;
};

const createRTPTransport = async (producer, port) => {
  try {
    const transport = await router.createPlainTransport({
      listenIp: { ip: "127.0.0.1", announcedIp: null },
      rtcpMux: true,
      comedia: false,
      enableSrtp: false,
      enableSctp: false,
      maxSctpMessageSize: 262144,
      sctpSendBufferSize: 262144,
      enableUdp: true,
      enableTcp: false,
      preferUdp: true,
    });

    const consumer = await transport.consume({
      producerId: producer.id,
      rtpCapabilities: router.rtpCapabilities,
      paused: false,
    });

    const sdpContent = generateSDPForConsumer(consumer, port);
    const sdpFilePath = path.join(__dirname, `rtp_${producer.kind}_${port}.sdp`);
    await fs.promises.writeFile(sdpFilePath, sdpContent, { encoding: "utf8" });

    console.log(`Created RTP transport for ${producer.kind} on port ${port}`);

    transport.on("dtlsstatechange", (dtlsState) => {
      if (dtlsState === "failed" || dtlsState === "closed") {
        console.warn(`RTP transport ${producer.kind}:${port} DTLS state: ${dtlsState}`);
      }
    });

    transport.on("@close", () => {
      console.log(`RTP transport ${producer.kind}:${port} closed`);
    });

    return { transport, consumer, sdpFilePath, port, kind: producer.kind };
  } catch (error) {
    console.error(`Error creating RTP transport on port ${port}:`, error.message);
    return null;
  }
};

const cleanHLSFiles = () => {
  try {
    if (!fs.existsSync(hlsDir)) return;
    for (const file of fs.readdirSync(hlsDir)) {
      if (file.endsWith(".ts") || file.endsWith(".m3u8")) {
        try {
          fs.unlinkSync(path.join(hlsDir, file));
        } catch (err) {
          console.warn(`Failed to delete HLS file ${file}: ${err.message}`);
        }
      }
    }
    console.log("Cleaned HLS files");
  } catch (error) {
    console.error("Error cleaning HLS files:", error.message);
  }
};

const cleanupActiveStreams = () => {
  console.log(`Cleaning up ${activeStreams.size} active streams`);
  for (const [producerId, info] of activeStreams) {
    try {
      if (info.consumer && !info.consumer.closed) info.consumer.close();
    } catch (e) {
      console.error(`Error closing consumer ${producerId}:`, e.message);
    }
    try {
      if (info.transport && !info.transport.closed) info.transport.close();
    } catch (e) {
      console.error(`Error closing transport ${producerId}:`, e.message);
    }
    try {
      if (info.sdpFilePath && fs.existsSync(info.sdpFilePath)) fs.unlinkSync(info.sdpFilePath);
    } catch (e) {
      console.error(`Error removing SDP file ${producerId}:`, e.message);
    }
  }
  activeStreams.clear();
};

const createMasterPlaylist = () => {
  const masterContent = `#EXTM3U
#EXT-X-VERSION:6
#EXT-X-STREAM-INF:BANDWIDTH=2800000,RESOLUTION=${OUTPUT_W}x${OUTPUT_H},CODECS="avc1.42e01f,mp4a.40.2"
combined.m3u8
`;
  fs.writeFileSync(hlsMasterPath, masterContent);
};

const validateFFmpegArgs = (args) => {
  let inputCount = 0;
  let expectingValue = null;

  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    const nextArg = args[i + 1];

    if (expectingValue) {
      if (!nextArg) throw new Error(`Missing value for option: ${expectingValue}`);
      expectingValue = null;
      continue;
    }

    if (
      [
        "-itsoffset",
        "-thread_queue_size",
        "-protocol_whitelist",
        "-i",
        "-filter_complex",
        "-map",
        "-c:v",
        "-preset",
        "-tune",
        "-profile:v",
        "-level",
        "-pix_fmt",
        "-r",
        "-g",
        "-keyint_min",
        "-sc_threshold",
        "-force_key_frames",
        "-b:v",
        "-maxrate",
        "-bufsize",
        "-c:a",
        "-b:a",
        "-ar",
        "-ac",
        "-profile:a",
        "-f",
        "-hls_time",
        "-hls_list_size",
        "-hls_flags",
        "-hls_delete_threshold",
        "-hls_segment_type",
        "-hls_allow_cache",
        "-hls_segment_filename",
        "-master_pl_name",
        "-start_number",
      ].includes(arg)
    ) {
      expectingValue = arg;
    }

    if (arg === "-i") {
      inputCount++;
      if (!nextArg || nextArg.startsWith("-")) throw new Error(`Missing input file for -i at position ${i}`);
    }
  }

  if (inputCount === 0) throw new Error("No input files specified");
  console.log(`FFmpeg arguments validated: ${inputCount} inputs, ${args.length} total arguments`);
  return true;
};

const startFFmpegComposition = async (inputs) => {
  if (ffmpegProcess) {
    console.log("Stopping existing FFmpeg process");
    try {
      ffmpegProcess.kill("SIGTERM");
      await new Promise((resolve) => setTimeout(resolve, 2000));
      if (ffmpegProcess && !ffmpegProcess.killed) ffmpegProcess.kill("SIGKILL");
    } catch (error) {
      console.error("Error killing FFmpeg:", error.message);
    }
    ffmpegProcess = null;
  }
  if (keyframeTimer) {
    clearInterval(keyframeTimer);
    keyframeTimer = null;
  }
  if (healthCheckTimer) {
    clearInterval(healthCheckTimer);
    healthCheckTimer = null;
  }

  if (!inputs || inputs.length === 0) {
    console.log("No inputs for FFmpeg composition");
    return false;
  }

  const videoInputs = inputs.filter((i) => i.kind === "video");
  const audioInputs = inputs.filter((i) => i.kind === "audio");

  console.log(`Starting FFmpeg composition: video=${videoInputs.length} audio=${audioInputs.length}`);
  cleanHLSFiles();
  await new Promise((resolve) => setTimeout(resolve, 500));
  createMasterPlaylist();
  const orderedInputs = [...videoInputs, ...audioInputs];

  const inputArgs = [];
  for (const entry of orderedInputs) {
    inputArgs.push(
      "-thread_queue_size", "2048",
      "-protocol_whitelist", "file,udp,rtp",
      "-fflags", "+genpts+igndts+discardcorrupt",
      "-i", entry.sdpFilePath
    );
  }

  const needsSilentAudio = audioInputs.length === 0;
  if (needsSilentAudio) {
    inputArgs.push(
      "-f", "lavfi",
      "-i", "anullsrc=channel_layout=stereo:sample_rate=48000",
      "-shortest"
    );
  }

  const videoCount = videoInputs.length;
  const { cols, rows } = calculateOptimalGrid(videoCount);
  const cellW = Math.floor(OUTPUT_W / cols);
  const cellH = Math.floor(OUTPUT_H / rows);

  console.log(`Grid layout: ${cols}x${rows} (${cellW}x${cellH} per cell)`);
  let videoFilter = "";
  for (let i = 0; i < videoCount; i++) {
    videoFilter +=
      `[${i}:v]fps=${FPS},setsar=1,` +
      `scale=${cellW}:${cellH}:force_original_aspect_ratio=increase,` +
      `crop=${cellW}:${cellH},setpts=PTS-STARTPTS[v${i}];`;
  }
  if (videoCount === 1) {
    videoFilter += `[v0]format=yuv420p[vout]`;
  } else {
    const inputsStr = Array.from({ length: videoCount }, (_, i) => `[v${i}]`).join("");
    const layout = buildXstackLayout(cols, rows, cellW, cellH, videoCount);
    videoFilter += `${inputsStr}xstack=inputs=${videoCount}:layout=${layout}:fill=black,format=yuv420p[vout]`;
  }
  let audioFilter = "";
  const totalInputs = orderedInputs.length + (needsSilentAudio ? 1 : 0);

  if (audioInputs.length > 0) {
    const audioRefs = [];
    for (let i = 0; i < audioInputs.length; i++) {
      const inIdx = videoCount + i;
      audioFilter += `[${inIdx}:a]aresample=async=1:first_pts=0,aformat=sample_fmts=fltp:sample_rates=48000:channel_layouts=stereo,asetpts=PTS-STARTPTS[a${i}];`;
      audioRefs.push(`[a${i}]`);
    }
    if (audioInputs.length === 1) {
      audioFilter += `[a0]volume=1.0[aout]`;
    } else {
      audioFilter += `${audioRefs.join("")}amix=inputs=${audioInputs.length}:duration=longest:normalize=0,volume=1.0[aout]`;
    }
  } else {
    const silentAudioIdx = totalInputs - 1;
    audioFilter = `[${silentAudioIdx}:a]aformat=sample_fmts=fltp:sample_rates=48000:channel_layouts=stereo,volume=1.0[aout]`;
  }

  const filterComplex = `${videoFilter};${audioFilter}`;
  const gopSize = Math.max(FPS, Math.round(FPS * SEG_DUR));

  const ffmpegArgs = [
    "-y",
    "-hide_banner",
    "-loglevel", "warning",
    ...inputArgs,
    "-filter_complex", filterComplex,
    "-map", "[vout]",
    "-map", "[aout]",

    "-c:v", "libx264",
    "-preset", "ultrafast",
    "-tune", "zerolatency",
    "-profile:v", "baseline",
    "-level", "3.1",
    "-pix_fmt", "yuv420p",
    "-r", String(FPS),
    "-g", String(gopSize),
    "-keyint_min", String(gopSize),
    "-sc_threshold", "0",
    "-force_key_frames", `expr:gte(t,n_forced*${SEG_DUR})`,
    "-b:v", "1800k",
    "-maxrate", "2000k",
    "-bufsize", "1200k",

    "-c:a", "aac",
    "-b:a", "96k",
    "-ar", "48000",
    "-ac", "2",
    "-profile:a", "aac_low",

    "-avoid_negative_ts", "make_zero",
    "-f", "hls",
    "-hls_time", String(Math.max(1, SEG_DUR)),
    "-hls_list_size", "6",
    "-hls_flags", "delete_segments+independent_segments+omit_endlist+program_date_time",
    "-hls_delete_threshold", "1",
    "-hls_segment_type", "mpegts",
    "-hls_allow_cache", "0",
    "-hls_segment_filename", path.join(hlsDir, "seg_%05d.ts"),
    "-master_pl_name", "master.m3u8",
    "-start_number", "0",
    "-method", "0",
    hlsPlaylistPath,
  ];

  try {
    validateFFmpegArgs(ffmpegArgs);
  } catch (e) {
    console.error("FFmpeg argument validation failed:", e.message);
    return false;
  }

  console.log("Starting FFmpeg with optimized settings...");

  ffmpegProcess = spawn("ffmpeg", ffmpegArgs, { stdio: ["pipe", "pipe", "pipe"] });
  ffmpegStartTime = Date.now();
  const currentToken = ++compositionToken;

  let outputBuffer = "";
  let errorBuffer = "";
  let lastFrameTime = Date.now();
  let hasStartedEncoding = false;
  let lastProgressLog = 0;

  ffmpegProcess.stderr.on("data", (data) => {
    const chunk = data.toString();
    errorBuffer += chunk;
    outputBuffer += chunk;

    const lines = outputBuffer.split("\n");
    outputBuffer = lines.pop() || "";

    for (const line of lines) {
      if (line.includes("Opening ") && line.includes("for writing") && !hasStartedEncoding) {
        hasStartedEncoding = true;
        console.log("FFmpeg started encoding successfully");
      }
      if (line.includes("frame=")) {
        lastFrameTime = Date.now();
        const now = Date.now();
        if (now - lastProgressLog > 30000) {
          const match = line.match(/time=(\d{2}:\d{2}:\d{2}\.\d{2})/);
          if (match) {
            console.log(`FFmpeg progress: ${match[1]}`);
            lastProgressLog = now;
          }
        }
      } else if (line.toLowerCase().includes("error") || line.toLowerCase().includes("failed")) {
        console.error("FFmpeg error:", line);
      } else if (line.includes("Input #") || line.includes("Output #")) {
        console.log(`${line.trim()}`);
      }
    }
  });

  ffmpegProcess.on("close", (code) => {
    console.log(`FFmpeg process exited with code: ${code}`);
    if (code !== 0 && code !== null) {
      console.error("FFmpeg stderr output (last 10 lines):");
      console.error(errorBuffer.split("\n").slice(-10).join("\n"));
      if (!hasStartedEncoding) {
        console.error("FFmpeg failed to start encoding - check filter_complex & mappings");
      }
    }

    ffmpegProcess = null;
    if (code !== 0 && code !== null && currentToken === compositionToken && hasStartedEncoding) {
      console.log("Restarting FFmpeg in 5 seconds...");
      setTimeout(() => {
        if (currentToken === compositionToken) updateComposition();
      }, 5000);
    }
  });

  ffmpegProcess.on("error", (error) => {
    console.error("FFmpeg process error:", error.message);
    if (error.message.includes("ENOENT")) {
      console.error("Hint: Ensure FFmpeg is installed and in PATH");
    }
    ffmpegProcess = null;
  });

  healthCheckTimer = setInterval(() => {
    if (currentToken !== compositionToken) {
      clearInterval(healthCheckTimer);
      return;
    }
    const now = Date.now();
    if (hasStartedEncoding && now - lastFrameTime > 20000) {
      console.warn("FFmpeg appears stuck, restarting...");
      if (ffmpegProcess) ffmpegProcess.kill("SIGTERM");
    }
  }, 15000);

  setTimeout(async () => {
    if (currentToken !== compositionToken) return;

    console.log("Connecting RTP transports...");
    for (const entry of orderedInputs) {
      if (currentToken !== compositionToken) break;
      try {
        if (entry.transport && !entry.transport.closed) {
          await entry.transport.connect({ ip: "127.0.0.1", port: entry.port });
          console.log(`Connected ${entry.kind} transport on port ${entry.port}`);
        }
      } catch (error) {
        console.error(`Failed to connect transport on port ${entry.port}:`, error.message);
      }
    }

    const videoEntries = orderedInputs.filter((e) => e.kind === "video");
    for (let i = 0; i < 2; i++) {
      await new Promise((r) => setTimeout(r, 2000));
      if (currentToken !== compositionToken) break;
      for (const entry of videoEntries) {
        try {
          if (entry.consumer && !entry.consumer.closed) await entry.consumer.requestKeyFrame();
        } catch (error) {
          console.error("Error requesting keyframe:", error.message);
        }
      }
    }

    keyframeTimer = setInterval(async () => {
      if (currentToken !== compositionToken) {
        clearInterval(keyframeTimer);
        return;
      }
      for (const entry of videoEntries) {
        try {
          if (entry.consumer && !entry.consumer.closed) await entry.consumer.requestKeyFrame();
        } catch (error) {
          console.error("Error requesting keyframe:", error.message);
        }
      }
    }, 5000);
  }, 4000);

  return true;
};

const getProducerOwnerId = (producerId) => {
  for (const [userId, userData] of users.entries()) {
    if (userData.producers && userData.producers.includes(producerId)) return userId;
  }
  return null;
};

const handleProducerClosed = (producerId) => {
  const idx = producers.findIndex((p) => p && p.id === producerId);
  if (idx !== -1) {
    const producer = producers[idx];

    const info = activeStreams.get(producerId);
    if (info) {
      try { if (info.consumer && !info.consumer.closed) info.consumer.close(); } catch {}
      try { if (info.transport && !info.transport.closed) info.transport.close(); } catch {}
      try { if (info.sdpFilePath && fs.existsSync(info.sdpFilePath)) fs.unlinkSync(info.sdpFilePath); } catch {}
      activeStreams.delete(producerId);
    }

    const ownerId = getProducerOwnerId(producerId);
    if (ownerId) {
      const user = users.get(ownerId);
      if (user && user.producers) {
        user.producers = user.producers.filter((id) => id !== producerId);
      }
    }

    producers.splice(idx, 1);
    io.emit("producerClosed", { producerId });
    setTimeout(() => updateComposition(), 500);
  }
};

const updateComposition = async () => {
  if (rebuilding) {
    console.log("⏳ Composition update already in progress, skipping...");
    return;
  }
  rebuilding = true;

  try {
    const videoProducers = producers.filter((p) => p && p.kind === "video" && !p.closed);
    console.log(`Updating composition with ${videoProducers.length} video producers`);

    if (videoProducers.length === 0) {
      console.log("No video producers available, stopping FFmpeg");
      if (ffmpegProcess) {
        try { ffmpegProcess.kill("SIGTERM"); ffmpegProcess = null; } catch (e) { console.error("Error stopping FFmpeg:", e.message); }
      }
      if (keyframeTimer) { clearInterval(keyframeTimer); keyframeTimer = null; }
      if (healthCheckTimer) { clearInterval(healthCheckTimer); healthCheckTimer = null; }
      cleanupActiveStreams();
      return;
    }

    cleanupActiveStreams();
    const audioByUser = new Map();
    const audioProducers = producers.filter((p) => p && p.kind === "audio" && !p.closed);
    for (const audioProducer of audioProducers) {
      const ownerId = getProducerOwnerId(audioProducer.id);
      if (ownerId && !audioByUser.has(ownerId)) audioByUser.set(ownerId, audioProducer);
    }
    const inputs = [];
    let currentPort = 5000;

    for (const vp of videoProducers) {
      const ownerId = getProducerOwnerId(vp.id);
      const rtpInfo = await createRTPTransport(vp, currentPort);
      if (rtpInfo) {
        inputs.push({ ...rtpInfo, ownerId });
        activeStreams.set(vp.id, rtpInfo);
        currentPort += 2;
      } else {
        console.error(`Failed to create RTP transport for video producer ${vp.id}`);
      }
    }

    for (const vp of videoProducers) {
      const ownerId = getProducerOwnerId(vp.id);
      if (ownerId && audioByUser.has(ownerId)) {
        const ap = audioByUser.get(ownerId);
        const rtpInfo = await createRTPTransport(ap, currentPort);
        if (rtpInfo) {
          inputs.push({ ...rtpInfo, ownerId });
          activeStreams.set(ap.id, rtpInfo);
          currentPort += 2;
        }
      }
    }

    console.log(`Created ${inputs.length} RTP transports (video ${inputs.filter(i => i.kind==='video').length} / audio ${inputs.filter(i => i.kind==='audio').length})`);

    if (inputs.some((i) => i.kind === "video")) {
      try {
        const videoEntries = inputs.filter((i) => i.kind === "video");
        for (const delay of [0, 300, 900]) {
          await new Promise((r) => setTimeout(r, delay));
          for (const e of videoEntries) {
            try {
              if (e.consumer && !e.consumer.closed) await e.consumer.requestKeyFrame();
            } catch (e) {
              console.error("Error requesting keyframe:", e.message);
            }
          }
        }
        await new Promise((r) => setTimeout(r, 400));
      } catch (e) {
        console.warn("Prewarm keyframe phase failed (continuing):", e?.message || e);
      }

      const success = await startFFmpegComposition(inputs);
      if (!success) console.error("Failed to start FFmpeg composition");
    }
  } catch (error) {
    console.error("Error in updateComposition:", error.message);
  } finally {
    rebuilding = false;
  }
};

const verifyHLSFiles = () => {
  try {
    if (!fs.existsSync(hlsPlaylistPath)) return { valid: false, reason: "Playlist file missing" };
    const content = fs.readFileSync(hlsPlaylistPath, "utf8");
    if (!content.includes("#EXTM3U") || !content.includes(".ts")) return { valid: false, reason: "Invalid playlist content" };
    const segments = fs.readdirSync(hlsDir).filter((f) => f.endsWith(".ts"));
    if (segments.length === 0) return { valid: false, reason: "No segment files found" };
    const ageSeconds = (Date.now() - fs.statSync(hlsPlaylistPath).mtime.getTime()) / 1000;
    if (ageSeconds > 10) return { valid: false, reason: `Playlist too old (${Math.round(ageSeconds)}s)` };
    return { valid: true, segments: segments.length };
  } catch (e) {
    return { valid: false, reason: e.message };
  }
};

createWorkerAndRouter();

app.get("/api/combined-stream", (req, res) => {
  const baseUrl = `http://localhost:4000/hls`;
  const mediaUrl = `${baseUrl}/combined.m3u8`;
  const masterUrl = `${baseUrl}/master.m3u8`;

  const videoProducers = producers.filter((p) => p && p.kind === "video" && !p.closed);
  const hlsCheck = verifyHLSFiles();

  if (req.query.forceRestart === "true") {
    console.log("Force restart requested via API");
    if (ffmpegProcess) {
      try { ffmpegProcess.kill("SIGTERM"); ffmpegProcess = null; } catch (e) { console.error("Error killing FFmpeg for restart:", e.message); }
    }
    if (videoProducers.length > 0) setTimeout(() => updateComposition(), 1000);
  }

  const participants = Array.from(users.entries()).map(([id, user]) => ({
    id,
    name: user.name || `User-${id.substring(0, 6)}`,
    hasVideo:
      user.producers &&
      user.producers.some((pId) => {
        const producer = producers.find((p) => p && p.id === pId);
        return producer && producer.kind === "video" && !producer.closed;
      }),
    hasAudio:
      user.producers &&
      user.producers.some((pId) => {
        const producer = producers.find((p) => p && p.id === pId);
        return producer && producer.kind === "audio" && !producer.closed;
      }),
  }));

  res.json({
    hlsUrl: mediaUrl,
    hlsMasterUrl: masterUrl,
    available: hlsCheck.valid && videoProducers.length > 0,
    activeStreams: videoProducers.length,
    ffmpegRunning: ffmpegProcess !== null && !ffmpegProcess.killed,
    hlsValid: hlsCheck.valid,
    hlsReason: hlsCheck.reason || null,
    participants,
    status: hlsCheck.valid ? "streaming" : "waiting",
    uptime: ffmpegProcess ? Math.floor((Date.now() - ffmpegStartTime) / 1000) : 0,
  });
});

io.on("connection", (socket) => {
  console.log(`User connected: ${socket.id}`);
  users.set(socket.id, {
    id: socket.id,
    name: `User-${socket.id.substring(0, 6)}`,
    producers: [],
    consumers: [],
    transports: [],
    connectedAt: new Date(),
  });

  const existingProducers = producers
    .filter((p) => p && !p.closed)
    .map((p) => {
      const ownerEntry = Array.from(users.entries()).find(
        ([uid, data]) => data.producers && data.producers.includes(p.id)
      );
      return {
        id: p.id,
        kind: p.kind,
        userId: ownerEntry ? ownerEntry[0] : "unknown",
        userName: ownerEntry ? ownerEntry[1].name : "Unknown User",
      };
    })
    .filter((p) => p.userId !== socket.id);

  socket.emit("activeProducers", existingProducers);

  socket.on("setUserName", (userName, callback) => {
    try {
      const user = users.get(socket.id);
      if (!user) return callback({ error: "User not found" });

      const sanitizedName = String(userName || "").trim() || `User-${socket.id.substring(0, 6)}`;
      user.name = sanitizedName;
      console.log(`User ${socket.id} set name to: ${sanitizedName}`);

      const userProducers = producers.filter((p) => user.producers.includes(p.id));
      if (userProducers.length > 0) {
        socket.broadcast.emit("userNameUpdated", {
          userId: socket.id,
          userName: sanitizedName,
          producers: userProducers.map((p) => ({ id: p.id, kind: p.kind })),
        });
      }
      callback({ success: true, name: sanitizedName });
    } catch (error) {
      console.error("Error setting user name:", error.message);
      callback({ error: "Failed to set user name" });
    }
  });

  socket.on("getRtpCapabilities", (callback) => {
    try {
      if (!router) return callback({ error: "Router not available" });
      callback(router.rtpCapabilities);
    } catch (error) {
      console.error("Error getting RTP capabilities:", error.message);
      callback({ error: "Failed to get RTP capabilities" });
    }
  });

  socket.on("createTransport", async (callback) => {
    try {
      if (!router) return callback({ error: "Router not available" });

      const transport = await router.createWebRtcTransport({
        listenIps: [{ ip: "127.0.0.1", announcedIp: null }, { ip: "0.0.0.0", announcedIp: null }],
        enableUdp: true,
        enableTcp: true,
        preferUdp: true,
        initialAvailableOutgoingBitrate: 1000000,
        minimumAvailableOutgoingBitrate: 600000,
        maxSctpMessageSize: 262144,
        maxIncomingBitrate: 1500000,
      });

      transports.push(transport);
      const user = users.get(socket.id);
      if (user && user.transports) user.transports.push(transport.id);

      transport.on("dtlsstatechange", (dtlsState) => {
        if (dtlsState === "closed") console.log(`Transport ${transport.id} DTLS closed`);
      });
      transport.on("@close", () => console.log(`Transport ${transport.id} closed`));
      console.log(`Created WebRTC transport: ${transport.id}`);

      callback({
        id: transport.id,
        iceParameters: transport.iceParameters,
        iceCandidates: transport.iceCandidates,
        dtlsParameters: transport.dtlsParameters,
      });
    } catch (error) {
      console.error("Error creating transport:", error.message);
      callback({ error: "Failed to create transport" });
    }
  });

  socket.on("connectTransport", async ({ transportId, dtlsParameters }, callback) => {
    try {
      const transport = transports.find((t) => t.id === transportId);
      if (!transport) return callback({ error: "Transport not found" });

      await transport.connect({ dtlsParameters });
      console.log(`Connected transport: ${transportId}`);
      callback({ success: true });
    } catch (error) {
      console.error(`Error connecting transport ${transportId}:`, error.message);
      callback({ error: "Failed to connect transport" });
    }
  });

  socket.on("produce", async ({ transportId, kind, rtpParameters }, callback) => {
    try {
      const transport = transports.find((t) => t.id === transportId);
      if (!transport) return callback({ error: "Transport not found" });

      const producer = await transport.produce({ kind, rtpParameters, paused: false });
      producers.push(producer);

      const user = users.get(socket.id);
      if (user && user.producers) user.producers.push(producer.id);

      producer.on("@close", () => {
        console.log(`Producer ${producer.id} closed`);
        handleProducerClosed(producer.id);
      });
      producer.on("transportclose", () => {
        console.log(`Producer ${producer.id} transport closed`);
        handleProducerClosed(producer.id);
      });

      socket.broadcast.emit("newProducer", {
        producerId: producer.id,
        kind: producer.kind,
        userId: socket.id,
        userName: user ? user.name : "Unknown User",
      });

      console.log(`Producer created: ${kind} from ${user ? user.name : socket.id}`);
      if (kind === "video") setTimeout(() => updateComposition(), 1500);

      callback({ id: producer.id });
    } catch (error) {
      console.error("Error producing:", error.message);
      callback({ error: "Failed to produce" });
    }
  });

  socket.on("stopProducing", () => {
    const user = users.get(socket.id);
    if (!user || !user.producers || user.producers.length === 0) return;

    const ids = [...user.producers];
    for (const producerId of ids) {
      const p = producers.find((pp) => pp && pp.id === producerId);
      try {
        if (p && !p.closed) p.close();
      } catch {}
    }
    setTimeout(() => updateComposition(), 500);
  });

  socket.on("consume", async ({ transportId, producerId, rtpCapabilities }, callback) => {
    try {
      const transport = transports.find((t) => t.id === transportId);
      const producer = producers.find((p) => p && p.id === producerId);
      if (!transport) return callback({ error: "Transport not found" });
      if (!producer || producer.closed) return callback({ error: "Producer not found or closed" });

      const user = users.get(socket.id);
      if (user && user.producers && user.producers.includes(producerId)) {
        return callback({ error: "Cannot consume own producer" });
      }

      if (!router.canConsume({ producerId, rtpCapabilities })) {
        return callback({ error: "Cannot consume this producer" });
      }

      const consumer = await transport.consume({ producerId, rtpCapabilities, paused: false });
      consumers.push(consumer);
      if (user && user.consumers) user.consumers.push(consumer.id);

      consumer.on("@close", () => console.log(`Consumer ${consumer.id} closed`));
      consumer.on("transportclose", () => console.log(`Consumer ${consumer.id} transport closed`));

      console.log(`Consumer created: ${consumer.kind} for ${user ? user.name : socket.id}`);

      callback({
        id: consumer.id,
        kind: consumer.kind,
        rtpParameters: consumer.rtpParameters,
        producerId: producer.id,
      });
    } catch (error) {
      console.error("Error consuming:", error.message);
      callback({ error: "Failed to consume" });
    }
  });

  socket.on("getAvailableProducers", (callback) => {
    try {
      const user = users.get(socket.id);
      const list = producers
        .filter((p) => p && !p.closed && (!user || !user.producers || !user.producers.includes(p.id)))
        .map((p) => {
          const ownerEntry = Array.from(users.entries()).find(
            ([uid, data]) => data.producers && data.producers.includes(p.id)
          );
          return {
            id: p.id,
            kind: p.kind,
            userId: ownerEntry ? ownerEntry[0] : "unknown",
            userName: ownerEntry ? ownerEntry[1].name : "Unknown User",
          };
        });
      callback(list);
    } catch (error) {
      console.error("Error getting available producers:", error.message);
      callback([]);
    }
  });

  socket.on("disconnect", () => {
    console.log(`User disconnected: ${socket.id}`);
    const user = users.get(socket.id);
    if (!user) return;

    try {
      if (user.producers) {
        for (const producerId of user.producers) {
          const idx = producers.findIndex((p) => p && p.id === producerId);
          if (idx !== -1) {
            const producer = producers[idx];
            const streamInfo = activeStreams.get(producerId);

            if (streamInfo) {
              try { if (streamInfo.consumer && !streamInfo.consumer.closed) streamInfo.consumer.close(); } catch (e) { console.error("Err closing stream consumer:", e.message); }
              try { if (streamInfo.transport && !streamInfo.transport.closed) streamInfo.transport.close(); } catch (e) { console.error("Err closing stream transport:", e.message); }
              try { if (streamInfo.sdpFilePath && fs.existsSync(streamInfo.sdpFilePath)) fs.unlinkSync(streamInfo.sdpFilePath); } catch (e) { console.error("Err removing SDP file:", e.message); }
              activeStreams.delete(producerId);
            }
            try { if (!producer.closed) producer.close(); } catch (e) { console.error("Error closing producer:", e.message); }
            producers.splice(idx, 1);
            io.emit("producerClosed", { producerId });
            console.log(`Cleaned up producer: ${producerId}`);
          }
        }
      }

      if (user.consumers) {
        for (const consumerId of user.consumers) {
          const idx = consumers.findIndex((c) => c && c.id === consumerId);
          if (idx !== -1) {
            try {
              const consumer = consumers[idx];
              if (!consumer.closed) consumer.close();
              consumers.splice(idx, 1);
            } catch (e) {
              console.error("Error closing consumer:", e.message);
            }
          }
        }
      }

      if (user.transports) {
        for (const transportId of user.transports) {
          const idx = transports.findIndex((t) => t && t.id === transportId);
          if (idx !== -1) {
            try {
              const transport = transports[idx];
              if (!transport.closed) transport.close();
              transports.splice(idx, 1);
            } catch (e) {
              console.error("Error closing transport:", e.message);
            }
          }
        }
      }

      setTimeout(() => updateComposition(), 2000);
    } catch (e) {
      console.error("Error during user cleanup:", e.message);
    } finally {
      users.delete(socket.id);
    }
  });
});

const shutdown = () => {
  console.log("Shutting down server gracefully...");
  if (ffmpegProcess) {
    try { ffmpegProcess.kill("SIGTERM"); ffmpegProcess = null; } catch (e) { console.error("Error stopping FFmpeg:", e.message); }
  }
  if (keyframeTimer) { clearInterval(keyframeTimer); keyframeTimer = null; }
  if (healthCheckTimer) { clearInterval(healthCheckTimer); healthCheckTimer = null; }
  cleanupActiveStreams();
  if (worker) {
    try { worker.close(); } catch (e) { console.error("Error closing MediaSoup worker:", e.message); }
  }
  server.close(() => {
    console.log("Server shut down gracefully");
    process.exit(0);
  });
  setTimeout(() => {
    console.log("Forcing server shutdown");
    process.exit(1);
  }, 10000);
};

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

const PORT = process.env.PORT || 4000;
const HOST = process.env.HOST || "0.0.0.0";

server.listen(PORT, HOST, () => {
  console.log(`Server: http://localhost:${PORT}`);
});
