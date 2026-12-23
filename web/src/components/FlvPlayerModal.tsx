import { useEffect, useRef, useState } from 'react';
import { Alert, Modal, Typography } from 'antd';
import mpegts from 'mpegts.js';

type FlvPlayerModalProps = {
  title: string;
  url: string;
  durationMs?: number;
  onClose: () => void;
};

function isBuffered(video: HTMLVideoElement, time: number): boolean {
  const { buffered } = video;
  for (let i = 0; i < buffered.length; i++) {
    if (time >= buffered.start(i) && time < buffered.end(i)) return true;
  }
  return false;
}

function FlvVideo({ url, durationMs }: Pick<FlvPlayerModalProps, 'url' | 'durationMs'>) {
  const videoRef = useRef<HTMLVideoElement>(null);
  const lastTimeRef = useRef(0);
  const [error, setError] = useState(() => (mpegts.isSupported() ? '' : '当前浏览器不支持播放 FLV，请下载后播放'));

  useEffect(() => {
    if (!videoRef.current || !mpegts.isSupported()) return;
    const player = mpegts.createPlayer(
      { type: 'flv', url, isLive: false, duration: durationMs },
      { autoCleanupSourceBuffer: true },
    );
    player.on(mpegts.Events.ERROR, (type: string, detail: string) => setError(`播放失败: ${type} ${detail}`));
    player.attachMediaElement(videoRef.current);
    player.load();
    return () => player.destroy();
  }, [url, durationMs]);

  return (
    <>
      {error ? <Alert type="error" showIcon title={error} /> : null}
      <video
        ref={videoRef}
        controls
        autoPlay
        style={{ width: '100%', maxHeight: '70vh' }}
        onTimeUpdate={(e) => {
          const video = e.currentTarget;
          if (!video.seeking) lastTimeRef.current = video.currentTime;
        }}
        // 录制文件没有关键帧索引，无法跳到未缓冲位置，退回原处避免卡死。
        onSeeking={(e) => {
          const video = e.currentTarget;
          if (!isBuffered(video, video.currentTime) && isBuffered(video, lastTimeRef.current)) {
            video.currentTime = lastTimeRef.current;
          }
        }}
      />
      <Typography.Text type="secondary">仅支持在已缓冲范围内拖动进度，完整拖动请下载后用本地播放器观看。</Typography.Text>
    </>
  );
}

export default function FlvPlayerModal({ title, url, durationMs, onClose }: FlvPlayerModalProps) {
  return (
    <Modal title={title} open onCancel={onClose} footer={null} width={960} destroyOnHidden>
      <FlvVideo url={url} durationMs={durationMs} />
    </Modal>
  );
}
