import React, { useEffect, useState, useCallback, useRef, useId } from 'react';
import {
  Button,
  Modal,
  Form,
  InputNumber,
  Switch,
  Space,
  Tag,
  Tooltip,
  Popconfirm,
  Typography,
  App,
  Badge,
  Empty,
  Alert,
} from 'antd';
import {
  PlusOutlined,
  ReloadOutlined,
  DeleteOutlined,
} from '@ant-design/icons';
import { roomsApi, LiveStatus, RecordStatus, StorageState } from '../api/rooms';
import type { RecorderStorageStatus, Room } from '../api/rooms';
import './RoomList.css';

const { Text } = Typography;

function formatBytes(bytes: number): string {
  if (!bytes) return '—';
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  if (bytes < 1024 * 1024 * 1024) return `${(bytes / 1024 / 1024).toFixed(1)} MB`;
  return `${(bytes / 1024 / 1024 / 1024).toFixed(2)} GB`;
}

function formatSpeed(bytesPerSecond: number): string {
  if (!bytesPerSecond) return '—';
  return `${formatBytes(bytesPerSecond)}/s`;
}

function formatPercent(percent = 0): string {
  return `${percent.toFixed(1)}%`;
}

const RECORD_STATUS_MAP: Record<RecordStatus, React.ReactNode> = {
  [RecordStatus.RECORD_STATUS_UNSPECIFIED]: <Tag>未知</Tag>,
  [RecordStatus.RECORD_STATUS_IDLE]: <span className="status-pill status-pill-idle">空闲</span>,
  [RecordStatus.RECORD_STATUS_RECORDING]: <span className="status-pill status-pill-recording">录制中</span>,
  [RecordStatus.RECORD_STATUS_REMUXING]: <Badge status="processing" color="blue" text={<Text type="secondary">合并中</Text>} />,
  [RecordStatus.RECORD_STATUS_ERROR]: <Tag color="error">错误</Tag>,
  [RecordStatus.RECORD_STATUS_MERGING]: <Badge status="processing" color="blue" text={<Text type="secondary">合并中</Text>} />,
};

const SPEED_HISTORY_POINTS = 24;

type SpeedSparklineProps = {
  speeds: number[];
};

function SpeedSparkline({ speeds }: SpeedSparklineProps) {
  const gradientId = useId().replace(/:/g, '_');
  const width = 220;
  const height = 72;
  const padding = 8;
  const max = Math.max(1, ...speeds);
  const denominator = Math.max(1, speeds.length - 1);
  const points = speeds.map((value, idx) => {
    const x = padding + (idx / denominator) * (width - padding * 2);
    const y = height - padding - (value / max) * (height - padding * 2);
    return `${x},${y}`;
  });
  const areaPoints = [`${padding},${height - padding}`, ...points, `${width - padding},${height - padding}`].join(' ');

  return (
    <svg viewBox={`0 0 ${width} ${height}`} className="speed-chart" role="img" aria-label="下载速度折线图">
      <defs>
        <linearGradient id={gradientId} x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stopColor="rgba(123, 149, 136, 0.10)" />
          <stop offset="100%" stopColor="rgba(123, 149, 136, 0.01)" />
        </linearGradient>
      </defs>
      <line x1={padding} y1={height - padding} x2={width - padding} y2={height - padding} className="speed-chart-axis" />
      <polygon points={areaPoints} fill={`url(#${gradientId})`} />
      <polyline points={points.join(' ')} className="speed-chart-line" fill="none" />
      {points.length > 0 ? <circle cx={width - padding} cy={Number(points[points.length - 1].split(',')[1])} r="3" className="speed-chart-dot" /> : null}
    </svg>
  );
}

function SpeedTooltipChart({ speeds }: SpeedSparklineProps) {
  return (
    <div className="speed-tooltip-panel">
      <div className="speed-tooltip-title">下载速度趋势</div>
      <SpeedSparkline speeds={speeds} />
    </div>
  );
}

function FileTooltip({ path }: { path: string }) {
  const cut = Math.max(path.lastIndexOf('/'), path.lastIndexOf('\\'));
  const dir = cut >= 0 ? path.slice(0, cut + 1) : '';
  const name = cut >= 0 ? path.slice(cut + 1) : path;
  return (
    <div className="file-tip-body">
      <div className="file-tip-label">录制文件</div>
      <div className="file-tip-name">{name}</div>
      {dir ? <div className="file-tip-dir">{dir}</div> : null}
    </div>
  );
}

export default function RoomList() {
  const { message, modal } = App.useApp();

  const [rooms, setRooms] = useState<Room[]>([]);
  const [storageStatus, setStorageStatus] = useState<RecorderStorageStatus | null>(null);
  const [nextPageToken, setNextPageToken] = useState<string>('');
  const [pageTokenStack, setPageTokenStack] = useState<string[]>(['']);
  const [currentPage, setCurrentPage] = useState(0);
  const [speedHistoryByRoom, setSpeedHistoryByRoom] = useState<Record<number, number[]>>({});

  const [modalOpen, setModalOpen] = useState(false);
  const [submitting, setSubmitting] = useState(false);

  const [form] = Form.useForm();
  const PAGE_SIZE = 20;
  const REFRESH_INTERVAL_MS = 1000;

  const loadPage = useCallback(async (token: string, showError = true) => {
    try {
      const res = await roomsApi.list({ page_size: PAGE_SIZE, page_token: token || undefined });
      const nextRooms = res.rooms ?? [];
      setRooms(nextRooms);
      setStorageStatus(res.storage_status ?? null);
      setSpeedHistoryByRoom((prev) => {
        const next: Record<number, number[]> = {};
        for (const room of nextRooms) {
          const history = prev[room.room_id] ?? [];
          const merged = [...history, room.download_speed_bps ?? 0];
          if (merged.length > SPEED_HISTORY_POINTS) {
            merged.splice(0, merged.length - SPEED_HISTORY_POINTS);
          }
          next[room.room_id] = merged;
        }
        return next;
      });
      setNextPageToken(res.next_page_token ?? '');
    } catch (e: unknown) {
      if (showError) {
        message.error((e as Error).message ?? '加载失败');
      }
    }
  }, [message]);

  // Auto-refresh every 1 second
  const timerRef = useRef<ReturnType<typeof setInterval> | null>(null);
  const tokenRef = useRef<string>('');

  useEffect(() => {
    tokenRef.current = pageTokenStack[currentPage] ?? '';
    loadPage(tokenRef.current);
  }, [currentPage, pageTokenStack, loadPage]);

  useEffect(() => {
    timerRef.current = setInterval(() => {
      void loadPage(tokenRef.current, false);
    }, REFRESH_INTERVAL_MS);
    return () => {
      if (timerRef.current) clearInterval(timerRef.current);
    };
  }, [loadPage, REFRESH_INTERVAL_MS]);

  async function updateRecordEnabled(roomId: number, enabled: boolean) {
    try {
      await roomsApi.updateRecordEnabled(roomId, enabled);
      loadPage(pageTokenStack[currentPage] ?? '');
    } catch (e: unknown) {
      message.error((e as Error).message ?? '更新失败');
    }
  }

  function handleRefresh() {
    loadPage(pageTokenStack[currentPage] ?? '');
  }

  function handlePrevPage() {
    if (currentPage === 0) return;
    setCurrentPage((p) => p - 1);
  }

  function handleNextPage() {
    if (!nextPageToken) return;
    setPageTokenStack((stack) => {
      const next = [...stack];
      next[currentPage + 1] = nextPageToken;
      return next;
    });
    setCurrentPage((p) => p + 1);
  }

  function openCreate() {
    form.resetFields();
    form.setFieldsValue({ record_enabled: true });
    setModalOpen(true);
  }

  async function handleSubmit() {
    const values = await form.validateFields();
    setSubmitting(true);
    try {
      await roomsApi.create({
        room_id: values.room_id,
        record_enabled: values.record_enabled ?? false,
      });
      message.success('添加成功');
      setModalOpen(false);
      loadPage(pageTokenStack[currentPage] ?? '');
    } catch (e: unknown) {
      message.error((e as Error).message ?? '操作失败');
    } finally {
      setSubmitting(false);
    }
  }

  async function handleDelete(room_id: number) {
    try {
      await roomsApi.delete(room_id);
      message.success('删除成功');
      loadPage(pageTokenStack[currentPage] ?? '');
    } catch (e: unknown) {
      message.error((e as Error).message ?? '删除失败');
    }
  }

  function openRoomWithConfirm(roomID: number) {
    window.open(`https://live.bilibili.com/${roomID}`, '_blank', 'noopener,noreferrer');
  }

  const storageBlocked = storageStatus !== null && storageStatus.state !== StorageState.STORAGE_STATE_READY;
  const storageLowSpace = storageStatus?.state === StorageState.STORAGE_STATE_LOW_SPACE;
  const storageUsage = storageStatus?.total_bytes
    ? `可用 ${formatBytes(storageStatus.available_bytes ?? 0)} / ${formatBytes(storageStatus.total_bytes)}（${formatPercent(storageStatus.available_percent)}）`
    : storageStatus?.message;

  return (
    <>
      <div className="room-toolbar">
        <Space>
          <Button icon={<PlusOutlined />} type="primary" onClick={openCreate}>
            添加房间
          </Button>
          <Button icon={<ReloadOutlined />} onClick={handleRefresh}>
            刷新
          </Button>
        </Space>
        <Space>
          {storageStatus?.total_bytes ? (
            <Tooltip title={storageUsage}>
              <Text type={storageBlocked ? 'danger' : 'secondary'}>
                磁盘可用 {formatPercent(storageStatus.available_percent)}
              </Text>
            </Tooltip>
          ) : null}
          <Button size="small" disabled={currentPage === 0} onClick={handlePrevPage}>
            上一页
          </Button>
          <Text type="secondary">第 {currentPage + 1} 页</Text>
          <Button size="small" disabled={!nextPageToken} onClick={handleNextPage}>
            下一页
          </Button>
        </Space>
      </div>

      {storageBlocked ? (
        <Alert
          className="storage-alert"
          type={storageLowSpace ? 'warning' : 'error'}
          showIcon
          title={storageLowSpace ? '磁盘可用空间不足 5%，录制已暂停' : '无法检查磁盘空间，录制已暂停'}
          description={`${storageUsage}。新录制不会开始，正在进行的录制会安全停止；可用空间恢复到 5% 以上后自动恢复。`}
        />
      ) : null}

      {rooms.length === 0 ? (
        <Empty className="room-empty" description="当前页暂无房间" />
      ) : (
        <div className="room-grid">
          {rooms.map((room) => {
            const speedHistory = speedHistoryByRoom[room.room_id] ?? [0];
            const isLive = room.live_status === LiveStatus.LIVE_STATUS_LIVE;
            const isRecording = room.record_status === RecordStatus.RECORD_STATUS_RECORDING;
            const storagePaused = storageBlocked && isLive && room.record_enabled && room.record_status === RecordStatus.RECORD_STATUS_IDLE;
            return (
              <div key={room.room_id} className={`room-card ${isLive ? 'room-card-live' : ''}`}>
                <div className="room-card-head">
                  <div className="room-name-row">
                    <span className="room-name">{room.streamer_name || '未命名主播'}</span>
                    {isLive ? (
                      <span className="live-badge">
                        <span className="live-indicator" />
                        直播中
                      </span>
                    ) : null}
                  </div>
                  <Popconfirm
                    title={`确认删除房间 ${room.room_id}？`}
                    onConfirm={() => handleDelete(room.room_id)}
                    okText="删除"
                    cancelText="取消"
                    okButtonProps={{ danger: true }}
                  >
                    <Tooltip title="删除">
                      <Button className="room-delete" type="text" size="small" icon={<DeleteOutlined />} />
                    </Tooltip>
                  </Popconfirm>
                </div>

                <div className="room-sub">
                  <Popconfirm
                    title={`确认打开房间 ${room.room_id}？`}
                    description="将在新标签页跳转到 Bilibili 直播间"
                    okText="打开"
                    cancelText="取消"
                    onConfirm={() => openRoomWithConfirm(room.room_id)}
                  >
                    <button type="button" className="room-link">
                      房间 #{room.room_id}
                    </button>
                  </Popconfirm>
                  <Text className="room-title" ellipsis={{ tooltip: room.room_title }}>
                    {room.room_title || '暂无房间标题'}
                  </Text>
                </div>

                <div className="room-metrics">
                  <div className="metric-box">
                    <span>已录制</span>
                    <strong>{formatBytes(room.bytes_written)}</strong>
                  </div>
                  <div className="metric-box">
                    <span>实时下载速度</span>
                    <Tooltip placement="top" title={<SpeedTooltipChart speeds={speedHistory} />}>
                      <strong className={`speed-chip ${isRecording ? 'speed-chip-live' : ''}`}>{formatSpeed(room.download_speed_bps)}</strong>
                    </Tooltip>
                  </div>
                </div>

                <div className="room-foot">
                  <Text
                    type="secondary"
                    ellipsis={{
                      tooltip: room.current_file
                        ? { title: <FileTooltip path={room.current_file} />, classNames: { root: 'file-tip-root', container: 'file-tip' }, arrow: false }
                        : '暂无录制文件',
                    }}
                  >
                    文件: {room.current_file || '—'}
                  </Text>
                  {room.last_error ? (
                    <Tooltip title={room.last_error}>
                      <Text type="danger" ellipsis>
                        错误: {room.last_error}
                      </Text>
                    </Tooltip>
                  ) : (
                    <Text type="secondary">错误: —</Text>
                  )}
                </div>

                <div className="room-control">
                  {storagePaused ? (
                    <Tag color="warning">磁盘暂停</Tag>
                  ) : isRecording && room.granted_qn ? (
                    <Tooltip title={`QN ${room.granted_qn}${room.granted_qn_desc ? ` · ${room.granted_qn_desc}` : ''}`}>
                      <span aria-label="查看当前录制清晰度">{RECORD_STATUS_MAP[room.record_status]}</span>
                    </Tooltip>
                  ) : (RECORD_STATUS_MAP[room.record_status] ?? <Tag>未知</Tag>)}
                  <span className="room-toggle">
                    <Switch
                      className="room-record-switch"
                      checkedChildren="录制开"
                      unCheckedChildren="录制关"
                      checked={room.record_enabled}
                      onChange={(checked) => {
                        if (checked) {
                          void updateRecordEnabled(room.room_id, true);
                          return;
                        }
                        modal.confirm({
                          title: `停止录制房间 ${room.room_id}？`,
                          okText: '停止',
                          cancelText: '取消',
                          okButtonProps: { danger: true },
                          onOk: () => updateRecordEnabled(room.room_id, false),
                        });
                      }}
                    />
                  </span>
                </div>
              </div>
            );
          })}
        </div>
      )}

      <Modal
        title="添加房间"
        open={modalOpen}
        onOk={handleSubmit}
        onCancel={() => setModalOpen(false)}
        confirmLoading={submitting}
        okText="添加"
        cancelText="取消"
        destroyOnHidden
      >
        <Form form={form} layout="vertical" style={{ marginTop: 16 }}>
          <Form.Item
            label="房间 ID"
            name="room_id"
            rules={[
              { required: true, message: '请输入房间 ID' },
              { type: 'number', min: 1, message: '房间 ID 须为正整数' },
            ]}
          >
            <InputNumber style={{ width: '100%' }} placeholder="Bilibili 直播间 ID" min={1} precision={0} />
          </Form.Item>
          <Form.Item label="录制开关" name="record_enabled" valuePropName="checked">
            <Switch />
          </Form.Item>
        </Form>
      </Modal>
    </>
  );
}
