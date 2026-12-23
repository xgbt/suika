import { useCallback, useEffect, useState } from 'react';
import {
  Alert,
  App,
  Button,
  Descriptions,
  Drawer,
  InputNumber,
  Popconfirm,
  Select,
  Space,
  Table,
  Tag,
  Tooltip,
  Typography,
} from 'antd';
import type { TableProps } from 'antd';
import { FolderOpenOutlined, ReloadOutlined } from '@ant-design/icons';
import { FileType, SessionStatus, sessionsApi } from '../api/sessions';
import type { Session, SessionFile, Timestamp } from '../api/sessions';
import { formatBytes, formatDuration } from '../format';
import FlvPlayerModal from './FlvPlayerModal';

const { Text } = Typography;

const PAGE_SIZE = 20;
const MERGING_REFRESH_INTERVAL_MS = 3000;

const STATUS_MAP: Record<SessionStatus, { label: string; color: string }> = {
  [SessionStatus.SESSION_STATUS_MERGING]: { label: '合并中', color: 'processing' },
  [SessionStatus.SESSION_STATUS_COMPLETED]: { label: '成功', color: 'success' },
  [SessionStatus.SESSION_STATUS_PARTIAL]: { label: '部分合并', color: 'warning' },
  [SessionStatus.SESSION_STATUS_FAILED]: { label: '失败', color: 'error' },
};

const STATUS_OPTIONS = Object.entries(STATUS_MAP).map(([value, { label }]) => ({
  value: Number(value) as SessionStatus,
  label,
}));

function isMerging(session: Session): boolean {
  return session.status === SessionStatus.SESSION_STATUS_MERGING;
}

function formatTime(time?: Timestamp): string {
  return time?.seconds ? new Date(time.seconds * 1000).toLocaleString('zh-CN', { hour12: false }) : '—';
}

function formatQuality(session: Session): string {
  return session.quality_desc || (session.quality_qn ? `QN ${session.quality_qn}` : '—');
}

function statusTag(status: SessionStatus) {
  const { label, color } = STATUS_MAP[status] ?? { label: '未知', color: 'default' };
  return <Tag color={color}>{label}</Tag>;
}

export default function SessionList() {
  const { message } = App.useApp();

  const [sessions, setSessions] = useState<Session[]>([]);
  const [loading, setLoading] = useState(true);
  const [roomId, setRoomId] = useState<number | null>(null);
  const [status, setStatus] = useState<SessionStatus>();
  const [pageTokens, setPageTokens] = useState<string[]>(['']);
  const [nextPageToken, setNextPageToken] = useState('');
  const [detailId, setDetailId] = useState('');
  const [playing, setPlaying] = useState<SessionFile | null>(null);

  const pageToken = pageTokens[pageTokens.length - 1];
  const detail = sessions.find((s) => s.id === detailId);
  const hasMerging = sessions.some(isMerging);

  const load = useCallback(async () => {
    try {
      const res = await sessionsApi.list({
        page_size: PAGE_SIZE,
        page_token: pageToken || undefined,
        room_id: roomId ?? undefined,
        status,
      });
      setSessions(res.sessions ?? []);
      setNextPageToken(res.next_page_token ?? '');
    } catch (e: unknown) {
      message.error((e as Error).message ?? '加载失败');
    } finally {
      setLoading(false);
    }
  }, [message, pageToken, roomId, status]);

  useEffect(() => {
    const timer = setTimeout(load, 0);
    return () => clearTimeout(timer);
  }, [load]);

  // 仅在有合并中的场次时轮询。
  useEffect(() => {
    if (!hasMerging) return;
    const timer = setInterval(load, MERGING_REFRESH_INTERVAL_MS);
    return () => clearInterval(timer);
  }, [hasMerging, load]);

  async function runAction(action: () => Promise<unknown>, success: string) {
    try {
      await action();
      message.success(success);
    } catch (e: unknown) {
      message.error((e as Error).message ?? '操作失败');
    }
    await load();
  }

  async function openLocal(action: () => Promise<unknown>) {
    try {
      await action();
    } catch (e: unknown) {
      message.error((e as Error).message ?? '打开失败');
    }
  }

  function renderActions(session: Session) {
    const video = session.files?.find((f) => f.type === FileType.FILE_TYPE_VIDEO);
    return (
      <Space size={0}>
        <Button type="link" size="small" onClick={() => setDetailId(session.id)}>
          详情
        </Button>
        {video ? (
          <Button type="link" size="small" onClick={() => openLocal(() => sessionsApi.reveal(session.id, video.name))}>
            打开文件夹
          </Button>
        ) : null}
        {session.status === SessionStatus.SESSION_STATUS_PARTIAL ? (
          <Button
            type="link"
            size="small"
            onClick={() => runAction(() => sessionsApi.retryMerge(session.id), '已开始合并')}
          >
            重试合并
          </Button>
        ) : null}
        <Popconfirm
          title="确认删除该场次？"
          description="录像与弹幕文件将从磁盘永久删除"
          okText="删除"
          cancelText="取消"
          okButtonProps={{ danger: true }}
          disabled={isMerging(session)}
          onConfirm={() => runAction(() => sessionsApi.delete(session.id), '删除成功')}
        >
          <Button type="link" size="small" danger disabled={isMerging(session)}>
            删除
          </Button>
        </Popconfirm>
      </Space>
    );
  }

  const columns: TableProps<Session>['columns'] = [
    {
      title: '主播',
      render: (_, s) => (
        <>
          <div>{s.streamer_name || '未命名主播'}</div>
          <Text type="secondary">#{s.room_id}</Text>
        </>
      ),
    },
    { title: '标题', dataIndex: 'title', ellipsis: true },
    { title: '开播时间', width: 170, render: (_, s) => formatTime(s.live_start_time) },
    { title: '时长', width: 90, render: (_, s) => formatDuration(s.duration_ms ?? 0) },
    { title: '大小', width: 100, render: (_, s) => formatBytes(s.size_bytes ?? 0) },
    { title: '清晰度', width: 90, render: (_, s) => formatQuality(s) },
    { title: '状态', width: 100, render: (_, s) => statusTag(s.status) },
    { title: '操作', width: 280, render: (_, s) => renderActions(s) },
  ];

  const fileColumns: TableProps<SessionFile>['columns'] = [
    {
      title: '文件',
      ellipsis: true,
      render: (_, f) => <Tooltip title={f.path}>{f.name}</Tooltip>,
    },
    { title: '大小', width: 100, render: (_, f) => formatBytes(f.size_bytes ?? 0) },
    { title: '时长', width: 90, render: (_, f) => formatDuration(f.duration_ms ?? 0) },
    {
      title: '操作',
      width: 270,
      render: (_, f) => (
        <Space size={0}>
          {f.type === FileType.FILE_TYPE_VIDEO ? (
            <Button type="link" size="small" onClick={() => setPlaying(f)}>
              预览
            </Button>
          ) : null}
          <Button type="link" size="small" onClick={() => openLocal(() => sessionsApi.open(detailId, f.name))}>
            本地打开
          </Button>
          <Button type="link" size="small" onClick={() => openLocal(() => sessionsApi.reveal(detailId, f.name))}>
            在文件夹中显示
          </Button>
        </Space>
      ),
    },
  ];

  // 筛选条件变化后旧分页游标失效，回到第一页。
  function resetPage() {
    setPageTokens(['']);
  }

  return (
    <>
      <div className="room-toolbar">
        <Space>
          <InputNumber
            style={{ width: 160 }}
            placeholder="房间 ID"
            min={1}
            precision={0}
            value={roomId}
            onChange={(value) => {
              setRoomId(value);
              resetPage();
            }}
          />
          <Select
            style={{ width: 140 }}
            placeholder="全部状态"
            allowClear
            options={STATUS_OPTIONS}
            value={status}
            onChange={(value) => {
              setStatus(value);
              resetPage();
            }}
          />
          <Button icon={<ReloadOutlined />} onClick={load}>
            刷新
          </Button>
          <Button icon={<FolderOpenOutlined />} onClick={() => openLocal(() => sessionsApi.reveal())}>
            打开录像目录
          </Button>
        </Space>
        <Space>
          <Button size="small" disabled={pageTokens.length === 1} onClick={() => setPageTokens((t) => t.slice(0, -1))}>
            上一页
          </Button>
          <Text type="secondary">第 {pageTokens.length} 页</Text>
          <Button size="small" disabled={!nextPageToken} onClick={() => setPageTokens((t) => [...t, nextPageToken])}>
            下一页
          </Button>
        </Space>
      </div>

      <Table
        rowKey="id"
        columns={columns}
        dataSource={sessions}
        loading={loading}
        pagination={false}
        scroll={{ x: 960 }}
      />

      <Drawer title={detail?.title || '场次详情'} size={820} open={!!detail} onClose={() => setDetailId('')}>
        {detail ? (
          <Space orientation="vertical" size="middle" style={{ width: '100%' }}>
            <Descriptions
              column={2}
              size="small"
              items={[
                { key: 'status', label: '状态', children: statusTag(detail.status) },
                { key: 'quality', label: '清晰度', children: formatQuality(detail) },
                { key: 'start', label: '开播时间', children: formatTime(detail.live_start_time) },
                { key: 'end', label: '结束时间', children: formatTime(detail.end_time) },
                { key: 'duration', label: '时长', children: formatDuration(detail.duration_ms ?? 0) },
                { key: 'size', label: '总大小', children: formatBytes(detail.size_bytes ?? 0) },
                { key: 'dir', label: '路径', span: 2, children: <Text copyable>{detail.dir}</Text> },
              ]}
            />
            <Table
              rowKey="name"
              size="small"
              columns={fileColumns}
              dataSource={detail.files ?? []}
              pagination={false}
            />
            {detail.errors?.map((e, i) => (
              <Alert
                key={i}
                type="warning"
                title={`${formatTime(e.time)} · ${e.stage}`}
                description={e.message}
              />
            ))}
          </Space>
        ) : null}
      </Drawer>

      {playing ? (
        <FlvPlayerModal
          title={playing.name}
          url={sessionsApi.fileUrl(detailId, playing.name)}
          durationMs={playing.duration_ms}
          onClose={() => setPlaying(null)}
        />
      ) : null}
    </>
  );
}
