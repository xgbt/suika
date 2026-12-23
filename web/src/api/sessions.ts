// Session API types matching session.proto

import { request } from './request';

export const SessionStatus = {
  SESSION_STATUS_MERGING: 1,
  SESSION_STATUS_COMPLETED: 2,
  SESSION_STATUS_PARTIAL: 3,
  SESSION_STATUS_FAILED: 4,
} as const;

export type SessionStatus = (typeof SessionStatus)[keyof typeof SessionStatus];

export const FileType = {
  FILE_TYPE_VIDEO: 1,
  FILE_TYPE_DANMAKU: 2,
} as const;

export type FileType = (typeof FileType)[keyof typeof FileType];

export interface Timestamp {
  seconds?: number;
}

// 零值字段不会出现在响应里。
export interface SessionFile {
  name: string;
  type: FileType;
  path: string;
  size_bytes?: number;
  duration_ms?: number;
}

export interface SessionError {
  time?: Timestamp;
  stage?: string;
  message?: string;
}

export interface Session {
  id: string;
  room_id: number;
  streamer_name?: string;
  title?: string;
  live_start_time?: Timestamp;
  end_time?: Timestamp;
  status: SessionStatus;
  quality_qn?: number;
  quality_desc?: string;
  duration_ms?: number;
  size_bytes?: number;
  dir: string;
  files?: SessionFile[];
  errors?: SessionError[];
}

export interface ListSessionsParams {
  page_size?: number;
  page_token?: string;
  room_id?: number;
  status?: SessionStatus;
}

export interface ListSessionsResponse {
  sessions?: Session[];
  next_page_token?: string;
}

export const sessionsApi = {
  list(params: ListSessionsParams = {}): Promise<ListSessionsResponse> {
    return request('/v1/sessions/list', params);
  },

  delete(id: string): Promise<unknown> {
    return request('/v1/sessions/delete', { id });
  },

  retryMerge(id: string): Promise<{ session: Session }> {
    return request('/v1/sessions/merge', { id });
  },

  // id 为空时打开录像根目录。
  reveal(id?: string, name?: string): Promise<unknown> {
    return request('/v1/sessions/reveal', { id, name });
  },

  open(id: string, name: string): Promise<unknown> {
    return request('/v1/sessions/open', { id, name });
  },

  fileUrl(id: string, name: string): string {
    return `/v1/sessions/file?${new URLSearchParams({ id, name })}`;
  },
};
