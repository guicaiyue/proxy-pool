import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Link, Outlet, useNavigate } from '@tanstack/react-router';
import { Button, IconButton, cn } from '@proxy-pool/ui';
import { useEffect, useSyncExternalStore, type ReactNode } from 'react';
import { apiClient } from '../shared/api/client';
import { authStore } from '../shared/auth/auth-store';
import { useAuthToken } from '../shared/auth/use-auth';
import { streamManager, type ConnectionStatus } from '../shared/realtime';
import { cycleSchemePreference, useColorScheme, type SchemePreference } from './theme';

type NavIconName =
  | 'overview'
  | 'sources'
  | 'nodes'
  | 'relays'
  | 'ports'
  | 'logs'
  | 'events'
  | 'diagnostics'
  | 'settings'
  | 'api';

interface NavItem {
  to:
    | '/'
    | '/sources'
    | '/nodes'
    | '/relays'
    | '/ports'
    | '/logs'
    | '/events'
    | '/diagnostics'
    | '/settings'
    | '/api';
  label: string;
  icon: NavIconName;
}

// /status was folded into the overview page (see the overview/status merge).
const NAV_ITEMS: NavItem[] = [
  { to: '/', label: '概览', icon: 'overview' },
  { to: '/sources', label: '来源', icon: 'sources' },
  { to: '/nodes', label: '节点', icon: 'nodes' },
  { to: '/relays', label: '中继节点', icon: 'relays' },
  { to: '/ports', label: '端口', icon: 'ports' },
  { to: '/logs', label: '日志', icon: 'logs' },
  { to: '/events', label: '事件', icon: 'events' },
  { to: '/diagnostics', label: '诊断', icon: 'diagnostics' },
  { to: '/settings', label: '设置', icon: 'settings' },
  { to: '/api', label: 'API', icon: 'api' },
];

const STATUS_LABELS: Record<ConnectionStatus, string> = {
  idle: '未连接',
  connecting: '连接中',
  open: '已连接',
  reconnecting: '重连中',
  stopped: '已断开',
};

const STATUS_DOT: Record<ConnectionStatus, string> = {
  idle: 'bg-text-muted',
  connecting: 'bg-warning',
  open: 'bg-success',
  reconnecting: 'bg-warning',
  stopped: 'bg-danger',
};

const SCHEME_LABELS: Record<SchemePreference, string> = {
  auto: '跟随系统',
  light: '亮色',
  dark: '暗色',
};

const SCHEME_NEXT_LABELS: Record<SchemePreference, string> = {
  auto: '亮色',
  light: '暗色',
  dark: '跟随系统',
};

// Module-level wrappers keep useSyncExternalStore subscriptions stable and
// explicitly avoid passing unbound manager methods as callbacks.
const subscribeStreamStatus = (onStoreChange: () => void): (() => void) =>
  streamManager.subscribeStatus(onStoreChange);
const getStreamStatus = (): ConnectionStatus => streamManager.getStatus();

async function fetchServiceVersion(): Promise<string> {
  const result = await apiClient.raw.GET('/readyz');
  if (!result.response.ok || !result.data) {
    throw new Error(`readyz ${result.response.status}`);
  }
  return result.data.version;
}

function BrandMark() {
  return (
    <span
      aria-hidden="true"
      className="relative inline-block size-[18px] shrink-0 rounded-[8px] bg-primary"
    >
      <span className="absolute inset-[5px] rounded-full bg-primary-contrast" />
    </span>
  );
}

function StrokeIcon({ children, className }: { children: ReactNode; className?: string }) {
  return (
    <svg
      aria-hidden="true"
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      strokeWidth={1.65}
      strokeLinecap="round"
      strokeLinejoin="round"
      className={cn('size-4 shrink-0', className)}
    >
      {children}
    </svg>
  );
}

function NavGlyph({ name }: { name: NavIconName }) {
  switch (name) {
    case 'overview':
      return (
        <StrokeIcon>
          <rect x="3" y="3" width="7" height="7" rx="1.5" />
          <rect x="14" y="3" width="7" height="7" rx="1.5" />
          <rect x="3" y="14" width="7" height="7" rx="1.5" />
          <rect x="14" y="14" width="7" height="7" rx="1.5" />
        </StrokeIcon>
      );
    case 'sources':
      return (
        <StrokeIcon>
          <path d="M12 3v11" />
          <path d="M8 10.5l4 4 4-4" />
          <path d="M4 17v2.5A1.5 1.5 0 0 0 5.5 21h13A1.5 1.5 0 0 0 20 19.5V17" />
        </StrokeIcon>
      );
    case 'nodes':
      return (
        <StrokeIcon>
          <circle cx="6" cy="6" r="2.5" />
          <circle cx="18" cy="6" r="2.5" />
          <circle cx="6" cy="18" r="2.5" />
          <circle cx="18" cy="18" r="2.5" />
          <path d="M8.5 6h7M6 8.5v7M18 8.5v7M8.5 18h7" />
        </StrokeIcon>
      );
    case 'relays':
      return (
        <StrokeIcon>
          <circle cx="4.5" cy="12" r="2" />
          <rect x="9.5" y="9.5" width="5" height="5" rx="1" />
          <circle cx="19.5" cy="12" r="2" />
          <path d="M6.5 12h3m5 0h3M12 3.5v2m0 13v2" />
        </StrokeIcon>
      );
    case 'ports':
      return (
        <StrokeIcon>
          <path d="M9 3v6M15 3v6" />
          <path d="M6 9h12v3a6 6 0 0 1-12 0V9z" />
          <path d="M12 18v3" />
        </StrokeIcon>
      );
    case 'logs':
      return (
        <StrokeIcon>
          <path d="M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8z" />
          <path d="M14 3v5h5" />
          <path d="M9 13h6M9 17h6" />
        </StrokeIcon>
      );
    case 'events':
      return (
        <StrokeIcon>
          <path d="M6 8a6 6 0 1 1 12 0c0 7 3 7 3 9H3c0-2 3-2 3-9z" />
          <path d="M10 21a2 2 0 0 0 4 0" />
        </StrokeIcon>
      );
    case 'diagnostics':
      return (
        <StrokeIcon>
          <path d="M3 12h4l2.5-7 5 14 2.5-7h4" />
        </StrokeIcon>
      );
    case 'settings':
      return (
        <StrokeIcon>
          <circle cx="12" cy="12" r="3" />
          <path d="M12 3.5v2M12 18.5v2M3.5 12h2M18.5 12h2M6 6l1.4 1.4M16.6 16.6L18 18M18 6l-1.4 1.4M7.4 16.6L6 18" />
        </StrokeIcon>
      );
    case 'api':
      return (
        <StrokeIcon>
          <path d="M9 8l-4 4 4 4M15 8l4 4-4 4" />
        </StrokeIcon>
      );
  }
}

function SunIcon() {
  return (
    <StrokeIcon>
      <circle cx="12" cy="12" r="4" />
      <path d="M12 3v2M12 19v2M3 12h2M19 12h2M5.6 5.6l1.4 1.4M17 17l1.4 1.4M18.4 5.6L17 7M7 17l-1.4 1.4" />
    </StrokeIcon>
  );
}

function MoonIcon() {
  return (
    <StrokeIcon>
      <path d="M20 14.5A8 8 0 0 1 9.5 4a8.5 8.5 0 1 0 10.5 10.5z" />
    </StrokeIcon>
  );
}

/**
 * Authenticated shell: sidebar navigation, live connection indicator, theme
 * switcher, version and logout. Also owns the core SSE connection lifecycle
 * and the stream.gap full refresh.
 */
export function AuthLayout() {
  const token = useAuthToken();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const scheme = useColorScheme();
  const connectionStatus = useSyncExternalStore(
    subscribeStreamStatus,
    getStreamStatus,
    getStreamStatus,
  );
  const versionQuery = useQuery({
    queryKey: ['console', 'readyz'],
    queryFn: fetchServiceVersion,
    retry: false,
    staleTime: 60_000,
    refetchOnWindowFocus: false,
  });

  useEffect(() => {
    if (!token) return;
    streamManager.startCore();
    return () => {
      streamManager.stopCore();
    };
  }, [token]);

  useEffect(() => {
    // stream.gap => replay window exceeded: refetch everything (snapshot +
    // node-status queries owned by features) via query invalidation.
    return streamManager.addGapListener(() => {
      void queryClient.invalidateQueries();
    });
  }, [queryClient]);

  function handleLogout(): void {
    streamManager.stopAll();
    authStore.clearToken();
    queryClient.clear();
    void navigate({ to: '/login' });
  }

  const themeTitle = `切换外观（亮 / 暗 / 跟随系统）· 当前：${SCHEME_LABELS[scheme.preference]}，点击切换到${SCHEME_NEXT_LABELS[scheme.preference]}`;
  const version = versionQuery.data;

  return (
    <div className="flex min-h-screen flex-col bg-bg text-text md:flex-row">
      <aside className="flex min-w-0 shrink-0 flex-col gap-1 border-b border-border bg-bg p-3 md:w-56 md:border-b-0 md:border-r">
        <div className="mb-2 flex h-9 items-center gap-2 px-2">
          <BrandMark />
          <div className="min-w-0">
            <div className="truncate text-sm font-semibold leading-tight tracking-tight">proxy-pool</div>
            <div className="truncate text-[11px] leading-tight text-text-muted">control console</div>
          </div>
        </div>
        <nav className="flex flex-1 flex-wrap gap-1 py-1 md:flex-col" aria-label="主导航">
          {NAV_ITEMS.map((item) => (
            <Link
              key={item.to}
              to={item.to}
              activeOptions={{ exact: item.to === '/' }}
              className="relative flex h-9 items-center gap-2 rounded-[10px] px-2 text-[13px] font-medium text-text-muted transition-colors hover:bg-hover-weak hover:text-text"
              activeProps={{
                className:
                  'bg-surface-muted text-text before:absolute before:bottom-[9px] before:left-0 before:top-[9px] before:w-0.5 before:rounded-full before:bg-text',
              }}
            >
              <NavGlyph name={item.icon} />
              <span>{item.label}</span>
            </Link>
          ))}
        </nav>
        <div className="hidden border-t border-border px-1 pt-3 md:block">
          <div
            className="flex items-center gap-2 text-xs text-text-muted"
            data-testid="stream-status"
          >
            <span
              aria-hidden="true"
              className={cn('inline-block size-1.5 shrink-0 rounded-full', STATUS_DOT[connectionStatus])}
            />
            <span>实时：{STATUS_LABELS[connectionStatus]}</span>
          </div>
        </div>
      </aside>
      <div className="flex min-w-0 flex-1 flex-col">
        <header className="sticky top-0 z-20 flex h-14 shrink-0 items-center gap-3 border-b border-border bg-bg px-6 max-[900px]:px-4">
          <span
            aria-hidden="true"
            className={cn('inline-block size-1.5 shrink-0 rounded-full', STATUS_DOT[connectionStatus])}
          />
          <span
            className="whitespace-nowrap text-xs text-text-muted"
            title="实时更新经 /api/v1/stream（Bearer）"
          >
            实时：{STATUS_LABELS[connectionStatus]}
          </span>
          <span
            className="whitespace-nowrap text-xs text-text-muted tabular-nums"
            title="服务版本（GET /readyz）"
          >
            {version ? `v${version}` : '—'}
          </span>
          <span className="flex-1" />
          <IconButton
            label="切换外观"
            title={themeTitle}
            variant="ghost"
            size="md"
            onClick={() => cycleSchemePreference()}
          >
            {scheme.resolved === 'dark' ? <MoonIcon /> : <SunIcon />}
          </IconButton>
          <Button
            variant="outline"
            onClick={handleLogout}
            title="清除本机保存的 Token"
          >
            退出登录
          </Button>
        </header>
        <main className="w-full max-w-[1320px] min-w-0 flex-1 p-6 max-[900px]:p-4">
          <Outlet />
        </main>
      </div>
    </div>
  );
}
