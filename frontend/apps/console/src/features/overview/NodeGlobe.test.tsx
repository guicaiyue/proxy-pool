import './test-env';
import { cleanup, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { GlobeNode } from './model';
import { NodeGlobe } from './NodeGlobe';

function makeNode(
  key: string,
  name: string,
  country: string,
  geo?: { latitude: number; longitude: number },
): GlobeNode {
  return {
    key,
    name,
    country,
    countrySource: country ? 'geoip' : '',
    disabled: false,
    profile: geo
      ? {
          exit_ip: '203.0.113.10',
          country,
          city: '',
          asn: 0,
          org: '',
          purity: { score: 90, label: 'clean', factors: [], rules_version: 'v1' },
          updated_at: '2026-12-18T05:00:00Z',
          latitude: geo.latitude,
          longitude: geo.longitude,
        }
      : null,
  };
}

const nodes: GlobeNode[] = [
  makeNode('nk_tokyo', 'Tokyo 01', '', { latitude: 35.68, longitude: 139.76 }),
  makeNode('nk_japan', 'Japan 02', 'JP'),
  makeNode('nk_unknown', 'Mystery 03', ''),
];

describe('NodeGlobe', () => {
  beforeEach(() => {
    localStorage.clear();
    vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockReturnValue(null);
  });

  afterEach(() => {
    cleanup();
  });

  it('degrades gracefully without a canvas context and reports position counts', () => {
    render(<NodeGlobe nodes={nodes} />);

    expect(screen.getByTestId('globe-count')).toHaveTextContent(
      '已定位 2 / 3（实测 1 · 按地区估算 1） · 未定位 1',
    );
    expect(screen.getByText(/当前环境不支持 Canvas 绘制/)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: '播放往返' })).toBeDisabled();

    const select = screen.getByLabelText('选择节点');
    expect(within(select).getByText('Tokyo 01')).toBeInTheDocument();
    expect(within(select).getByText('Japan 02 · 估算')).toBeInTheDocument();
    expect(within(select).getByText('Mystery 03 · 未定位')).toBeInTheDocument();
    expect(screen.getByTestId('globe-route')).toHaveTextContent('机器 → Tokyo 01 · 原路返回');
  });

  it('sets the machine origin from input, persists it and shows missing positions', async () => {
    const user = userEvent.setup();
    render(<NodeGlobe nodes={nodes} />);

    const input = screen.getByLabelText('机器纬度和经度');
    await user.type(input, '31.23, 121.47');
    await user.click(screen.getByRole('button', { name: '设置' }));

    expect(screen.getByTestId('globe-note')).toHaveTextContent(
      '机器起点已设置 · 仅保存在此浏览器',
    );
    expect(JSON.parse(localStorage.getItem('mpool_origin') ?? 'null')).toEqual([31.23, 121.47]);

    await user.selectOptions(screen.getByLabelText('选择节点'), 'nk_unknown');
    expect(screen.getByTestId('globe-route')).toHaveTextContent(
      '机器 → Mystery 03 · 缺少位置：Mystery 03',
    );

    await user.selectOptions(screen.getByLabelText('选择节点'), 'nk_japan');
    expect(screen.getByTestId('globe-route')).toHaveTextContent(
      '机器 → Japan 02（估） · 原路返回',
    );
  });

  it('restores a stored origin and offers chain routes when a chain contains the node', async () => {
    localStorage.setItem('mpool_origin', JSON.stringify([10, 20]));
    render(
      <NodeGlobe
        nodes={nodes}
        entries={[
          {
            id: 1,
            name: 'chain-port',
            listen_host: '127.0.0.1',
            port: 20001,
            enabled: true,
            mode: 'chain',
            strategy: 'rotate',
            filter: { countries: [], protocols: [], source_ids: [], tags: [] },
            system_slot: '',
            category_id: null,
            chain_id: 1,
            listener: { state: 'running', error: '', since: null },
            revision: 'r1',
            created_at: '2026-12-18T04:00:00Z',
            updated_at: '2026-12-18T05:00:00Z',
          },
        ]}
        chains={[
          {
            id: 1,
            name: '链 A',
            enabled: true,
            hops: ['nk_tokyo', 'nk_japan'],
            managed: false,
            revision: 'c1',
            health: {
              state: 'healthy',
              latency_ms: 80,
              checked_at: '2026-12-18T05:00:00Z',
              success_streak: 1,
              fail_streak: 0,
              last_error: '',
              stale: false,
              source: 'probe',
              cooldown_until: null,
            },
          },
        ]}
      />,
    );

    expect(screen.getByLabelText('机器纬度和经度')).toHaveValue('10, 20');
    expect(screen.getByTestId('globe-note')).toHaveTextContent('机器起点已设置');
    const routeSelect = screen.getByLabelText('选择链路');
    expect(within(routeSelect).getByText('链式端口 20001 · 链 A')).toBeInTheDocument();
    expect(within(routeSelect).getByText('直连')).toBeInTheDocument();

    const user = userEvent.setup();
    await user.selectOptions(screen.getByLabelText('选择节点'), 'nk_japan');
    expect(within(routeSelect).getByText('链式端口 20001 · 链 A')).toBeInTheDocument();
    expect(screen.getByTestId('globe-route')).toHaveTextContent(
      '机器 → Tokyo 01 → Japan 02（估） · 原路返回',
    );
  });
});
