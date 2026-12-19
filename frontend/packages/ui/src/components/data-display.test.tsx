import { fireEvent, render, screen } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import {
  CodeBlock,
  DataTable,
  DiffView,
  JsonView,
  LogViewer,
  VirtualList,
  type DataTableColumn,
} from '../index';

interface NodeRow {
  id: number;
  name: string;
  health: string;
}

const columns: DataTableColumn<NodeRow>[] = [
  { key: 'name', header: '名称' },
  { key: 'health', header: '状态', align: 'right', cell: (row) => <span data-testid={`health-${row.id}`}>{row.health}</span> },
];

const rows: NodeRow[] = [
  { id: 1, name: 'hk-01', health: 'healthy' },
  { id: 2, name: 'jp-01', health: 'down' },
];

describe('DataTable', () => {
  it('renders columns/rows with cell renderers', () => {
    render(<DataTable columns={columns} rows={rows} getRowKey={(row) => row.id} caption="节点列表" />);
    expect(screen.getByText('节点列表')).toBeInTheDocument();
    expect(screen.getAllByRole('columnheader').map((th) => th.textContent)).toEqual(['名称', '状态']);
    expect(screen.getByText('hk-01')).toBeInTheDocument();
    expect(screen.getByTestId('health-2')).toHaveTextContent('down');
    expect(screen.getByText('状态')).toHaveClass('text-right');
  });

  it('shows empty and loading states', () => {
    const { rerender, container } = render(<DataTable columns={columns} rows={[]} empty="没有节点" />);
    expect(screen.getByText('没有节点')).toBeInTheDocument();

    rerender(<DataTable columns={columns} rows={rows} loading loadingRows={3} />);
    expect(screen.queryByText('没有节点')).toBeNull();
    expect(screen.queryByText('hk-01')).toBeNull();
    expect(container.querySelectorAll('tbody tr')).toHaveLength(3);
  });

  it('fires onRowClick on click and Enter, and supports raw children', () => {
    const onRowClick = vi.fn();
    const { rerender } = render(
      <DataTable columns={columns} rows={rows} getRowKey={(row) => row.id} onRowClick={onRowClick} />,
    );
    const cell = screen.getByText('hk-01');
    fireEvent.click(cell);
    expect(onRowClick).toHaveBeenCalledWith(rows[0], 0);
    const tr = cell.closest('tr') as HTMLElement;
    fireEvent.keyDown(tr, { key: 'Enter' });
    expect(onRowClick).toHaveBeenCalledTimes(2);

    rerender(
      <DataTable>
        <thead>
          <tr>
            <th>自定义</th>
          </tr>
        </thead>
        <tbody>
          <tr>
            <td>原始行</td>
          </tr>
        </tbody>
      </DataTable>,
    );
    expect(screen.getByText('原始行')).toBeInTheDocument();
    expect(screen.getByRole('table')).toBeInTheDocument();
  });
});

describe('VirtualList', () => {
  const items = Array.from({ length: 1000 }, (_, index) => `item-${index}`);

  it('renders only the visible window and updates on scroll', () => {
    const { container } = render(
      <VirtualList items={items} itemHeight={20} height={100} renderItem={(item) => <div>{item}</div>} />,
    );
    expect(screen.getByText('item-0')).toBeInTheDocument();
    expect(screen.queryByText('item-500')).toBeNull();

    const scroller = container.firstElementChild as HTMLElement;
    fireEvent.scroll(scroller, { target: { scrollTop: 5000 } });
    expect(screen.queryByText('item-0')).toBeNull();
    expect(screen.getByText('item-250')).toBeInTheDocument();
    expect(screen.queryByText('item-999')).toBeNull();
  });

  it('renders an empty placeholder', () => {
    render(
      <VirtualList items={[]} itemHeight={20} height={100} renderItem={() => null} empty={<span>空列表</span>} />,
    );
    expect(screen.getByText('空列表')).toBeInTheDocument();
  });
});

describe('LogViewer', () => {
  it('colour-codes levels, auto-detects plain text and strips ANSI', () => {
    const { container } = render(
      <LogViewer
        lines={[
          '2026 ERROR boom',
          { text: 'warn here', level: 'warn' },
          'plain line',
          '\u001b[31mred text\u001b[0m',
          { text: 'structured', timestamp: '12:00:01', source: 'probe' },
        ]}
        showLineNumbers
      />,
    );
    const rows = Array.from(container.querySelectorAll('[data-level]'));
    expect(rows.map((row) => row.getAttribute('data-level'))).toEqual(['error', 'warn', 'info', 'info', 'info']);
    expect(rows[3].textContent).toContain('red text');
    expect(rows[3].textContent).not.toContain('\u001b');
    expect(rows[4].textContent).toContain('12:00:01');
    expect(rows[4].textContent).toContain('[probe]');
    expect(screen.getByRole('log')).toHaveAttribute('aria-live', 'polite');
  });

  it('auto-scrolls only when enabled and not paused', () => {
    const { rerender } = render(<LogViewer lines={['one']} />);
    const log = screen.getByRole('log');
    let scrollTop = 0;
    Object.defineProperty(log, 'scrollHeight', { configurable: true, value: 500 });
    Object.defineProperty(log, 'scrollTop', {
      configurable: true,
      get: () => scrollTop,
      set: (value: number) => {
        scrollTop = value;
      },
    });

    rerender(<LogViewer lines={['one', 'two']} />);
    expect(scrollTop).toBe(500);

    scrollTop = 0;
    rerender(<LogViewer lines={['one', 'two', 'three']} paused />);
    expect(scrollTop).toBe(0);
    expect(log).toHaveAttribute('data-paused', 'true');

    rerender(<LogViewer lines={['one', 'two', 'three', 'four']} autoScroll={false} />);
    expect(scrollTop).toBe(0);
  });

  it('shows the empty state', () => {
    render(<LogViewer lines={[]} emptyState="没有日志" />);
    expect(screen.getByText('没有日志')).toBeInTheDocument();
  });
});

describe('CodeBlock / JsonView / DiffView', () => {
  it('CodeBlock renders escaped text and an optional copy button', () => {
    const code = '<img src=x onerror="alert(1)">';
    const { container } = render(<CodeBlock code={code} language="html" copyable />);
    expect(container.querySelector('img')).toBeNull();
    expect(container.querySelector('pre')).toHaveTextContent(code);
    expect(container.querySelector('pre')).toHaveAttribute('data-language', 'html');
    expect(screen.getByRole('button', { name: '复制代码' })).toBeInTheDocument();
  });

  it('JsonView pretty-prints safely and handles undefined/circular values', () => {
    const { container, rerender } = render(<JsonView value={{ a: 1, b: ['x'] }} />);
    expect(container.querySelector('pre')?.textContent).toContain('"a": 1');

    rerender(<JsonView value={'{"html":"<b>bold</b>"}'} />);
    expect(container.querySelector('b')).toBeNull();
    expect(container.querySelector('pre')?.textContent).toContain('"<b>bold</b>"');

    const circular: Record<string, unknown> = { a: 1 };
    circular.self = circular;
    rerender(<JsonView value={circular} />);
    expect(container.querySelector('pre')?.textContent).toContain('[Circular]');

    rerender(<JsonView value={undefined} emptyText="无数据" />);
    expect(screen.getByText('无数据')).toBeInTheDocument();
  });

  it('DiffView colours added/removed lines from before/after or lines', () => {
    const { container, rerender } = render(<DiffView before={'a\nb\nc'} after={'a\nB\nc'} />);
    const types = Array.from(container.querySelectorAll('[data-diff-type]')).map((node) =>
      node.getAttribute('data-diff-type'),
    );
    expect(types).toEqual(['context', 'removed', 'added', 'context']);
    expect(screen.getByText('B')).toBeInTheDocument();

    rerender(<DiffView before={'<b>x</b>'} after={'<b>y</b>'} />);
    expect(container.querySelector('b')).toBeNull();

    rerender(<DiffView lines={[{ type: 'meta', text: '--- a' }, { type: 'added', text: '+new' }]} before="a" after="b" />);
    const explicit = Array.from(container.querySelectorAll('[data-diff-type]')).map((node) =>
      node.getAttribute('data-diff-type'),
    );
    expect(explicit).toEqual(['meta', 'added']);

    rerender(<DiffView lines={[]} />);
    expect(screen.getByText('无差异')).toBeInTheDocument();
  });
});
