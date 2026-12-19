import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import { EmptyState, LoadingState, PageHeader, Skeleton, Spinner, Toolbar, ToolbarGroup, ToolbarSpacer } from '../index';

describe('layout & feedback primitives', () => {
  it('PageHeader renders title, description, meta and actions', () => {
    render(
      <PageHeader
        title="节点"
        description="管理上游节点"
        meta={<span>概览 / 节点</span>}
        actions={<button type="button">刷新</button>}
      />,
    );
    expect(screen.getByRole('heading', { level: 1, name: '节点' })).toBeInTheDocument();
    expect(screen.getByText('管理上游节点')).toBeInTheDocument();
    expect(screen.getByText('概览 / 节点')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: '刷新' })).toBeInTheDocument();
  });

  it('Toolbar exposes toolbar semantics and groups', () => {
    render(
      <Toolbar label="列表操作">
        <ToolbarGroup>
          <button type="button">测速</button>
        </ToolbarGroup>
        <ToolbarSpacer />
        <button type="button">新建</button>
      </Toolbar>,
    );
    expect(screen.getByRole('toolbar', { name: '列表操作' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: '测速' })).toBeInTheDocument();
  });

  it('EmptyState shows title, description and action', () => {
    render(<EmptyState title="暂无节点" description="先添加来源" action={<button type="button">新建来源</button>} />);
    expect(screen.getByText('暂无节点')).toBeInTheDocument();
    expect(screen.getByText('先添加来源')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: '新建来源' })).toBeInTheDocument();
  });

  it('Skeleton renders a single block or multiple bars', () => {
    const { container, rerender } = render(<Skeleton className="h-4" />);
    expect(container.querySelectorAll('.animate-pulse')).toHaveLength(1);
    rerender(<Skeleton lines={3} />);
    expect(container.querySelectorAll('.animate-pulse')).toHaveLength(3);
  });

  it('LoadingState announces status and Spinner is decorative', () => {
    render(<LoadingState label="正在加载节点…" />);
    expect(screen.getByRole('status')).toHaveTextContent('正在加载节点…');
    expect(screen.getByRole('status').querySelector('svg')).toHaveAttribute('aria-hidden', 'true');

    const { container } = render(<Spinner size="lg" />);
    expect(container.querySelector('svg')).toHaveClass('animate-spin');
  });
});
